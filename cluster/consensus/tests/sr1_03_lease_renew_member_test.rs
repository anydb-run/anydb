//! Deterministic renewal rejection tests for `Down` and retired owners (`SR1_03`).

#[path = "common/lease_fixture.rs"]
mod fixture;

use core::cell::RefCell;
use std::{collections::BTreeSet, rc::Rc};

use anydb_cluster_consensus::lease_sm::{
  LeaseCmd, LeaseStateMachine,
  host::{TAG_TOPO, WireJointSnapshot, WitnessLeaseHost, WitnessLeaseOp, WitnessTopoSink},
  rpc::{LeaseRpcResp, WireLeaseErr},
};
use anydb_mock_cluster::CrashableMemLog;
use anydb_spi_cluster::{
  DriverErr, DriverResult as SpiDriverResult, DropReason, Slot as SpiSlot, ValueKey as SpiValueKey,
};
use anydb_spi_type::Epoch;
use fixture::{new_mock_runtime, start_single_witness};
use hio_net::NetCore;
use hio_sync::AbortSource;
use quepaxa_io::Slot;

#[derive(Default)]
struct LivenessSink {
  down: Rc<RefCell<BTreeSet<u64>>>,
  retired: Rc<RefCell<Vec<(u64, u64, u64)>>>,
}

impl WitnessTopoSink for LivenessSink {
  fn on_snapshot(&self, _through: SpiSlot, state_byte: Vec<u8>) -> SpiDriverResult<()> {
    let mut down = self.down.borrow_mut();
    down.clear();
    for raw in state_byte.as_chunks::<8>().0 {
      down.insert(u64::from_le_bytes(*raw));
    }
    Ok(())
  }

  fn on_config_changed(&self, _slot: SpiSlot) {}

  fn on_commit(
    &self,
    _slot: SpiSlot,
    payload: &[u8],
    _leases: &LeaseStateMachine,
  ) -> SpiDriverResult<()> {
    let Some(&tag) = payload.first() else {
      return Ok(());
    };
    if payload.len() >= 9
      && let Ok(bytes) = <[u8; 8]>::try_from(&payload[1..9])
    {
      let nid = u64::from_le_bytes(bytes);
      match tag {
        1 => {
          self.down.borrow_mut().insert(nid);
        }
        2 => {
          self.down.borrow_mut().remove(&nid);
        }
        _ => {}
      }
    }
    Ok(())
  }

  fn on_state(&self, _committed_slot: Option<SpiSlot>, _fenced: bool) {}

  fn on_proposal_dropped(&self, _key: SpiValueKey, _reason: DropReason) {}

  fn down_member_ids(&self) -> Vec<u64> {
    self.down.borrow().iter().copied().collect()
  }

  fn retired_lease_grants(&self) -> Vec<(u64, u64, u64)> {
    self.retired.borrow().clone()
  }
}

fn mark_down_topo_payload(node_id: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(10);
  out.push(TAG_TOPO);
  out.push(1);
  out.extend_from_slice(&node_id.to_le_bytes());
  out
}

fn mark_live_topo_payload(node_id: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(10);
  out.push(TAG_TOPO);
  out.push(2);
  out.extend_from_slice(&node_id.to_le_bytes());
  out
}

#[test]
fn sr1_03_lease_sm_rejects_renew_for_down_and_retired_owner() {
  let mut sm = LeaseStateMachine::new();
  sm.apply_cmd(
    SpiSlot(0),
    LeaseCmd::BeginHandoff {
      shard: 1,
      owner: 10,
      expected_epoch: 0,
      expected_gen: 0,
      elapsed_ms: 0,
    },
    100,
  )
  .unwrap()
  .unwrap();
  sm.apply_cmd(
    SpiSlot(1),
    LeaseCmd::Publish {
      shard: 1,
      owner: 10,
      epoch: 1,
      ttl_ms: 500,
    },
    110,
  )
  .unwrap()
  .unwrap();
  sm.apply_cmd(
    SpiSlot(2),
    LeaseCmd::BeginHandoff {
      shard: 2,
      owner: 20,
      expected_epoch: 0,
      expected_gen: 0,
      elapsed_ms: 0,
    },
    120,
  )
  .unwrap()
  .unwrap();
  sm.apply_cmd(
    SpiSlot(3),
    LeaseCmd::Publish {
      shard: 2,
      owner: 20,
      epoch: 1,
      ttl_ms: 500,
    },
    130,
  )
  .unwrap()
  .unwrap();

  // Baseline renewals succeed for both live nodes.
  assert!(
    sm.apply_cmd(
      SpiSlot(4),
      LeaseCmd::Renew {
        shard: 1,
        owner: 10,
        epoch: 1,
        prev_gen: 1,
        ttl_ms: 500,
      },
      200,
    )
    .unwrap()
    .is_ok()
  );

  // Mark node 10 down before Revoke is issued.
  sm.sync_member_liveness([10], [], false);
  assert!(sm.is_member_down(10));
  assert!(sm.is_grant_retired(1, 10, 1));
  assert!(!sm.is_member_down(20));

  // New Renew and idempotent retry for down node 10 are both fenced.
  let err_next = sm
    .apply_cmd(
      SpiSlot(5),
      LeaseCmd::Renew {
        shard: 1,
        owner: 10,
        epoch: 1,
        prev_gen: 2,
        ttl_ms: 500,
      },
      250,
    )
    .unwrap()
    .unwrap_err();
  assert_eq!(err_next, DriverErr::Fenced);

  let err_retry = sm
    .apply_cmd(
      SpiSlot(6),
      LeaseCmd::Renew {
        shard: 1,
        owner: 10,
        epoch: 1,
        prev_gen: 1,
        ttl_ms: 500,
      },
      260,
    )
    .unwrap()
    .unwrap_err();
  assert_eq!(err_retry, DriverErr::Fenced);

  // Unrelated live node 20 continues renewing normally.
  let live_ok = sm
    .apply_cmd(
      SpiSlot(7),
      LeaseCmd::Renew {
        shard: 2,
        owner: 20,
        epoch: 1,
        prev_gen: 1,
        ttl_ms: 500,
      },
      270,
    )
    .unwrap();
  assert!(live_ok.is_ok());

  // After node 10 rejoins, its old epoch 1 grant remains retired and cannot be renewed.
  sm.sync_member_liveness([], [], false);
  assert!(!sm.is_member_down(10));
  assert!(sm.is_grant_retired(1, 10, 1));
  let stale_after_rejoin = sm
    .apply_cmd(
      SpiSlot(8),
      LeaseCmd::Renew {
        shard: 1,
        owner: 10,
        epoch: 1,
        prev_gen: 2,
        ttl_ms: 500,
      },
      300,
    )
    .unwrap()
    .unwrap_err();
  assert_eq!(stale_after_rejoin, DriverErr::Fenced);

  // A fresh epoch 2 handoff + publish clears the retired marker and resumes normal renewal.
  let g2 = sm
    .apply_cmd(
      SpiSlot(9),
      LeaseCmd::BeginHandoff {
        shard: 1,
        owner: 10,
        expected_epoch: 1,
        expected_gen: 2,
        elapsed_ms: 600,
      },
      900,
    )
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(g2.epoch, Epoch(2));
  assert!(
    sm.apply_cmd(
      SpiSlot(10),
      LeaseCmd::Publish {
        shard: 1,
        owner: 10,
        epoch: 2,
        ttl_ms: 500,
      },
      910,
    )
    .unwrap()
    .is_ok()
  );
  assert!(!sm.is_grant_retired(1, 10, 1));
  assert!(
    sm.apply_cmd(
      SpiSlot(11),
      LeaseCmd::Renew {
        shard: 1,
        owner: 10,
        epoch: 2,
        prev_gen: 1,
        ttl_ms: 500,
      },
      950,
    )
    .unwrap()
    .is_ok()
  );

  // Revoke still cleans up a shard while its owner is marked down.
  sm.sync_member_liveness([20], [], false);
  assert!(
    sm.apply_cmd(
      SpiSlot(12),
      LeaseCmd::Revoke {
        shard: 2,
        owner: 20,
        epoch: 1,
        seq: 2,
      },
      960,
    )
    .unwrap()
    .is_ok()
  );
}

#[test]
fn sr1_03_witness_host_syncs_liveness_across_commit_and_snapshot() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let w1 = start_single_witness(CrashableMemLog::new(), mock_core.clone()).await;
    let w2 = start_single_witness(CrashableMemLog::new(), mock_core).await;
    let host1 = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&w1),
      LivenessSink::default(),
    )));
    let host2 = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&w2),
      LivenessSink::default(),
    )));
    let abort = AbortSource::new();
    let tok = abort.token();

    for host in [&host1, &host2] {
      assert!(matches!(
        WitnessLeaseHost::execute_op(
          host,
          WitnessLeaseOp::BeginHandoff {
            shard: 1,
            owner: 10
          },
          &tok
        )
        .await,
        LeaseRpcResp::Grant { epoch: 1, .. }
      ));
      assert!(matches!(
        WitnessLeaseHost::execute_op(
          host,
          WitnessLeaseOp::Publish {
            shard: 1,
            owner: 10,
            epoch: 1,
            ttl_ms: 5_000
          },
          &tok
        )
        .await,
        LeaseRpcResp::Grant {
          owner: 10,
          epoch: 1,
          seq: 1,
          ..
        }
      ));
      assert!(matches!(
        WitnessLeaseHost::execute_op(
          host,
          WitnessLeaseOp::BeginHandoff {
            shard: 2,
            owner: 20
          },
          &tok
        )
        .await,
        LeaseRpcResp::Grant { epoch: 1, .. }
      ));
      assert!(matches!(
        WitnessLeaseHost::execute_op(
          host,
          WitnessLeaseOp::Publish {
            shard: 2,
            owner: 20,
            epoch: 1,
            ttl_ms: 5_000
          },
          &tok
        )
        .await,
        LeaseRpcResp::Grant {
          owner: 20,
          epoch: 1,
          seq: 1,
          ..
        }
      ));
    }

    // Commit MarkDown(node=10) on both witness replicas before Revoke arrives.
    w1.propose(mark_down_topo_payload(10)).await.unwrap();
    w2.propose(mark_down_topo_payload(10)).await.unwrap();

    // Both replicas deterministically reject node 10's renewal with Fenced.
    for host in [&host1, &host2] {
      let resp10 = WitnessLeaseHost::execute_op(
        host,
        WitnessLeaseOp::Renew {
          shard: 1,
          owner: 10,
          epoch: 1,
          prev_gen: 1,
          ttl_ms: 5_000,
        },
        &tok,
      )
      .await;
      assert_eq!(resp10, LeaseRpcResp::Err(WireLeaseErr::Fenced));

      // Live node 20 continues renewing on both replicas.
      let resp20 = WitnessLeaseHost::execute_op(
        host,
        WitnessLeaseOp::Renew {
          shard: 2,
          owner: 20,
          epoch: 1,
          prev_gen: 1,
          ttl_ms: 5_000,
        },
        &tok,
      )
      .await;
      assert_eq!(
        resp20,
        LeaseRpcResp::Grant {
          owner: 20,
          epoch: 1,
          seq: 2,
          ttl_ms: 5_000,
        }
      );
    }

    // MarkLive(node=10) clears down_members while keeping epoch 1 retired.
    w1.propose(mark_live_topo_payload(10)).await.unwrap();
    w2.propose(mark_live_topo_payload(10)).await.unwrap();
    for host in [&host1, &host2] {
      let stale = WitnessLeaseHost::execute_op(
        host,
        WitnessLeaseOp::Renew {
          shard: 1,
          owner: 10,
          epoch: 1,
          prev_gen: 1,
          ttl_ms: 5_000,
        },
        &tok,
      )
      .await;
      assert_eq!(stale, LeaseRpcResp::Err(WireLeaseErr::Fenced));
    }

    // Snapshot restore keeps node 10 down and fenced on a fresh replica.
    let lease_bytes = {
      let mut sm = LeaseStateMachine::new();
      sm.apply_cmd(
        SpiSlot(0),
        LeaseCmd::BeginHandoff {
          shard: 3,
          owner: 30,
          expected_epoch: 0,
          expected_gen: 0,
          elapsed_ms: 0,
        },
        1,
      )
      .unwrap()
      .unwrap();
      sm.apply_cmd(
        SpiSlot(1),
        LeaseCmd::Publish {
          shard: 3,
          owner: 30,
          epoch: 1,
          ttl_ms: 5_000,
        },
        2,
      )
      .unwrap()
      .unwrap();
      sm.try_export_snapshot().unwrap()
    };
    let snap = icode::encode(&WireJointSnapshot {
      lease_bytes: lease_bytes.as_slice(),
      topo_bytes: &30_u64.to_le_bytes(),
    });
    w1.compact_through(Slot(5), snap).await.unwrap();
    w1.shutdown().await;
    w2.shutdown().await;

    let mut sm_snap = LeaseStateMachine::new();
    sm_snap
      .apply_snapshot(SpiSlot(5), &lease_bytes, 10)
      .unwrap();
    sm_snap.sync_member_liveness([30_u64], [], true);
    let snap_err = sm_snap
      .apply_cmd(
        SpiSlot(6),
        LeaseCmd::Renew {
          shard: 3,
          owner: 30,
          epoch: 1,
          prev_gen: 1,
          ttl_ms: 5_000,
        },
        20,
      )
      .unwrap()
      .unwrap_err();
    assert_eq!(snap_err, DriverErr::Fenced);
  }));
}
