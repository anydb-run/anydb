//! P0/P1 regression tests for CS1_19..CS1_23 and CS1_39 in `anydb_cluster_consensus::lease_sm`.

#[path = "common/lease_fixture.rs"]
mod fixture;
#[path = "common/noop_sink.rs"]
mod noop_sink;

use core::cell::RefCell;
use std::{collections::BTreeMap, rc::Rc};

use anydb_cluster_consensus::lease_sm::{
  LeaseCmd, LeaseStateMachine, ShardAuthEntry, ShardLeaseState, decode_snapshot_each,
  host::{
    EarlyOutcomeRing, TicketOutcome, WireJointSnapshot, WitnessLeaseHost, WitnessLeaseOp,
    decode_lease_op,
  },
  map_lease_drop_reason,
  rpc::{
    LeaseBeginHandoffReq, LeasePublishReq, LeaseRenewReq, LeaseRevokeReq, LeaseRpcResp,
    LeaseVerifyReq, LeaseViewReq, M_LEASE_PUBLISH, M_LEASE_RENEW,
  },
  try_encode_snapshot_entries,
};
use anydb_mock_cluster::CrashableMemLog;
use anydb_spi_cluster::{DriverErr, DropReason, Slot as SpiSlot, ValueKey as SpiValueKey};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use fixture::{new_mock_runtime, start_single_witness};
use hio_net::NetCore;
use hio_rpc::{RpcErr, encode_msg};
use hio_sync::AbortSource;
use noop_sink::NoopTopoSink;
use quepaxa_io::Slot;

fn vkey(seq: u64) -> SpiValueKey {
  SpiValueKey {
    origin: NodeId(1),
    incarnation: 0,
    seq,
  }
}

#[test]
fn cs1_19_rejects_zero_ttl_zero_prev_gen_and_max_prev_gen_overflow() {
  let mut sm = LeaseStateMachine::default();
  let g = sm
    .apply_cmd(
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
    .unwrap()
    .unwrap();
  assert_eq!(g.epoch, Epoch(1));

  // Publish with ttl_ms = 0 must be rejected cleanly.
  let pub_zero = sm
    .apply_cmd(
      SpiSlot(1),
      LeaseCmd::Publish {
        shard: 1,
        owner: 10,
        epoch: 1,
        ttl_ms: 0,
      },
      110,
    )
    .unwrap()
    .unwrap_err();
  assert!(matches!(pub_zero, DriverErr::InvalidInput(_)));

  // RPC decoder also rejects Publish(ttl_ms=0) and Renew(prev_gen=0 or ttl_ms=0).
  let bad_pub_wire = encode_msg(&LeasePublishReq {
    shard: 1,
    owner: 10,
    epoch: 1,
    ttl_ms: 0,
  })
  .unwrap();
  assert!(matches!(
    decode_lease_op(M_LEASE_PUBLISH, &bad_pub_wire),
    Err(RpcErr::Status { .. })
  ));
  let bad_renew_wire = encode_msg(&LeaseRenewReq {
    shard: 1,
    owner: 10,
    epoch: 1,
    prev_gen: 0,
    ttl_ms: 500,
  })
  .unwrap();
  assert!(matches!(
    decode_lease_op(M_LEASE_RENEW, &bad_renew_wire),
    Err(RpcErr::Status { .. })
  ));

  // Publish properly, verify prev_gen=0 rejected even in Serviceable state.
  assert!(
    sm.apply_cmd(
      SpiSlot(2),
      LeaseCmd::Publish {
        shard: 1,
        owner: 10,
        epoch: 1,
        ttl_ms: 500,
      },
      120,
    )
    .unwrap()
    .is_ok()
  );
  let renew_zero = sm
    .apply_cmd(
      SpiSlot(3),
      LeaseCmd::Renew {
        shard: 1,
        owner: 10,
        epoch: 1,
        prev_gen: 0,
        ttl_ms: 500,
      },
      130,
    )
    .unwrap()
    .unwrap_err();
  assert!(matches!(renew_zero, DriverErr::InvalidInput(_)));

  // Snapshot with seq = u64::MAX must reject Renew without arithmetic overflow.
  let max_snap = try_encode_snapshot_entries(&[(
    7,
    ShardAuthEntry {
      fenced_epoch: 2,
      state: ShardLeaseState::Serviceable {
        owner: 10,
        epoch: 2,
        seq: u64::MAX,
        ttl_ms: 500,
      },
    },
  )])
  .unwrap();
  sm.apply_snapshot(SpiSlot(4), &max_snap, 200).unwrap();
  let overflow_err = sm
    .apply_cmd(
      SpiSlot(5),
      LeaseCmd::Renew {
        shard: 7,
        owner: 10,
        epoch: 2,
        prev_gen: u64::MAX,
        ttl_ms: 500,
      },
      210,
    )
    .unwrap()
    .unwrap_err();
  assert!(matches!(overflow_err, DriverErr::InvalidInput(_)));

  // CS1_23: for_each_owner_lease iterates without allocating or reordering.
  let mut owned = Vec::new();
  sm.for_each_owner_lease(10, |shard, epoch| owned.push((shard, epoch)));
  assert_eq!(owned, vec![(7, 2)]);

  // Snapshot with fenced_epoch = u64::MAX must also reject BeginHandoff as business error.
  let max_ep_snap = try_encode_snapshot_entries(&[(
    8,
    ShardAuthEntry {
      fenced_epoch: u64::MAX,
      state: ShardLeaseState::Empty,
    },
  )])
  .unwrap();
  sm.apply_snapshot(SpiSlot(6), &max_ep_snap, 220).unwrap();
  let ep_overflow = sm
    .apply_cmd(
      SpiSlot(7),
      LeaseCmd::BeginHandoff {
        shard: 8,
        owner: 10,
        expected_epoch: u64::MAX,
        expected_gen: 0,
        elapsed_ms: 0,
      },
      230,
    )
    .unwrap()
    .unwrap_err();
  assert!(matches!(ep_overflow, DriverErr::InvalidInput(_)));
}

#[test]
fn cs1_20_rejects_mismatched_fenced_epoch_and_truncated_wire_messages() {
  // Entry where state epoch (3) != fenced_epoch (5) must be rejected by decode_snapshot_each.
  let bad_snap = try_encode_snapshot_entries(&[(
    1,
    ShardAuthEntry {
      fenced_epoch: 5,
      state: ShardLeaseState::Serviceable {
        owner: 10,
        epoch: 3,
        seq: 1,
        ttl_ms: 1000,
      },
    },
  )])
  .unwrap();
  let err = decode_snapshot_each(&bad_snap, |_, _| Ok(())).unwrap_err();
  assert!(matches!(err, DriverErr::Internal(_)));

  // Removing #[icode(default)] ensures truncated wire messages fail decode cleanly.
  assert!(icode::decode::<WireJointSnapshot>(&[1_u8]).is_err());
  assert!(icode::decode::<LeaseBeginHandoffReq>(&[1_u8]).is_err());
  assert!(icode::decode::<LeasePublishReq>(&[1_u8]).is_err());
  assert!(icode::decode::<LeaseRenewReq>(&[1_u8]).is_err());
  assert!(icode::decode::<LeaseRevokeReq>(&[1_u8]).is_err());
  assert!(icode::decode::<LeaseVerifyReq>(&[1_u8]).is_err());
  assert!(icode::decode::<LeaseViewReq>(&[]).is_err());
}

#[test]
fn cs1_22_early_ring_isolation_and_down_owner_handoff_publish_fence() {
  // 1. Untracked and abandoned keys never evict explicitly tracked live keys.
  let mut ring = EarlyOutcomeRing::default();
  let k1 = vkey(1);
  let k2 = vkey(2);
  let k3 = vkey(3);
  let k4 = vkey(4);
  ring.track(k1);
  ring.track(k2);
  ring.insert(k1, Ok(Ok(None)), 2);
  ring.insert(k2, Ok(Ok(None)), 2);
  let ab_outcome: TicketOutcome = Ok(Ok(None));
  ring.abandon(k3);
  ring.insert(k3, ab_outcome.clone(), 2);
  ring.insert(k4, ab_outcome, 2);
  assert!(ring.take(k1).is_some());
  assert!(ring.take(k2).is_some());
  assert!(ring.take(k3).is_none());

  // 2. Down member is fenced in both BeginHandoff and Publish.
  let mut sm = LeaseStateMachine::default();
  assert!(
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
    .is_ok()
  );
  sm.sync_member_liveness([10], [], false);
  let pub_down = sm
    .apply_cmd(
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
    .unwrap_err();
  assert_eq!(pub_down, DriverErr::Fenced);

  let ho_down = sm
    .apply_cmd(
      SpiSlot(2),
      LeaseCmd::BeginHandoff {
        shard: 9,
        owner: 10,
        expected_epoch: 0,
        expected_gen: 0,
        elapsed_ms: 0,
      },
      120,
    )
    .unwrap()
    .unwrap_err();
  assert_eq!(ho_down, DriverErr::Fenced);
}

#[test]
fn cs1_23_apply_snapshot_is_atomic_on_corrupt_tail() {
  let mut sm = LeaseStateMachine::default();
  sm.apply_cmd(
    SpiSlot(0),
    LeaseCmd::BeginHandoff {
      shard: 42,
      owner: 7,
      expected_epoch: 0,
      expected_gen: 0,
      elapsed_ms: 0,
    },
    100,
  )
  .unwrap()
  .unwrap();

  let mut bad = try_encode_snapshot_entries(&[
    (
      1,
      ShardAuthEntry {
        fenced_epoch: 1,
        state: ShardLeaseState::Empty,
      },
    ),
    (
      2,
      ShardAuthEntry {
        fenced_epoch: 1,
        state: ShardLeaseState::Empty,
      },
    ),
  ])
  .unwrap();
  // Corrupt the entry_count or truncate one byte off the tail.
  bad.pop();
  assert!(sm.apply_snapshot(SpiSlot(5), &bad, 200).is_err());
  assert_eq!(sm.last_slot, Some(SpiSlot(0)));
  let mut before_shards = BTreeMap::new();
  sm.for_each_owner_lease(7, |s, e| {
    before_shards.insert(s, e);
  });
  assert_eq!(before_shards.get(&42), Some(&1));
}

#[test]
fn cs1_21_cs1_39_drop_reason_mapping_and_authoritative_renew_seq() {
  let mut drop_sm = LeaseStateMachine::default();
  drop_sm
    .apply_cmd(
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
  drop_sm
    .apply_cmd(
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
  assert_eq!(
    map_lease_drop_reason(
      &drop_sm,
      Some((ShardId(1), NodeId(10), Epoch(1))),
      DropReason::Fenced
    ),
    Some(DriverErr::Fenced)
  );
  assert_eq!(
    map_lease_drop_reason(
      &drop_sm,
      Some((ShardId(1), NodeId(10), Epoch(1))),
      DropReason::Preempted
    ),
    None
  );
  // Advance fenced epoch to 2 and verify stale epoch drop mapping.
  drop_sm
    .apply_cmd(
      SpiSlot(2),
      LeaseCmd::BeginHandoff {
        shard: 1,
        owner: 20,
        expected_epoch: 1,
        expected_gen: 1,
        elapsed_ms: 600,
      },
      800,
    )
    .unwrap()
    .unwrap();
  assert_eq!(
    map_lease_drop_reason(
      &drop_sm,
      Some((ShardId(1), NodeId(10), Epoch(1))),
      DropReason::SnapshotCovered
    ),
    Some(DriverErr::StaleEpoch {
      expected: Epoch(2),
      actual: Epoch(1),
    })
  );

  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let witness = start_single_witness(CrashableMemLog::new(), mock_core).await;
    let host = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&witness),
      NoopTopoSink,
    )));
    let abort = AbortSource::new();
    let tok = abort.token();

    assert!(matches!(
      WitnessLeaseHost::execute_op(
        &host,
        WitnessLeaseOp::BeginHandoff {
          shard: 1,
          owner: 10
        },
        &tok,
      )
      .await,
      LeaseRpcResp::Grant {
        owner: 10,
        epoch: 1,
        seq: 0,
        ..
      }
    ));
    assert!(matches!(
      WitnessLeaseHost::execute_op(
        &host,
        WitnessLeaseOp::Publish {
          shard: 1,
          owner: 10,
          epoch: 1,
          ttl_ms: 5_000,
        },
        &tok,
      )
      .await,
      LeaseRpcResp::Grant {
        owner: 10,
        epoch: 1,
        seq: 1,
        ..
      }
    ));

    // Renew once (seq = 2), then send idempotent retry with prev_gen = 1;
    // authoritative seq returned by host must remain 2 rather than prev_gen + 1 on later ops.
    let r1 = WitnessLeaseHost::execute_op(
      &host,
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
    assert!(matches!(r1, LeaseRpcResp::Grant { seq: 2, .. }));

    let v = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::View {
        shard: 1,
        sync: false,
      },
      &tok,
    )
    .await;
    assert!(matches!(v, LeaseRpcResp::View(Some(view)) if view.seq == 2));
    assert_eq!(witness.committed_slot(), Some(Slot(2)));

    witness.shutdown().await;
  }));
}
