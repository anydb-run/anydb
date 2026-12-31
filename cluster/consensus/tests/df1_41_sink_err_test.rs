//! Regression tests for `DF1_41`: `WitnessTopoSink` error propagation into `WitnessLeaseHost`.

use anydb_cluster_consensus::DurableLog;
#[path = "common/lease_fixture.rs"]
mod fixture;

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::rc::Rc;

use anydb_cluster_consensus::{
  WitnessDriver, WitnessNetCfg, WitnessNode,
  lease_sm::{
    LeaseStateMachine,
    host::{TAG_TOPO, WireJointSnapshot, WitnessLeaseHost, WitnessLeaseOp, WitnessTopoSink},
    rpc::{LeaseRpcResp, WireLeaseErr},
    try_encode_snapshot,
  },
};
use anydb_mock_cluster::CrashableMemLog;
use anydb_spi_cluster::{
  DriverErr as SpiDriverErr, DriverResult as SpiDriverResult, DropReason, Slot as SpiSlot,
  ValueKey as SpiValueKey,
};
use fixture::{loopback, new_mock_runtime, start_single_witness};
use hio::{spawn_local, time::sleep};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_sync::AbortSource;
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, PersistRecord, Proposal, Slot, Snapshot, ValueKey};

struct FailingTopoSink {
  fail_commit: Cell<bool>,
  fail_snap: Cell<bool>,
  fenced_seen: Cell<bool>,
  state_slots: RefCell<Vec<Option<SpiSlot>>>,
}

impl FailingTopoSink {
  fn new(fail_commit: bool, fail_snap: bool) -> Self {
    Self {
      fail_commit: Cell::new(fail_commit),
      fail_snap: Cell::new(fail_snap),
      fenced_seen: Cell::new(false),
      state_slots: RefCell::new(Vec::new()),
    }
  }
}

impl WitnessTopoSink for FailingTopoSink {
  fn on_snapshot(&self, _through: SpiSlot, _state_byte: Vec<u8>) -> SpiDriverResult<()> {
    if self.fail_snap.get() {
      Err(SpiDriverErr::TornLog { offset: 5 })
    } else {
      Ok(())
    }
  }

  fn on_config_changed(&self, _slot: SpiSlot) {}

  fn on_commit(
    &self,
    slot: SpiSlot,
    _payload: &[u8],
    _leases: &LeaseStateMachine,
  ) -> SpiDriverResult<()> {
    if self.fail_commit.get() {
      Err(SpiDriverErr::TornLog { offset: slot.0 })
    } else {
      Ok(())
    }
  }

  fn on_state(&self, committed_slot: Option<SpiSlot>, fenced: bool) {
    self.state_slots.borrow_mut().push(committed_slot);
    if fenced {
      self.fenced_seen.set(true);
    }
  }

  fn on_proposal_dropped(&self, _key: SpiValueKey, _reason: DropReason) {}
}

#[test]
fn df1_41_topo_sink_commit_err_fences_lease_host() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let core = NetCore::new(Rc::clone(rt.driver()));
    let witness = start_single_witness(CrashableMemLog::new(), core).await;
    let sink = FailingTopoSink::new(true, false);
    let host = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&witness),
      sink,
    )));
    let abort = AbortSource::new();
    let tok = abort.token();

    let mut payload = vec![TAG_TOPO];
    payload.extend_from_slice(&[0xFF, 0x00, 0xAB]);
    let w_prop = Rc::clone(&witness);
    let prop_task = spawn_local(async move { w_prop.propose(payload).await });
    let (_, slot) = prop_task.await.unwrap().unwrap();
    assert_eq!(slot, Slot(0));

    let notify = witness.event_notify();
    while witness.committed_slot() < Some(Slot(0)) {
      let _ = hio::select(sleep(Duration::from_millis(20)), notify.notified()).await;
    }

    host.borrow_mut().drain_events();
    let resp = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::BeginHandoff {
        shard: 1,
        owner: 10,
      },
      &tok,
    )
    .await;
    assert!(
      matches!(resp, LeaseRpcResp::Err(WireLeaseErr::TornLog { offset: 0 })),
      "expected immediate TornLog rejection after sink on_commit failure, got {resp:?}"
    );
    let view = host.borrow().view_resp(anydb_spi_type::ShardId(1));
    assert!(matches!(
      view,
      LeaseRpcResp::Err(WireLeaseErr::TornLog { offset: 0 })
    ));

    witness.shutdown().await;
  }));
}

#[test]
fn df1_41_topo_sink_snapshot_err_fences_lease_host() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let core = NetCore::new(Rc::clone(rt.driver()));
    let log = CrashableMemLog::new();
    let c_cfg = ConsensusCfg {
      self_id: NodeId(1),
      member_li: vec![NodeId(1)],
      retransmit_tick: 2,
      heartbeat_tick: 2,
      max_payload_byte: 4096,
    };
    let seed_driver = WitnessDriver::open(c_cfg.clone(), log.clone(), 0)
      .await
      .unwrap();
    let mut seed_recs = seed_driver.replica().export_checkpoint(None);
    drop(seed_driver);

    let lease_snap = try_encode_snapshot(&Default::default()).unwrap();
    let joint = icode::encode(&WireJointSnapshot {
      lease_bytes: lease_snap.as_slice(),
      topo_bytes: [0xDE_u8, 0xAD, 0xBE, 0xEF].as_slice(),
    });
    for rec in &mut seed_recs {
      if let PersistRecord::Meta {
        next_commit_slot,
        snap_through,
        ..
      } = rec
      {
        *next_commit_slot = 6;
        *snap_through = Some(Slot(5));
      }
    }
    seed_recs.push(PersistRecord::Snapshot(Snapshot::new(Slot(5), joint)));
    seed_recs.push(PersistRecord::Decided {
      slot: Slot(6),
      proposal: Proposal {
        priority: 1,
        key: ValueKey {
          origin: NodeId(1),
          incarnation: 1,
          seq: 1,
        },
        payload: vec![TAG_TOPO, 1, 2, 3],
      },
    });
    seed_recs.push(PersistRecord::CommitFrontier {
      next_commit_slot: 6,
    });

    let mut seeded_log = CrashableMemLog::new();
    DurableLog::replace_checkpoint(&mut seeded_log, &seed_recs)
      .await
      .unwrap();

    let driver = WitnessDriver::open(c_cfg, seeded_log, 0).await.unwrap();
    let route = DcidRoute::new(0, 1);
    let cfg_net = WitnessNetCfg::default();
    let witness = Rc::new(
      WitnessNode::start(
        driver,
        PlainEndpoint::bind(
          core.clone(),
          loopback(),
          PlainCfg::new(route).with_mode(PlainMode::Crc32c),
        )
        .unwrap(),
        PlainEndpoint::bind(
          core,
          loopback(),
          PlainCfg::new(route).with_mode(PlainMode::Crc32c),
        )
        .unwrap(),
        cfg_net,
      )
      .unwrap(),
    );

    let sink = FailingTopoSink::new(false, true);
    let host = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&witness),
      sink,
    )));
    host.borrow_mut().drain_events();

    let abort = AbortSource::new();
    let tok = abort.token();
    let resp = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::View {
        shard: 0,
        sync: false,
      },
      &tok,
    )
    .await;
    assert!(
      matches!(resp, LeaseRpcResp::Err(WireLeaseErr::TornLog { offset: 5 })),
      "expected immediate TornLog rejection after sink on_snapshot failure, got {resp:?}"
    );

    witness.shutdown().await;
  }));
}
