//! AR12_01 end-to-end regression tests for internal noop `Action::Skip` / `ConsensusEvent::Skip`:
//! `WitnessDriver` action/recovery replay and `WitnessLeaseHost` gap-skip + writes + restart.

#[path = "common/lease_fixture.rs"]
mod fixture;
#[path = "support/sim_net.rs"]
mod sim_net;

use core::cell::RefCell;
use std::rc::Rc;

use anydb_cluster_consensus::{
  CrashableMemLog, WitnessDriver,
  lease_sm::{
    host::{WitnessLeaseHost, WitnessLeaseOp},
    rpc::{LeaseRpcResp, WireLeaseView},
  },
};
use anydb_spi_cluster::{ConsensusEvent, Slot as SpiSlot};
use anydb_spi_type::ShardId;
use fixture::{NoopTopoSink, new_mock_runtime, start_single_witness};
use hio_net::NetCore;
use hio_sync::AbortSource;
use memento_hash::NodeId;
use quepaxa_io::{ConfigCmd, Slot};
use sim_net::{SimNet, cfg_for};

#[hio::test]
async fn ar12_01_witness_driver_emits_skip_for_noop_and_preserves_order_on_replay() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let mut logs = [
    CrashableMemLog::new(),
    CrashableMemLog::new(),
    CrashableMemLog::new(),
  ];
  let mut drivers = Vec::with_capacity(members.len());
  for (&id, log) in members.iter().zip(logs.iter().cloned()) {
    drivers.push(
      WitnessDriver::open(cfg_for(id, &members), log, 0)
        .await
        .unwrap(),
    );
  }
  let mut net = SimNet::new(members.to_vec(), drivers);

  let (_, out0) = net.nodes[0].propose(b"biz-0".to_vec()).await.unwrap();
  net.record_out(0, out0).await;
  assert!(net.drive_until(1, 40).await);

  let (_, out1) = net.nodes[0]
    .propose(ConfigCmd::encode_noop())
    .await
    .unwrap();
  net.record_out(0, out1).await;
  assert!(net.drive_until(2, 40).await);
  assert_eq!(net.nodes[0].committed_slot(), Some(Slot(1)));
  assert!(!net.decided.contains_key(&Slot(1)));

  let (_, out2) = net.nodes[0].propose(b"biz-2".to_vec()).await.unwrap();
  net.record_out(0, out2).await;
  assert!(net.drive_until(3, 40).await);

  assert_eq!(net.nodes[0].committed_slot(), Some(Slot(2)));

  let mut single = WitnessDriver::open(cfg_for(NodeId(1), &[NodeId(1)]), CrashableMemLog::new(), 0)
    .await
    .unwrap();
  let (_, out_skip) = single.propose(ConfigCmd::encode_noop()).await.unwrap();
  assert_eq!(out_skip.skipped_slots, vec![Slot(0)]);
  assert!(out_skip.commits.is_empty());
  assert_eq!(single.committed_slot(), Some(Slot(0)));
  assert_eq!(single.next_commit_slot(), Slot(1));

  let mut reopened = WitnessDriver::open(cfg_for(NodeId(1), &members), logs[0].reboot(), 1)
    .await
    .unwrap();
  let ev = reopened.drain_events();
  assert_eq!(ev.len(), 3);
  assert!(matches!(
    &ev[0],
    ConsensusEvent::Commit(c) if c.slot == SpiSlot(0) && c.payload == b"biz-0"
  ));
  assert_eq!(ev[1], ConsensusEvent::Skip { slot: SpiSlot(1) });
  assert!(matches!(
    &ev[2],
    ConsensusEvent::Commit(c) if c.slot == SpiSlot(2) && c.payload == b"biz-2"
  ));

  reopened
    .compact_through(Slot(0), b"snap-0".to_vec())
    .await
    .unwrap();
  let mut reopened_snap = WitnessDriver::open(cfg_for(NodeId(1), &members), logs[0].reboot(), 2)
    .await
    .unwrap();
  let ev_snap = reopened_snap.drain_events();
  assert_eq!(ev_snap.len(), 3);
  assert!(matches!(
    &ev_snap[0],
    ConsensusEvent::Snapshot { through: SpiSlot(0), state_byte } if state_byte == b"snap-0"
  ));
  assert_eq!(ev_snap[1], ConsensusEvent::Skip { slot: SpiSlot(1) });
  assert!(matches!(
    &ev_snap[2],
    ConsensusEvent::Commit(c) if c.slot == SpiSlot(2) && c.payload == b"biz-2"
  ));
  logs[0] = logs[0].reboot();
}

#[test]
fn ar12_01_witness_lease_host_skips_gap_slot_continues_writes_and_replays_after_restart() {
  let rt = new_mock_runtime();
  rt.block_on(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let log = CrashableMemLog::new();
    let w1 = start_single_witness(log.clone(), mock_core.clone()).await;
    let host1 = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&w1),
      NoopTopoSink,
    )));
    let abort = AbortSource::new();
    let tok = abort.token();

    // Slot(0): initial internal noop skip before any lease command.
    w1.propose(ConfigCmd::encode_noop()).await.unwrap();
    host1.borrow_mut().drain_events();
    assert_eq!(host1.borrow().lease_sm.last_slot, Some(SpiSlot(0)));
    assert_eq!(
      host1.borrow().view_resp(ShardId(7)),
      LeaseRpcResp::View(None)
    );

    // Slot(1): BeginHandoff.
    let h = WitnessLeaseHost::execute_op(
      &host1,
      WitnessLeaseOp::BeginHandoff {
        shard: 7,
        owner: 11,
      },
      &tok,
    )
    .await;
    assert!(matches!(
      h,
      LeaseRpcResp::Grant {
        owner: 11,
        epoch: 1,
        seq: 0,
        ttl_ms: 0
      }
    ));

    // Slot(2): mid-stream internal noop gap-fill skip, then Slot(3) Publish continues cleanly.
    w1.propose(ConfigCmd::encode_noop()).await.unwrap();
    let p = WitnessLeaseHost::execute_op(
      &host1,
      WitnessLeaseOp::Publish {
        shard: 7,
        owner: 11,
        epoch: 1,
        ttl_ms: 5_000,
      },
      &tok,
    )
    .await;
    assert!(matches!(
      p,
      LeaseRpcResp::Grant {
        owner: 11,
        epoch: 1,
        seq: 1,
        ttl_ms: 5_000
      }
    ));
    assert_eq!(host1.borrow().lease_sm.last_slot, Some(SpiSlot(3)));

    w1.shutdown().await;
    drop(host1);

    // Cold-restart replay must apply Skip(0), Commit(1), Skip(2), Commit(3) without TornLog.
    let w2 = start_single_witness(log.reboot(), mock_core).await;
    let host2 = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&w2),
      NoopTopoSink,
    )));
    host2.borrow_mut().drain_events();
    assert_eq!(host2.borrow().lease_sm.last_slot, Some(SpiSlot(3)));
    assert_eq!(
      host2.borrow().view_resp(ShardId(7)),
      LeaseRpcResp::View(Some(WireLeaseView {
        fenced_epoch: 1,
        owner: Some(11),
        epoch: 1,
        seq: 1,
        ttl_ms: 5_000,
      }))
    );

    // Post-restart lease renewal at Slot(4) continues smoothly.
    let r = WitnessLeaseHost::execute_op(
      &host2,
      WitnessLeaseOp::Renew {
        shard: 7,
        owner: 11,
        epoch: 1,
        prev_gen: 1,
        ttl_ms: 5_000,
      },
      &tok,
    )
    .await;
    assert!(matches!(
      r,
      LeaseRpcResp::Grant {
        owner: 11,
        epoch: 1,
        seq: 2,
        ttl_ms: 5_000
      }
    ));
    assert_eq!(host2.borrow().lease_sm.last_slot, Some(SpiSlot(4)));

    w2.shutdown().await;
  });
}
