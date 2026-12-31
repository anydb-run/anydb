//! Regression tests (`LR2_37`) for witness fence wakeup and `ProposalDropped` delivery.

pub mod common;

use core::cell::Cell;
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_kv_shard::ShardLeaseClient;
use anydb_mock_cluster::CrashableMemLog;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{ConsensusEvent, DriverErr, DropReason, LeaseSpi};
use anydb_spi_type::{NodeId, ShardId};
use common::{SharedWitnessDriver, make_mgr, set_isolated, start_witness, wire_witnesses};
use hio::{spawn_local, time::sleep};
use memento_hash::NodeId as RingNodeId;

#[hio::test]
async fn lr2_37_fence_wakes_hanging_acquire_before_quorum_timeout() {
  let obj = MemObjStore::new();
  let members = [RingNodeId(1), RingNodeId(2), RingNodeId(3)];
  let wnodes = vec![
    Rc::new(start_witness(members[0], &members, CrashableMemLog::new()).await),
    Rc::new(start_witness(members[1], &members, CrashableMemLog::new()).await),
    Rc::new(start_witness(members[2], &members, CrashableMemLog::new()).await),
  ];
  wire_witnesses(&wnodes, &members);
  set_isolated(&wnodes, &members, members[0], true);

  let clock = Rc::new(Cell::new(1_000_u64));
  let (_dir, mgr) = make_mgr("lr2-37", NodeId(1), 500, obj, clock).await;
  let quorum_timeout = Duration::from_secs(10);
  let mut client = ShardLeaseClient::new(mgr, SharedWitnessDriver(Rc::clone(&wnodes[0])))
    .with_event_notify(wnodes[0].event_notify())
    .with_quorum_timeout(quorum_timeout);

  let w1_fence = Rc::clone(&wnodes[0]);
  let fence_task = spawn_local(async move {
    sleep(Duration::from_millis(50)).await;
    w1_fence.fence();
  });

  let started = Instant::now();
  let res = client.acquire(ShardId(37)).await;
  let elapsed = started.elapsed();

  assert!(
    matches!(res, Err(DriverErr::Fenced)),
    "expected Fenced, got {res:?}"
  );
  assert!(
    elapsed < Duration::from_secs(2),
    "fence wakeup took {elapsed:?}, expected well below quorum_timeout {quorum_timeout:?}"
  );

  let _ = fence_task.await;
  drop(client);
  for node in wnodes {
    node.shutdown().await;
  }
}

#[hio::test]
async fn lr2_37_witness_fence_emits_proposal_dropped_event() {
  let members = [RingNodeId(1), RingNodeId(2), RingNodeId(3)];
  let wnodes = vec![
    Rc::new(start_witness(members[0], &members, CrashableMemLog::new()).await),
    Rc::new(start_witness(members[1], &members, CrashableMemLog::new()).await),
    Rc::new(start_witness(members[2], &members, CrashableMemLog::new()).await),
  ];
  wire_witnesses(&wnodes, &members);
  set_isolated(&wnodes, &members, members[0], true);

  let (key, _slot) = wnodes[0].propose(b"lr2-37-drop".to_vec()).await.unwrap();
  wnodes[0].fence();
  assert!(wnodes[0].is_fenced());

  let events = wnodes[0].drain_events();
  let saw_drop = events.iter().any(|ev| {
    matches!(
      ev,
      ConsensusEvent::ProposalDropped {
        key: ev_key,
        reason: DropReason::Fenced,
        ..
      } if (ev_key.origin.0, ev_key.incarnation, ev_key.seq)
        == (key.origin.0, key.incarnation, key.seq)
    )
  });
  assert!(saw_drop, "expected ProposalDropped::Fenced for {key:?}");

  for node in wnodes {
    node.shutdown().await;
  }
}
