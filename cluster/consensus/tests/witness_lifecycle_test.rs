//! Lifecycle tests for `WitnessNode`: shutdown draining (`IF11`), timer waiter hygiene (`IF50`),
//! persist budget under cancellations (`IF52`), and auto-reconfig coordination (`IF33`).

#[path = "support/mem_node.rs"]
pub mod mem_node;

use std::{
  collections::BTreeSet,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverErr as ConsensusDriverErr, WitnessDriver, WitnessNetCfg, WitnessNode,
};
use anydb_mock_cluster::{CrashPoint, CrashableMemLog};
use hio::{MockRuntime, PlatDriver, spawn_local, time::sleep};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use mem_node::{cluster_cfg, loopback, net_cfg, start_mem_node, start_mem_node_with_driver};
use memento_hash::NodeId;
use quepaxa_io::Slot;

async fn start_mem_learner(
  id: NodeId,
  members: &[NodeId],
  log: CrashableMemLog,
  cfg: WitnessNetCfg,
) -> WitnessNode<PlatDriver, CrashableMemLog> {
  let net_core = hio::current_net_core();
  let driver = WitnessDriver::open_learner(cluster_cfg(id, members), log, 0)
    .await
    .unwrap();
  let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
  WitnessNode::start(
    driver,
    PlainEndpoint::bind(
      net_core.clone(),
      loopback(),
      PlainCfg::new(route)
        .with_mode(PlainMode::Crc32c)
        .with_handshake_timeout(cfg.connect_timeout),
    )
    .unwrap(),
    PlainEndpoint::bind(
      net_core,
      loopback(),
      PlainCfg::new(route)
        .with_mode(PlainMode::Crc32c)
        .with_handshake_timeout(cfg.connect_timeout),
    )
    .unwrap(),
    cfg,
  )
  .unwrap()
}

#[hio::test]
async fn if11_shutdown_settles_inflight_append_replace_cancel_and_write_failure() {
  let members = [NodeId(1)];
  let log1 = CrashableMemLog::new();
  let n1 = Rc::new(start_mem_node(NodeId(1), &members, log1.clone()).await);
  log1.pause_persist();

  let n1_a = Rc::clone(&n1);
  let t1 = spawn_local(async move { n1_a.propose(b"inflight-append".to_vec()).await });
  log1.wait_persist_paused().await;

  let n1_b = Rc::clone(&n1);
  let t2 = spawn_local(async move { n1_b.propose(b"queued-append".to_vec()).await });
  let dl = Instant::now() + Duration::from_secs(2);
  while n1.stats().persist_queue_len < 1 {
    assert!(Instant::now() < dl, "timed out waiting for t2 enqueue");
    sleep(Duration::from_millis(1)).await;
  }
  assert_eq!(n1.stats().persist_queue_len, 1);
  assert_eq!(n1.stats().pending_persist_jobs, 2);

  let n1_s = Rc::clone(&n1);
  let shut1 = spawn_local(async move { n1_s.shutdown().await });
  while n1.stats().persist_queue_len > 0 {
    assert!(Instant::now() < dl, "timed out waiting for shut1 drain");
    sleep(Duration::from_millis(1)).await;
  }
  assert!(matches!(t2.await.unwrap(), Err(ConsensusDriverErr::Closed)));
  assert!(matches!(
    n1.propose(b"after-close".to_vec()).await,
    Err(ConsensusDriverErr::Closed)
  ));
  let sent_at_shut = n1.stats().sent_envelopes;

  log1.resume_persist();
  shut1.await.unwrap();
  assert!(matches!(t1.await.unwrap(), Err(ConsensusDriverErr::Closed)));
  let st1 = n1.stats();
  assert_eq!(st1.persist_queue_len, 0);
  assert_eq!(st1.pending_persist_jobs, 0);
  assert_eq!(st1.pending_persist_waiters, 0);
  assert_eq!(st1.leased_persist_permits, 0);
  assert_eq!(st1.sent_envelopes, sent_at_shut);
  let reopened1 = WitnessDriver::open(cluster_cfg(NodeId(1), &members), log1.reboot(), 1)
    .await
    .unwrap();
  assert_eq!(reopened1.committed_slot(), Some(Slot(0)));

  let log2 = CrashableMemLog::new();
  let n2 = Rc::new(start_mem_node(NodeId(1), &members, log2.clone()).await);
  n2.propose(b"slot-0".to_vec()).await.unwrap();
  while n2.committed_slot().is_none() {
    sleep(Duration::from_millis(5)).await;
  }
  log2.pause_persist();
  let n2_a = Rc::clone(&n2);
  let t_ckpt = spawn_local(async move { n2_a.compact_through(Slot(0), b"snap-0".to_vec()).await });
  log2.wait_persist_paused().await;
  let n2_b = Rc::clone(&n2);
  let t_q = spawn_local(async move { n2_b.propose(b"queued-after-ckpt".to_vec()).await });
  let dl2 = Instant::now() + Duration::from_secs(2);
  while n2.stats().persist_queue_len < 1 {
    assert!(Instant::now() < dl2, "timed out waiting for t_q enqueue");
    sleep(Duration::from_millis(1)).await;
  }

  let n2_s = Rc::clone(&n2);
  let shut2 = spawn_local(async move { n2_s.shutdown().await });
  while n2.stats().persist_queue_len > 0 {
    assert!(Instant::now() < dl2, "timed out waiting for shut2 drain");
    sleep(Duration::from_millis(1)).await;
  }
  assert!(matches!(
    t_q.await.unwrap(),
    Err(ConsensusDriverErr::Closed)
  ));
  assert!(matches!(
    n2.compact_through(Slot(0), b"after-close".to_vec()).await,
    Err(ConsensusDriverErr::Closed)
  ));
  log2.resume_persist();
  shut2.await.unwrap();
  assert!(matches!(
    t_ckpt.await.unwrap(),
    Err(ConsensusDriverErr::Closed)
  ));
  let st2 = n2.stats();
  assert_eq!(st2.persist_queue_len, 0);
  assert_eq!(st2.pending_persist_jobs, 0);
  assert_eq!(st2.pending_persist_waiters, 0);
  assert_eq!(st2.leased_persist_permits, 0);

  let c_members = [NodeId(1), NodeId(2), NodeId(3)];
  let cl1 = CrashableMemLog::new();
  let cl2 = CrashableMemLog::new();
  let cl3 = CrashableMemLog::new();
  let cn1 = Rc::new(start_mem_node(NodeId(1), &c_members, cl1.clone()).await);
  let cn2 = start_mem_node(NodeId(2), &c_members, cl2).await;
  let cn3 = start_mem_node(NodeId(3), &c_members, cl3).await;
  for a in [&*cn1, &cn2, &cn3] {
    for b in [&*cn1, &cn2, &cn3] {
      if a.self_id() != b.self_id() {
        a.try_set_peer_addr(b.self_id(), b.local_addr()).unwrap();
      }
    }
  }
  cl1.pause_persist();
  let cn1_a = Rc::clone(&cn1);
  let f1 = spawn_local(async move { cn1_a.propose(b"will-fail".to_vec()).await });
  cl1.wait_persist_paused().await;
  let cn1_b = Rc::clone(&cn1);
  let f2 = spawn_local(async move { cn1_b.propose(b"will-cancel".to_vec()).await });
  let dl3 = Instant::now() + Duration::from_secs(2);
  while cn1.stats().persist_queue_len < 1 {
    assert!(Instant::now() < dl3, "timed out waiting for f2 enqueue");
    sleep(Duration::from_millis(1)).await;
  }
  f2.cancel();
  cl1.arm_crash(CrashPoint::BeforeWalWrite);
  let sent_before = cn1.stats().sent_envelopes;
  let recv2_before = cn2.stats().recv_envelopes;
  let cn1_s = Rc::clone(&cn1);
  let shut3 = spawn_local(async move { cn1_s.shutdown().await });
  while cn1.stats().persist_queue_len > 0 {
    assert!(Instant::now() < dl3, "timed out waiting for shut3 drain");
    sleep(Duration::from_millis(1)).await;
  }
  cl1.resume_persist();
  shut3.await.unwrap();
  assert!(matches!(f1.await.unwrap(), Err(ConsensusDriverErr::Io(_))));
  let _ = f2.await;
  let st3 = cn1.stats();
  assert_eq!(st3.persist_queue_len, 0);
  assert_eq!(st3.pending_persist_jobs, 0);
  assert_eq!(st3.pending_persist_waiters, 0);
  assert_eq!(st3.leased_persist_permits, 0);
  assert_eq!(cn1.stats().sent_envelopes, sent_before);
  assert_eq!(cn2.stats().recv_envelopes, recv2_before);
  let reopened3 = WitnessDriver::open(cluster_cfg(NodeId(1), &c_members), cl1.reboot(), 2)
    .await
    .unwrap();
  assert_eq!(reopened3.committed_slot(), None);
  cn2.shutdown().await;
  cn3.shutdown().await;
}

#[test]
fn if50_timer_and_backoff_do_not_leak_shutdown_waiters() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let members = [NodeId(1), NodeId(2)];
    let cfg = WitnessNetCfg {
      tick_interval: Duration::from_millis(1),
      connect_timeout: Duration::from_millis(1),
      reconnect_backoff: Duration::from_millis(1),
      ..WitnessNetCfg::default()
    };
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let node = start_mem_node_with_driver(
      NodeId(1),
      &members,
      CrashableMemLog::new(),
      cfg,
      mock_core.clone(),
    )
    .await;
    node
      .try_set_peer_addr(
        NodeId(2),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1),
      )
      .unwrap();
    node
      .propose(b"trigger-peer-backoff".to_vec())
      .await
      .unwrap();

    while node.tick_now() < 10_000 || node.stats().dropped_envelopes < 1_000 {
      assert!(
        node.stats().live_shutdown_waiters <= 2,
        "shutdown waiters leaked: {}",
        node.stats().live_shutdown_waiters
      );
      sleep(Duration::from_millis(5)).await;
    }
    assert!(node.stats().live_shutdown_waiters <= 2);
    node.shutdown().await;
    assert_eq!(node.stats().live_shutdown_waiters, 0);

    let long_cfg = WitnessNetCfg {
      tick_interval: Duration::from_secs(3600),
      connect_timeout: Duration::from_secs(3600),
      reconnect_backoff: Duration::from_secs(3600),
      ..WitnessNetCfg::default()
    };
    let long_node = start_mem_node_with_driver(
      NodeId(1),
      &members,
      CrashableMemLog::new(),
      long_cfg,
      mock_core,
    )
    .await;
    sleep(Duration::from_millis(5)).await;
    assert_eq!(long_node.stats().live_shutdown_waiters, 1);
    long_node.shutdown().await;
    assert_eq!(long_node.stats().live_shutdown_waiters, 0);
  }));
}

#[hio::test]
async fn if52_bounded_persist_budget_under_concurrent_cancellations_and_failure() {
  let members = [NodeId(1)];
  let log = CrashableMemLog::new();
  let cfg = WitnessNetCfg {
    tick_interval: Duration::from_millis(10),
    max_pending_persist_batches: 8,
    ..WitnessNetCfg::default()
  };
  let node = Rc::new(
    start_mem_node_with_driver(
      NodeId(1),
      &members,
      log.clone(),
      cfg,
      hio::current_net_core(),
    )
    .await,
  );
  log.pause_persist();

  let mut handles = Vec::with_capacity(1000);
  for i in 0..1000_usize {
    let n = Rc::clone(&node);
    let h = spawn_local(async move { n.propose(format!("item-{i}").into_bytes()).await });
    if i % 2 == 0 {
      h.cancel();
    }
    handles.push((i, h));
  }

  sleep(Duration::from_millis(60)).await;
  let st = node.stats();
  assert!(st.pending_persist_jobs <= 8);
  assert!(st.leased_persist_permits <= 8);
  assert!(st.peak_pending_persist <= 8);
  assert!(node.tick_now() > 0, "same-core timer must keep advancing");

  log.resume_persist();
  let mut seen_slots = BTreeSet::new();
  for (i, h) in handles {
    let res = h.await;
    if i % 2 == 1 {
      let (key, slot) = res
        .unwrap()
        .unwrap_or_else(|err| panic!("non-cancelled proposal {i} must reach terminal Ok: {err:?}"));
      assert!(key.seq >= 1, "proposal key sequence must be >= 1: {key:?}");
      assert!(
        slot < Slot(500),
        "committed slot out of 500-proposal range: {slot:?}"
      );
      assert!(
        seen_slots.insert(slot),
        "duplicate slot assigned under cancellation: {slot:?}"
      );
    }
  }
  assert_eq!(seen_slots.len(), 500);
  assert_eq!(node.committed_slot(), Some(Slot(499)));
  let after = node.stats();
  assert_eq!(after.leased_persist_permits, 0);
  assert_eq!(after.pending_persist_jobs, 0);
  assert_eq!(after.pending_persist_waiters, 0);

  log.pause_persist();
  let mut fail_handles = Vec::new();
  for i in 0..16_usize {
    let n = Rc::clone(&node);
    fail_handles.push(spawn_local(async move {
      n.propose(format!("fail-{i}").into_bytes()).await
    }));
  }
  log.wait_persist_paused().await;
  log.arm_crash(CrashPoint::BeforeWalWrite);
  log.resume_persist();
  for h in fail_handles {
    let _ = h.await;
  }
  assert_eq!(node.stats().leased_persist_permits, 0);
  assert_eq!(node.stats().pending_persist_jobs, 0);
  node.shutdown().await;
  assert_eq!(node.stats().leased_persist_permits, 0);
}

#[hio::test]
async fn if33_auto_reconfig_respects_persist_budget_under_paused_checkpoint() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let log1 = CrashableMemLog::new();
  let log2 = CrashableMemLog::new();
  let log3 = CrashableMemLog::new();
  let log4 = CrashableMemLog::new();

  let cfg1 = WitnessNetCfg {
    max_pending_persist_batches: 1,
    ..net_cfg()
  };
  let n1 = Rc::new(
    start_mem_node_with_driver(
      NodeId(1),
      &members,
      log1.clone(),
      cfg1,
      hio::current_net_core(),
    )
    .await,
  );
  let n2 = start_mem_node(NodeId(2), &members, log2).await;
  let n3 = start_mem_node(NodeId(3), &members, log3).await;
  let n4 = start_mem_learner(NodeId(4), &members, log4, net_cfg()).await;

  let addrs = [n1.local_addr(), n2.local_addr(), n3.local_addr()];
  n1.try_set_peer_addr(NodeId(2), addrs[1]).unwrap();
  n1.try_set_peer_addr(NodeId(3), addrs[2]).unwrap();
  n2.try_set_peer_addr(NodeId(1), addrs[0]).unwrap();
  n2.try_set_peer_addr(NodeId(3), addrs[2]).unwrap();
  n3.try_set_peer_addr(NodeId(1), addrs[0]).unwrap();
  n3.try_set_peer_addr(NodeId(2), addrs[1]).unwrap();
  n4.try_set_peer_addr(NodeId(1), addrs[0]).unwrap();
  n4.try_set_peer_addr(NodeId(2), addrs[1]).unwrap();
  n4.try_set_peer_addr(NodeId(3), addrs[2]).unwrap();

  for i in 0..2_u64 {
    n1.propose(format!("if33-init-{i}").into_bytes())
      .await
      .unwrap();
  }
  let dl = Instant::now() + Duration::from_secs(5);
  while n1.committed_slot() < Some(Slot(1)) {
    assert!(Instant::now() < dl);
    sleep(Duration::from_millis(10)).await;
  }
  for n in [&*n1, &n2, &n3] {
    n.add_candidate(NodeId(4), n4.local_addr()).unwrap();
  }
  let dl = Instant::now() + Duration::from_secs(5);
  while n4.committed_slot() < Some(Slot(1)) {
    assert!(Instant::now() < dl);
    sleep(Duration::from_millis(10)).await;
  }

  for n in [&*n1, &n2, &n3] {
    n.set_peer_blocked(NodeId(4), true);
  }
  for id in members {
    n4.set_peer_blocked(id, true);
  }
  n1.propose(b"if33-slot-2".to_vec()).await.unwrap();
  let dl = Instant::now() + Duration::from_secs(5);
  while n1.committed_slot() < Some(Slot(2)) {
    assert!(Instant::now() < dl);
    sleep(Duration::from_millis(10)).await;
  }

  n1.begin_reconfig(
    vec![NodeId(1), NodeId(2), NodeId(4)],
    vec![(NodeId(4), n4.local_addr())],
  )
  .await
  .unwrap();

  log1.pause_persist();
  let n1_ckpt = Rc::clone(&n1);
  let ckpt_task =
    spawn_local(async move { n1_ckpt.compact_through(Slot(2), b"ckpt".to_vec()).await });
  log1.wait_persist_paused().await;

  for n in [&*n1, &n2, &n3] {
    n.set_peer_blocked(NodeId(4), false);
  }
  for id in members {
    n4.set_peer_blocked(id, false);
  }
  let dl = Instant::now() + Duration::from_secs(5);
  while n4.committed_slot() < Some(Slot(2)) {
    assert!(Instant::now() < dl);
    sleep(Duration::from_millis(10)).await;
  }

  let tick_before = n1.tick_now();
  sleep(Duration::from_millis(100)).await;
  assert!(n1.tick_now() > tick_before);
  let st_paused = n1.stats();
  assert!(st_paused.pending_persist_jobs <= 1);
  assert!(st_paused.peak_pending_persist <= 1);
  assert!(st_paused.leased_persist_permits <= 1);
  assert_eq!(n1.member_li(), &[NodeId(1), NodeId(2), NodeId(3)]);

  log1.resume_persist();
  ckpt_task.await.unwrap().unwrap();
  let dl = Instant::now() + Duration::from_secs(15);
  while n1.member_li() != [NodeId(1), NodeId(2), NodeId(4)]
    || n4.member_li() != [NodeId(1), NodeId(2), NodeId(4)]
  {
    assert!(Instant::now() < dl);
    sleep(Duration::from_millis(15)).await;
  }
  assert!(n1.stats().peak_pending_persist <= 1);

  n1.shutdown().await;
  n2.shutdown().await;
  n3.shutdown().await;
  n4.shutdown().await;
  let st_end = n1.stats();
  assert_eq!(st_end.leased_persist_permits, 0);
  assert_eq!(st_end.pending_persist_jobs, 0);
  assert_eq!(st_end.pending_persist_waiters, 0);
}
