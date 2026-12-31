//! C02 multi-node partition/restart scenarios and `IF51` live reconfiguration lifecycle tests.

mod c02_helpers;

use std::{
  cell::Cell,
  net::UdpSocket,
  path::PathBuf,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverErr, ERR_BAD_REQUEST, EnvelopeAck, M_ENVELOPE, M_SNAP_STREAM, SVC_WITNESS, WitnessDriver,
  WitnessNode,
};
use anydb_mock_cluster::{CrashableMemLog, envelope_to_wire};
use c02_helpers::{
  StallSnapHandler, TempDirGuard, loopback, make_temp_dir, run_cluster_partition_restart_scenario,
  start_learner_node, start_node, test_net_cfg, wait_outbox_zero, wait_peer_tasks, wait_single_cfg,
};
use hio::{PlatDriver, current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, CallOpts, MsgKind, RpcClient, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcServer,
  encode_msg, write_frame,
};
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, ConsensusErr, Envelope, Msg, Proposal, Slot, ValueKey};

#[derive(Clone)]
struct CountingStallHandler {
  snap_started: Rc<Cell<usize>>,
}

impl RpcHandler<PlatDriver> for CountingStallHandler {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    if first.method_id == M_SNAP_STREAM {
      self
        .snap_started
        .set(self.snap_started.get().saturating_add(1));
      sleep(Duration::from_secs(10)).await;
      return Ok(());
    }
    let ack = encode_msg(&EnvelopeAck {
      ok: true,
      deduplicated: false,
    })?;
    write_frame(
      &mut stream,
      &RpcFrame::new(MsgKind::RespOk, SVC_WITNESS, M_ENVELOPE, ack),
      true,
    )
    .await
  }
}

async fn open_partition_probe_driver(total: usize) -> WitnessDriver<CrashableMemLog> {
  let members: Vec<NodeId> = (1..=total as u64).map(NodeId).collect();
  WitnessDriver::open(
    ConsensusCfg {
      self_id: NodeId(1),
      member_li: members,
      retransmit_tick: 2,
      heartbeat_tick: 2,
      max_payload_byte: 4096,
    },
    CrashableMemLog::new(),
    0,
  )
  .await
  .unwrap()
}

#[hio::test]
async fn five_node_partition_minority_zero_commit_and_snapshot_budget_catchup() {
  let snap_bytes = 160 * 1024;
  run_cluster_partition_restart_scenario("n5", 5, 3, snap_bytes).await;
  let drv = open_partition_probe_driver(5).await;
  assert_eq!(drv.member_li().len(), 5);
  assert_eq!(drv.committed_slot(), None);
  assert!(snap_bytes > test_net_cfg().max_snap_queue_bytes);
}

#[hio::test]
async fn seven_node_disconnect_restart_and_minority_zero_commit() {
  let snap_bytes = 128 * 1024;
  run_cluster_partition_restart_scenario("n7", 7, 4, snap_bytes).await;
  let drv = open_partition_probe_driver(7).await;
  assert_eq!(drv.member_li().len(), 7);
  assert_eq!(drv.committed_slot(), None);
  assert!(snap_bytes > test_net_cfg().max_snap_queue_bytes);
}

#[hio::test]
async fn nine_node_disconnect_restart_and_minority_zero_commit() {
  let snap_bytes = 128 * 1024;
  run_cluster_partition_restart_scenario("n9", 9, 5, snap_bytes).await;
  let drv = open_partition_probe_driver(9).await;
  assert_eq!(drv.member_li().len(), 9);
  assert_eq!(drv.committed_slot(), None);
  assert!(snap_bytes > test_net_cfg().max_snap_queue_bytes);
}

#[hio::test]
async fn if51_live_replace_catchup_zero_restarts_and_exited_rejection() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let dirs: Vec<PathBuf> = (1..=4).map(|i| make_temp_dir("if51_rep", i)).collect();
  let _guard = TempDirGuard(dirs.clone());
  let cfg = test_net_cfg();

  let n1 = start_node(NodeId(1), &members, dirs[0].clone(), cfg.clone()).await;
  let n2 = start_node(NodeId(2), &members, dirs[1].clone(), cfg.clone()).await;
  let n3 = start_node(NodeId(3), &members, dirs[2].clone(), cfg.clone()).await;
  let n1_addr = n1.local_addr();
  let n2_addr = n2.local_addr();
  n1.try_set_peer_addr(NodeId(2), n2_addr).unwrap();
  n1.try_set_peer_addr(NodeId(3), n3.local_addr()).unwrap();
  n2.try_set_peer_addr(NodeId(1), n1_addr).unwrap();
  n2.try_set_peer_addr(NodeId(3), n3.local_addr()).unwrap();
  n3.try_set_peer_addr(NodeId(1), n1_addr).unwrap();
  n3.try_set_peer_addr(NodeId(2), n2_addr).unwrap();

  // Repeated rejection of an out-of-group peer must report NotMember every time.
  for _ in 0..2 {
    assert!(matches!(
      n1.try_set_peer_addr(NodeId(99), loopback()),
      Err(DriverErr::Consensus(ConsensusErr::NotMember(id))) if id == NodeId(99)
    ));
  }
  assert!(n1.stats().rejected_addr_updates >= 2);

  for s in 0..=2_u64 {
    n1.propose(format!("init-{s}").into_bytes()).await.unwrap();
  }
  let deadline = Instant::now() + Duration::from_secs(20);
  while n1.committed_slot() < Some(Slot(2)) || n2.committed_slot() < Some(Slot(2)) {
    assert!(Instant::now() < deadline);
    sleep(Duration::from_millis(20)).await;
  }

  let n4 = start_learner_node(NodeId(4), &members, dirs[3].clone(), cfg).await;
  assert!(matches!(
    n4.propose(b"early-4".to_vec()).await,
    Err(DriverErr::Consensus(ConsensusErr::NotVoter(NodeId(4))))
  ));
  n4.try_set_peer_addr(NodeId(1), n1_addr).unwrap();
  n4.try_set_peer_addr(NodeId(2), n2_addr).unwrap();
  assert!(matches!(
    n1.propose_joint(vec![NodeId(1), NodeId(2), NodeId(4)])
      .await,
    Err(DriverErr::Consensus(ConsensusErr::CatchupIncomplete(
      NodeId(4)
    )))
  ));
  n1.add_candidate(NodeId(4), n4.local_addr()).unwrap();
  n2.add_candidate(NodeId(4), n4.local_addr()).unwrap();

  let deadline = Instant::now() + Duration::from_secs(20);
  while n4.committed_slot() < Some(Slot(2)) {
    assert!(Instant::now() < deadline);
    sleep(Duration::from_millis(20)).await;
  }
  n1.begin_reconfig(
    vec![NodeId(1), NodeId(2), NodeId(4)],
    vec![(NodeId(4), n4.local_addr())],
  )
  .await
  .unwrap();

  wait_single_cfg(
    &n1,
    &[NodeId(1), NodeId(2), NodeId(4)],
    Duration::from_secs(20),
  )
  .await;
  wait_single_cfg(
    &n2,
    &[NodeId(1), NodeId(2), NodeId(4)],
    Duration::from_secs(20),
  )
  .await;
  wait_single_cfg(
    &n4,
    &[NodeId(1), NodeId(2), NodeId(4)],
    Duration::from_secs(20),
  )
  .await;
  assert_eq!(n1.local_addr(), n1_addr);
  assert_eq!(n2.local_addr(), n2_addr);
  assert_eq!(n1.comm_peer_li(), vec![NodeId(2), NodeId(4)]);
  assert_eq!(n2.comm_peer_li(), vec![NodeId(1), NodeId(4)]);
  assert_eq!(n4.comm_peer_li(), vec![NodeId(1), NodeId(2)]);
  wait_peer_tasks(&n1, 2, Duration::from_secs(2)).await;
  wait_peer_tasks(&n2, 2, Duration::from_secs(2)).await;

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 77)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(n1_addr).await.unwrap();
  let client = RpcClient::new(conn.clone());
  let exited_hb = envelope_to_wire(&Envelope {
    from: NodeId(3),
    to: NodeId(1),
    msg: Msg::Heartbeat {
      sender: NodeId(3),
      committed_slot: n1.committed_slot(),
    },
  });
  let rejected: Result<EnvelopeAck, RpcErr> = client
    .unary_with_opts(
      SVC_WITNESS,
      M_ENVELOPE,
      &exited_hb,
      CallOpts::default().with_timeout(Duration::from_secs(2)),
    )
    .await;
  assert!(matches!(
    rejected,
    Err(RpcErr::Status {
      code: ERR_BAD_REQUEST,
      ..
    })
  ));

  let (_, post_slot) = n1.propose(b"post-replace".to_vec()).await.unwrap();
  let deadline = Instant::now() + Duration::from_secs(5);
  while n4.committed_slot() < Some(post_slot) {
    assert!(Instant::now() < deadline);
    sleep(Duration::from_millis(20)).await;
  }
  conn.close().await;
  n1.shutdown().await;
  n2.shutdown().await;
  n3.shutdown().await;
  n4.shutdown().await;
}

#[hio::test]
async fn if51_removal_cancels_mid_dial_mid_snap_pull_and_mid_backlog() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let dirs: Vec<PathBuf> = (1..=4).map(|i| make_temp_dir("if51_cancel", i)).collect();
  let _guard = TempDirGuard(dirs.clone());
  let mut cfg = test_net_cfg();
  cfg.connect_timeout = Duration::from_millis(1200);
  cfg.rpc_timeout = Duration::from_millis(1200);

  let n1 = start_node(NodeId(1), &members, dirs[0].clone(), cfg.clone()).await;
  let n2 = start_node(NodeId(2), &members, dirs[1].clone(), cfg.clone()).await;
  let n3 = start_node(NodeId(3), &members, dirs[2].clone(), cfg.clone()).await;
  let blackhole = UdpSocket::bind(loopback()).unwrap();
  let bh_addr = blackhole.local_addr().unwrap();
  n1.try_set_peer_addr(NodeId(2), n2.local_addr()).unwrap();
  n1.try_set_peer_addr(NodeId(3), bh_addr).unwrap();
  n2.try_set_peer_addr(NodeId(1), n1.local_addr()).unwrap();
  n2.try_set_peer_addr(NodeId(3), n3.local_addr()).unwrap();
  n3.try_set_peer_addr(NodeId(1), n1.local_addr()).unwrap();
  n3.try_set_peer_addr(NodeId(2), n2.local_addr()).unwrap();

  n1.add_candidate(NodeId(10), bh_addr).unwrap();
  n1.tick_once().unwrap();
  sleep(Duration::from_millis(30)).await;
  n1.remove_candidate(NodeId(10)).unwrap();
  wait_peer_tasks(&n1, 2, Duration::from_millis(400)).await;
  sleep(Duration::from_millis(1300)).await;
  assert!(!n1.comm_peer_li().contains(&NodeId(10)));
  assert!(matches!(
    n1.try_set_peer_addr(NodeId(10), bh_addr),
    Err(DriverErr::Consensus(ConsensusErr::NotMember(id))) if id == NodeId(10)
  ));

  // 2) Mid-snap-pull & mid-backlog cancellation of committed peer 3 via live reconfig:
  //    redirect peer 3 to stalling snapshot server, verify snap_pull becomes active, then
  //    point peer 3 back at blackhole while backlog accumulates and evict peer 3 -> [1, 2, 4].
  let snap_started = Rc::new(Cell::new(false));
  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 88)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let srv_addr = srv_ep.local_addr().unwrap();
  let srv = RpcServer::new(srv_ep);
  let handler = StallSnapHandler {
    snap_started: Rc::clone(&snap_started),
  };
  let srv_task = hio::spawn_local(async move {
    let _ = srv.serve(handler).await;
  });
  n1.try_set_peer_addr(NodeId(3), srv_addr).unwrap();
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 89)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let pull_conn = cli_ep.connect(n1.local_addr()).await.unwrap();
  let pull_trigger = envelope_to_wire(&Envelope {
    from: NodeId(3),
    to: NodeId(1),
    msg: Msg::CatchUpReply {
      entry_li: Vec::new(),
      snap_slot: Some(Slot(9)),
    },
  });
  let _: EnvelopeAck = RpcClient::new(pull_conn.clone())
    .unary_with_opts(
      SVC_WITNESS,
      M_ENVELOPE,
      &pull_trigger,
      CallOpts::default().with_timeout(Duration::from_secs(2)),
    )
    .await
    .unwrap();
  let deadline = Instant::now() + Duration::from_secs(2);
  while !snap_started.get() || !n1.stats().snap_pull_active {
    assert!(
      Instant::now() < deadline,
      "snap_started={}, stats={:?}",
      snap_started.get(),
      n1.stats()
    );
    sleep(Duration::from_millis(10)).await;
  }

  // Redirect peer 3 back to blackhole to build outbound backlog while snap_pull remains stalled.
  n1.try_set_peer_addr(NodeId(3), bh_addr).unwrap();
  for i in 0..4_u64 {
    n1.propose(vec![(i + 1) as u8; 4096]).await.unwrap();
  }
  sleep(Duration::from_millis(40)).await;
  assert!(n1.stats().cur_outbox_bytes > 0);
  assert!(n1.stats().snap_pull_active);

  let n4 = start_learner_node(NodeId(4), &members, dirs[3].clone(), cfg).await;
  n4.try_set_peer_addr(NodeId(1), n1.local_addr()).unwrap();
  n4.try_set_peer_addr(NodeId(2), n2.local_addr()).unwrap();
  n1.add_candidate(NodeId(4), n4.local_addr()).unwrap();
  n2.add_candidate(NodeId(4), n4.local_addr()).unwrap();
  let deadline = Instant::now() + Duration::from_secs(5);
  while n4.committed_slot() < Some(Slot(3)) {
    assert!(Instant::now() < deadline);
    sleep(Duration::from_millis(20)).await;
  }
  n1.begin_reconfig(
    vec![NodeId(1), NodeId(2), NodeId(4)],
    vec![(NodeId(4), n4.local_addr())],
  )
  .await
  .unwrap();
  wait_single_cfg(
    &n1,
    &[NodeId(1), NodeId(2), NodeId(4)],
    Duration::from_secs(15),
  )
  .await;
  wait_single_cfg(
    &n4,
    &[NodeId(1), NodeId(2), NodeId(4)],
    Duration::from_secs(15),
  )
  .await;
  assert!(!n1.stats().snap_pull_active);
  assert_eq!(n1.stats().cur_snap_queue_bytes, 0);
  assert!(matches!(
    n1.try_set_peer_addr(NodeId(3), bh_addr),
    Err(DriverErr::Consensus(ConsensusErr::NotMember(id))) if id == NodeId(3)
  ));
  wait_peer_tasks(&n1, 2, Duration::from_secs(2)).await;
  wait_outbox_zero(&n1, Duration::from_secs(5)).await;

  pull_conn.close().await;
  srv_task.cancel();
  let _ = srv_task.await;

  drop(blackhole);
  n1.shutdown().await;
  n2.shutdown().await;
  n3.shutdown().await;
  n4.shutdown().await;
}

#[hio::test]
async fn la5_26_stale_snap_pull_guard_keeps_newer_registration() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let dir = make_temp_dir("la5_26", 1);
  let _guard = TempDirGuard(vec![dir.clone()]);
  let n1 = start_node(NodeId(1), &members, dir, test_net_cfg()).await;
  let snap_started = Rc::new(Cell::new(0_usize));
  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 126)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let srv_addr = srv_ep.local_addr().unwrap();
  let srv = RpcServer::new(srv_ep);
  let handler = CountingStallHandler {
    snap_started: Rc::clone(&snap_started),
  };
  let srv_task = spawn_local(async move {
    let _ = srv.serve(handler).await;
  });

  // Pull A (peer 50) stalls in the snapshot stream.
  let peer = NodeId(50);
  n1.add_candidate(peer, srv_addr).unwrap();
  n1.trigger_snap_need(peer, Slot(9));
  let deadline = Instant::now() + Duration::from_secs(2);
  while snap_started.get() < 1 || !n1.stats().snap_pull_active {
    assert!(
      Instant::now() < deadline,
      "snap_started={}, stats={:?}",
      snap_started.get(),
      n1.stats()
    );
    sleep(Duration::from_millis(10)).await;
  }

  // Remove A, then re-enter the same peer number and register pull B before the
  // retired A task gets polled to completion.
  n1.remove_candidate(peer).unwrap();
  n1.add_candidate(peer, srv_addr).unwrap();
  n1.trigger_snap_need(peer, Slot(9));
  let deadline = Instant::now() + Duration::from_secs(2);
  while snap_started.get() < 2 {
    assert!(Instant::now() < deadline);
    sleep(Duration::from_millis(10)).await;
  }
  assert!(n1.stats().snap_pull_active);
  assert_eq!(snap_started.get(), 2);

  // A third snapshot need arriving while B is active must not start another pull.
  n1.trigger_snap_need(peer, Slot(10));
  sleep(Duration::from_millis(40)).await;
  assert!(n1.stats().snap_pull_active);
  assert_eq!(snap_started.get(), 2);

  n1.shutdown().await;
  assert!(!n1.stats().snap_pull_active);
  assert_eq!(n1.stats().cur_snap_queue_bytes, 0);
  assert_eq!(snap_started.get(), 2);

  srv_task.cancel();
  let _ = srv_task.await;
}

#[hio::test]
async fn if51_ten_repeated_handoffs_zero_leaks() {
  let genesis = [NodeId(1), NodeId(2), NodeId(3)];
  let cfg = test_net_cfg();
  let mut dirs = Vec::new();
  for id in 1..=13_u64 {
    dirs.push(make_temp_dir("if51_loop", id));
  }
  let _guard = TempDirGuard(dirs.clone());

  let n1 = start_node(NodeId(1), &genesis, dirs[0].clone(), cfg.clone()).await;
  let n2 = start_node(NodeId(2), &genesis, dirs[1].clone(), cfg.clone()).await;
  let mut cur_third = start_node(NodeId(3), &genesis, dirs[2].clone(), cfg.clone()).await;
  let n1_addr = n1.local_addr();
  let n2_addr = n2.local_addr();
  n1.try_set_peer_addr(NodeId(2), n2_addr).unwrap();
  n1.try_set_peer_addr(NodeId(3), cur_third.local_addr())
    .unwrap();
  n2.try_set_peer_addr(NodeId(1), n1_addr).unwrap();
  n2.try_set_peer_addr(NodeId(3), cur_third.local_addr())
    .unwrap();
  cur_third.try_set_peer_addr(NodeId(1), n1_addr).unwrap();
  cur_third.try_set_peer_addr(NodeId(2), n2_addr).unwrap();

  n1.propose(b"seed-0".to_vec()).await.unwrap();
  let deadline = Instant::now() + Duration::from_secs(5);
  while n2.committed_slot() < Some(Slot(0)) || cur_third.committed_slot() < Some(Slot(0)) {
    assert!(Instant::now() < deadline);
    sleep(Duration::from_millis(20)).await;
  }

  for step in 0..10_u64 {
    let next_id = NodeId(4 + step);
    let next_node = start_learner_node(
      next_id,
      &genesis,
      dirs[(3 + step) as usize].clone(),
      cfg.clone(),
    )
    .await;
    next_node.try_set_peer_addr(NodeId(1), n1_addr).unwrap();
    next_node.try_set_peer_addr(NodeId(2), n2_addr).unwrap();
    n1.add_candidate(next_id, next_node.local_addr()).unwrap();
    n2.add_candidate(next_id, next_node.local_addr()).unwrap();
    let target_slot = n1.committed_slot().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while next_node.committed_slot() < Some(target_slot) {
      assert!(Instant::now() < deadline);
      sleep(Duration::from_millis(15)).await;
    }
    n1.begin_reconfig(
      vec![NodeId(1), NodeId(2), next_id],
      vec![(next_id, next_node.local_addr())],
    )
    .await
    .unwrap();
    wait_single_cfg(
      &n1,
      &[NodeId(1), NodeId(2), next_id],
      Duration::from_secs(20),
    )
    .await;
    wait_single_cfg(
      &n2,
      &[NodeId(1), NodeId(2), next_id],
      Duration::from_secs(20),
    )
    .await;
    wait_single_cfg(
      &next_node,
      &[NodeId(1), NodeId(2), next_id],
      Duration::from_secs(20),
    )
    .await;
    wait_peer_tasks(&n1, 2, Duration::from_secs(2)).await;
    wait_peer_tasks(&n2, 2, Duration::from_secs(2)).await;
    wait_outbox_zero(&n1, Duration::from_secs(5)).await;
    assert_eq!(n1.stats().cur_snap_queue_bytes, 0);
    cur_third.shutdown().await;
    cur_third = next_node;
  }

  assert_eq!(n1.local_addr(), n1_addr);
  assert_eq!(n2.local_addr(), n2_addr);
  let (_, end_slot) = n1.propose(b"after-10-handoffs".to_vec()).await.unwrap();
  let deadline = Instant::now() + Duration::from_secs(5);
  while cur_third.committed_slot() < Some(end_slot) {
    assert!(Instant::now() < deadline);
    sleep(Duration::from_millis(15)).await;
  }
  cur_third.shutdown().await;
  n1.shutdown().await;
  n2.shutdown().await;
}

#[hio::test]
async fn rl4_06_add_then_remove_candidate_preserves_heartbeat_and_catchup_fast_path() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let log = CrashableMemLog::new();
  let mut cfg = test_net_cfg();
  cfg.max_pending_persist_batches = 1;
  cfg.rpc_timeout = Duration::from_millis(150);
  let c_cfg = ConsensusCfg {
    self_id: NodeId(1),
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  };
  let driver = WitnessDriver::open(c_cfg, log.clone(), 0).await.unwrap();
  let route = DcidRoute::new(0, 51);
  let n1 = WitnessNode::<PlatDriver, CrashableMemLog>::start(
    driver,
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(route).with_mode(PlainMode::Crc32c),
    )
    .unwrap(),
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(route).with_mode(PlainMode::Crc32c),
    )
    .unwrap(),
    cfg,
  )
  .unwrap();
  n1.set_peer_blocked(NodeId(3), true);

  // Add then remove candidate 9 returning to steady single-voter membership.
  n1.add_candidate(NodeId(9), loopback()).unwrap();
  n1.remove_candidate(NodeId(9)).unwrap();

  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 52)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = ep.connect(n1.local_addr()).await.unwrap();
  let cli = RpcClient::new(conn.clone());

  // Occupy the single persist_sem permit via a paused Decided message.
  log.pause_persist();
  let decided = envelope_to_wire(&Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: Proposal {
        priority: 1,
        key: ValueKey {
          origin: NodeId(2),
          incarnation: 0,
          seq: 1,
        },
        payload: b"rl4-06-hold".to_vec(),
      },
    },
  });
  let cli_hold = cli.clone();
  let hold_task = spawn_local(async move {
    cli_hold
      .unary_with_opts::<_, EnvelopeAck>(
        SVC_WITNESS,
        M_ENVELOPE,
        &decided,
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await
  });
  log.wait_persist_paused().await;
  assert_eq!(n1.stats().leased_persist_permits, 1);

  let hb = envelope_to_wire(&Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::Heartbeat {
      sender: NodeId(2),
      committed_slot: None,
    },
  });
  let cu = envelope_to_wire(&Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::CatchUpReq { from_slot: Slot(0) },
  });
  let started = Instant::now();
  let ack_hb: EnvelopeAck = cli
    .unary_with_opts(
      SVC_WITNESS,
      M_ENVELOPE,
      &hb,
      CallOpts::default().with_timeout(Duration::from_millis(80)),
    )
    .await
    .unwrap();
  let ack_cu: EnvelopeAck = cli
    .unary_with_opts(
      SVC_WITNESS,
      M_ENVELOPE,
      &cu,
      CallOpts::default().with_timeout(Duration::from_millis(80)),
    )
    .await
    .unwrap();
  assert!(ack_hb.ok && ack_cu.ok);
  assert!(started.elapsed() < Duration::from_millis(200));
  assert_eq!(n1.stats().leased_persist_permits, 1);

  log.resume_persist();
  assert!(hold_task.await.unwrap().unwrap().ok);
  conn.close().await;
  n1.shutdown().await;
}
