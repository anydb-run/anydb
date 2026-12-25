//! Real loopback `hio_rpc` integration tests for `C02` witness networking, catch-up, and pruning.

mod c02_helpers;

use std::{
  cell::{Cell, RefCell},
  net::UdpSocket,
  path::PathBuf,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverErr, ERR_BAD_REQUEST, EnvelopeAck, M_ENVELOPE, SVC_WITNESS, decode_checkpoint,
  encode_frame, envelope_from_wire, envelope_to_wire, slice_catchup_envelope,
};
use c02_helpers::{
  StallSnapHandler, TempDirGuard, loopback, make_temp_dir, run_cluster_partition_restart_scenario,
  start_learner_node, start_node, test_net_cfg, wait_outbox_zero, wait_peer_tasks, wait_single_cfg,
  wait_until_committed, wire_all_addrs,
};
use hio::{PlatDriver, current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, CallOpts, MsgKind, RpcClient, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcServer,
  decode_msg, encode_msg, write_frame,
};
use hio_sync::Notify;
use memento_hash::NodeId;
use quepaxa_io::{ConsensusErr, Envelope, Msg, PersistRecord, Proposal, Slot, Snapshot, ValueKey};

#[hio::test]
async fn five_node_partition_minority_zero_commit_and_snapshot_budget_catchup() {
  run_cluster_partition_restart_scenario("n5", 5, 3, 160 * 1024).await;
}

#[hio::test]
async fn seven_node_disconnect_restart_and_minority_zero_commit() {
  run_cluster_partition_restart_scenario("n7", 7, 4, 128 * 1024).await;
}

#[hio::test]
async fn nine_node_disconnect_restart_and_minority_zero_commit() {
  run_cluster_partition_restart_scenario("n9", 9, 5, 128 * 1024).await;
}

#[hio::test]
async fn rpc_idempotency_validation_slicing_and_non_blocking_propose() {
  // 1. Verify CatchUpReply slicing preserves order and bounds batch byte sizes.
  let entry_li: Vec<(Slot, Proposal)> = (0..20_u64)
    .map(|i| {
      (
        Slot(i),
        Proposal {
          priority: 1,
          key: ValueKey {
            origin: NodeId(1),
            seq: i,
          },
          payload: vec![(i & 0xFF) as u8; 1024],
        },
      )
    })
    .collect();
  let big_env = Envelope {
    from: NodeId(1),
    to: NodeId(2),
    msg: Msg::CatchUpReply {
      entry_li: entry_li.clone(),
      snap_slot: None,
    },
  };
  let batches = slice_catchup_envelope(big_env, 4 * 1024);
  assert!(
    batches.len() > 1,
    "expected large catch-up reply to be split"
  );
  let mut flattened = Vec::new();
  for batch in batches {
    if let Msg::CatchUpReply { entry_li: part, .. } = batch.msg {
      flattened.extend(part);
    } else {
      panic!("unexpected msg variant after slice");
    }
  }
  assert_eq!(flattened.len(), entry_li.len());
  for (got, want) in flattened.iter().zip(entry_li.iter()) {
    assert_eq!(got.0, want.0);
    assert_eq!(got.1.key, want.1.key);
    assert_eq!(got.1.payload, want.1.payload);
  }

  // 2. Verify RPC-level deduplication, strict validation, and non-blocking propose.
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let dir = make_temp_dir("idem", 1);
  let _guard = TempDirGuard(vec![dir.clone()]);
  let node = start_node(NodeId(1), &members, dir, test_net_cfg()).await;

  node.set_peer_blocked(NodeId(2), true);
  node.set_peer_blocked(NodeId(3), true);
  let started = Instant::now();
  let _ = node.propose(b"non-blocking".to_vec()).await.unwrap();
  assert!(
    started.elapsed() < Duration::from_millis(50),
    "propose blocked for {:?}",
    started.elapsed()
  );

  node.set_peer_blocked(NodeId(2), false);
  let raw_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 99)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = raw_ep.connect(node.local_addr()).await.unwrap();
  let client = RpcClient::new(conn.clone());

  // Malformed bytes and spoofed sender must return ERR_BAD_REQUEST with zero state change.
  let before_recv = node.stats().recv_envelopes;
  let bad_raw: Result<EnvelopeAck, RpcErr> = client
    .unary_with_opts(
      SVC_WITNESS,
      M_ENVELOPE,
      &vec![0xFF_u8; 7],
      CallOpts::default().with_timeout(Duration::from_secs(2)),
    )
    .await;
  assert!(matches!(
    bad_raw,
    Err(RpcErr::Status {
      code: ERR_BAD_REQUEST,
      ..
    })
  ));

  let unknown_sender = envelope_to_wire(&Envelope {
    from: NodeId(99),
    to: NodeId(1),
    msg: Msg::Heartbeat {
      sender: NodeId(99),
      committed_slot: None,
    },
  });
  let bad_sender: Result<EnvelopeAck, RpcErr> = client
    .unary_with_opts(
      SVC_WITNESS,
      M_ENVELOPE,
      &unknown_sender,
      CallOpts::default().with_timeout(Duration::from_secs(2)),
    )
    .await;
  assert!(matches!(
    bad_sender,
    Err(RpcErr::Status {
      code: ERR_BAD_REQUEST,
      ..
    })
  ));
  assert_eq!(node.stats().recv_envelopes, before_recv);

  let hb = envelope_to_wire(&Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::Heartbeat {
      sender: NodeId(2),
      committed_slot: None,
    },
  });
  let opts = CallOpts::default()
    .with_timeout(Duration::from_secs(2))
    .with_idem_key(0xDEAD_BEEF_1234);

  let ack1: EnvelopeAck = client
    .unary_with_opts(SVC_WITNESS, M_ENVELOPE, &hb, opts.clone())
    .await
    .unwrap();
  assert!(ack1.ok);
  assert!(!ack1.deduplicated);

  let ack2: EnvelopeAck = client
    .unary_with_opts(SVC_WITNESS, M_ENVELOPE, &hb, opts)
    .await
    .unwrap();
  assert!(ack2.ok);
  assert!(ack2.deduplicated);
  assert!(node.stats().rpc_dedup_hits >= 1);

  conn.close().await;
  node.shutdown().await;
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

  assert!(n1.try_set_peer_addr(NodeId(99), loopback()).is_err());
  assert!(matches!(
    n1.try_set_peer_addr(NodeId(99), loopback()),
    Err(DriverErr::Consensus(ConsensusErr::NotMember(NodeId(99))))
  ));
  assert!(n1.stats().rejected_addr_updates >= 2);

  for s in 0..=2_u64 {
    n1.propose(format!("init-{s}").into_bytes()).await.unwrap();
  }
  let deadline = Instant::now() + Duration::from_secs(5);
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

  let deadline = Instant::now() + Duration::from_secs(5);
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
    Duration::from_secs(5),
  )
  .await;
  wait_single_cfg(
    &n2,
    &[NodeId(1), NodeId(2), NodeId(4)],
    Duration::from_secs(5),
  )
  .await;
  wait_single_cfg(
    &n4,
    &[NodeId(1), NodeId(2), NodeId(4)],
    Duration::from_secs(5),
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

  // 1) Mid-dial cancellation of candidate 10 dialing blackhole UDP port.
  n1.add_candidate(NodeId(10), bh_addr).unwrap();
  n1.tick_once().unwrap();
  sleep(Duration::from_millis(30)).await;
  n1.remove_candidate(NodeId(10)).unwrap();
  wait_peer_tasks(&n1, 2, Duration::from_millis(400)).await;
  sleep(Duration::from_millis(1300)).await;
  assert!(!n1.comm_peer_li().contains(&NodeId(10)));
  assert!(n1.try_set_peer_addr(NodeId(10), bh_addr).is_err());

  // 2) Mid-snap-pull cancellation when candidate 11 stalls `M_SNAP_STREAM`.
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
  n1.add_candidate(NodeId(11), srv_addr).unwrap();
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 89)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let pull_conn = cli_ep.connect(n1.local_addr()).await.unwrap();
  let pull_trigger = envelope_to_wire(&Envelope {
    from: NodeId(11),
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
    assert!(Instant::now() < deadline);
    sleep(Duration::from_millis(10)).await;
  }
  n1.remove_candidate(NodeId(11)).unwrap();
  assert!(!n1.stats().snap_pull_active);
  assert_eq!(n1.stats().cur_snap_queue_bytes, 0);
  pull_conn.close().await;
  srv_task.cancel();
  let _ = srv_task.await;

  // 3) Mid-backlog removal of peer 3 during live [1,2,3] -> [1,2,4] handoff.
  for i in 0..4_u64 {
    n1.propose(vec![(i + 1) as u8; 4096]).await.unwrap();
  }
  sleep(Duration::from_millis(40)).await;
  assert!(n1.stats().cur_outbox_bytes > 0);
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
    Duration::from_secs(5),
  )
  .await;
  wait_peer_tasks(&n1, 2, Duration::from_secs(2)).await;
  wait_outbox_zero(&n1, Duration::from_millis(500)).await;

  drop(blackhole);
  n1.shutdown().await;
  n2.shutdown().await;
  n3.shutdown().await;
  n4.shutdown().await;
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
      Duration::from_secs(5),
    )
    .await;
    wait_single_cfg(
      &n2,
      &[NodeId(1), NodeId(2), next_id],
      Duration::from_secs(5),
    )
    .await;
    wait_single_cfg(
      &next_node,
      &[NodeId(1), NodeId(2), next_id],
      Duration::from_secs(5),
    )
    .await;
    wait_peer_tasks(&n1, 2, Duration::from_secs(2)).await;
    wait_peer_tasks(&n2, 2, Duration::from_secs(2)).await;
    wait_outbox_zero(&n1, Duration::from_millis(500)).await;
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
async fn rv25_03_large_uncompacted_catchup_exceeding_peer_queue_and_16mib_crc() {
  // 1. Verify zero-copy frame CRC roundtrip on a 16 MiB snapshot record.
  let payload_16mib: Vec<u8> = (0..(16 * 1024 * 1024))
    .map(|i| ((i * 29 + (i >> 11)) & 0xFF) as u8)
    .collect();
  let snap = Snapshot::new(Slot(42), payload_16mib);
  let frame = encode_frame(7, &[PersistRecord::Snapshot(snap.clone())]).unwrap();
  let (ep, recs) = decode_checkpoint(&frame).unwrap();
  assert_eq!(ep, 7);
  assert_eq!(recs, vec![PersistRecord::Snapshot(snap)]);

  // 2. Lagging node catching up > 2 * max_peer_queue_bytes of uncompacted decided log
  //    must never livelock on head-drop eviction.
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let dirs: Vec<PathBuf> = (1..=3).map(|i| make_temp_dir("rv25_03", i)).collect();
  let _guard = TempDirGuard(dirs.clone());
  let mut cfg = test_net_cfg();
  cfg.max_peer_queue_bytes = 256 * 1024;
  cfg.max_catchup_batch_bytes = 32 * 1024;

  let mut nodes = Vec::with_capacity(3);
  for (&id, dir) in members.iter().zip(dirs.iter()) {
    nodes.push(start_node(id, &members, dir.clone(), cfg.clone()).await);
  }
  wire_all_addrs(&nodes);

  // Isolate node 3 before proposing 24 * 28 KiB = 672 KiB (> 2 * 256 KiB peer queue cap).
  nodes[0].set_peer_blocked(NodeId(3), true);
  nodes[1].set_peer_blocked(NodeId(3), true);
  nodes[2].set_peer_blocked(NodeId(1), true);
  nodes[2].set_peer_blocked(NodeId(2), true);

  let total_slots = 24_u64;
  for s in 0..total_slots {
    let entry_payload = vec![((s * 13 + 7) & 0xFF) as u8; 28 * 1024];
    nodes[0].propose(entry_payload).await.unwrap();
  }
  wait_until_committed(
    &nodes,
    &[0, 1],
    Slot(total_slots - 1),
    Duration::from_secs(10),
  )
  .await;
  assert_eq!(nodes[2].committed_slot(), None);

  // Heal node 3: it must catch up all 24 slots from Slot(0) cleanly.
  nodes[0].set_peer_blocked(NodeId(3), false);
  nodes[1].set_peer_blocked(NodeId(3), false);
  nodes[2].set_peer_blocked(NodeId(1), false);
  nodes[2].set_peer_blocked(NodeId(2), false);

  wait_until_committed(
    &nodes,
    &[0, 1, 2],
    Slot(total_slots - 1),
    Duration::from_secs(12),
  )
  .await;
  for s in 0..total_slots {
    assert_eq!(
      nodes[2].committed_entry(Slot(s)),
      nodes[0].committed_entry(Slot(s)),
      "slot {s} diverged on caught-up node 3"
    );
  }

  for n in nodes {
    n.shutdown().await;
  }
}

#[derive(Clone)]
struct CatchUpMockPeer {
  pause_armed: Rc<Cell<bool>>,
  entered_pause: Rc<Notify>,
  release_pause: Rc<Notify>,
  received: Rc<RefCell<Vec<Msg>>>,
}

impl RpcHandler<PlatDriver> for CatchUpMockPeer {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    if first.method_id != M_ENVELOPE {
      return Ok(());
    }
    let wire: anydb_cluster_consensus::EnvelopeMsg = decode_msg(&first.payload)?;
    let env = envelope_from_wire(wire);
    self.received.borrow_mut().push(env.msg);
    if self.pause_armed.replace(false) {
      self.entered_pause.notify_one();
      self.release_pause.notified().await;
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

#[hio::test]
async fn rv35_02_catchup_saturation_preserves_ctrl_plane_and_oversized_single_catchup() {
  let d1 = make_temp_dir("rv35_02", 1);
  let d3 = make_temp_dir("rv35_02", 3);
  let _guard = TempDirGuard(vec![d1.clone(), d3.clone()]);
  let members = [NodeId(1), NodeId(2), NodeId(3)];

  let mut cfg = test_net_cfg();
  cfg.tick_interval = Duration::from_millis(200);
  cfg.rpc_timeout = Duration::from_secs(2);
  cfg.max_peer_queue_bytes = 6 * 1024;
  cfg.max_catchup_batch_bytes = 4 * 1024;

  let n1 = start_node(NodeId(1), &members, d1, cfg.clone()).await;
  let n3 = start_node(NodeId(3), &members, d3, cfg.clone()).await;
  n1.try_set_peer_addr(NodeId(3), n3.local_addr()).unwrap();
  n3.try_set_peer_addr(NodeId(1), n1.local_addr()).unwrap();

  let mock_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 22))
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(cfg.connect_timeout),
  )
  .unwrap();
  let mock_addr = mock_ep.local_addr().unwrap();
  let pause_armed = Rc::new(Cell::new(false));
  let entered_pause = Rc::new(Notify::new());
  let release_pause = Rc::new(Notify::new());
  let received = Rc::new(RefCell::new(Vec::new()));
  let mock_handler = CatchUpMockPeer {
    pause_armed: Rc::clone(&pause_armed),
    entered_pause: Rc::clone(&entered_pause),
    release_pause: Rc::clone(&release_pause),
    received: Rc::clone(&received),
  };
  let mock_srv = spawn_local(async move {
    let _ = RpcServer::new(mock_ep).serve(mock_handler).await;
  });

  n1.set_peer_blocked(NodeId(2), true);
  n3.set_peer_blocked(NodeId(2), true);
  n1.try_set_peer_addr(NodeId(2), mock_addr).unwrap();

  // Commit 8 entries of 4 KiB each (slots 0..=7) on quorum [1, 3].
  for s in 0..8_u64 {
    n1.propose(vec![(s as u8).wrapping_add(1); 4 * 1024])
      .await
      .unwrap();
  }
  let dl = Instant::now() + Duration::from_secs(5);
  while n1.committed_slot() < Some(Slot(7)) || n3.committed_slot() < Some(Slot(7)) {
    assert!(Instant::now() < dl, "timed out waiting for initial commits");
    sleep(Duration::from_millis(10)).await;
  }

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 44)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let cli_conn = cli_ep.connect(n1.local_addr()).await.unwrap();
  let client = RpcClient::new(cli_conn.clone());

  // 1. Stall peer 2 sender loop, saturate catchup_queue, then push control RecordReq.
  n1.set_peer_blocked(NodeId(2), false);
  pause_armed.set(true);
  n1.propose(b"rv35-02-pause-gate".to_vec()).await.unwrap();
  entered_pause.notified().await;

  for start_slot in [0_u64, 2, 4, 6] {
    let req = envelope_to_wire(&Envelope {
      from: NodeId(2),
      to: NodeId(1),
      msg: Msg::CatchUpReq {
        from_slot: Slot(start_slot),
      },
    });
    let ack: EnvelopeAck = client
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &req,
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await
      .unwrap();
    assert!(ack.ok);
  }
  n1.propose(b"rv35-02-ctrl-survival".to_vec()).await.unwrap();
  let dropped_before_release = n1.stats().dropped_envelopes;
  release_pause.notify_one();

  let dl_recv = Instant::now() + Duration::from_secs(5);
  loop {
    let has_ctrl_and_head = {
      let msgs = received.borrow();
      let has_ctrl = msgs.iter().any(|m| {
        matches!(
          m,
          Msg::RecordReq { proposal, .. } if proposal.payload == b"rv35-02-ctrl-survival"
        )
      });
      let has_head_catchup = msgs.iter().any(|m| {
        matches!(
          m,
          Msg::CatchUpReply { entry_li, .. }
            if entry_li.first().is_some_and(|(s, _)| *s == Slot(0))
        )
      });
      has_ctrl && has_head_catchup
    };
    if has_ctrl_and_head {
      break;
    }
    assert!(
      Instant::now() < dl_recv,
      "missing ctrl RecordReq or head CatchUpReply under saturation (dropped={dropped_before_release})"
    );
    sleep(Duration::from_millis(10)).await;
  }

  // 2. Oversized single CatchUpReply (> max_peer_queue_bytes) delivers even when ctrl_queue is non-empty.
  while n1.committed_slot() < Some(Slot(9)) || n3.committed_slot() < Some(Slot(9)) {
    assert!(Instant::now() < dl_recv);
    sleep(Duration::from_millis(10)).await;
  }
  let big_payload = vec![0xAB_u8; 16 * 1024];
  n1.propose(big_payload.clone()).await.unwrap();
  while n1.committed_slot() < Some(Slot(10)) || n3.committed_slot() < Some(Slot(10)) {
    assert!(Instant::now() < dl_recv);
    sleep(Duration::from_millis(10)).await;
  }

  received.borrow_mut().clear();
  pause_armed.set(true);
  n1.propose(b"rv35-02-pause-gate-2".to_vec()).await.unwrap();
  entered_pause.notified().await;

  n1.propose(b"rv35-02-ctrl-coexist".to_vec()).await.unwrap();
  let req_big = envelope_to_wire(&Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::CatchUpReq {
      from_slot: Slot(10),
    },
  });
  let ack_big: EnvelopeAck = client
    .unary_with_opts(
      SVC_WITNESS,
      M_ENVELOPE,
      &req_big,
      CallOpts::default().with_timeout(Duration::from_secs(2)),
    )
    .await
    .unwrap();
  assert!(ack_big.ok);
  release_pause.notify_one();

  let dl_big = Instant::now() + Duration::from_secs(5);
  loop {
    let ok = {
      let msgs = received.borrow();
      let has_ctrl = msgs.iter().any(|m| {
        matches!(
          m,
          Msg::RecordReq { proposal, .. } if proposal.payload == b"rv35-02-ctrl-coexist"
        )
      });
      let has_big = msgs.iter().any(|m| {
        matches!(
          m,
          Msg::CatchUpReply { entry_li, .. }
            if entry_li.iter().any(|(s, p)| *s == Slot(10) && p.payload == big_payload)
        )
      });
      has_ctrl && has_big
    };
    if ok {
      break;
    }
    assert!(
      Instant::now() < dl_big,
      "oversized single CatchUpReply or coexisting ctrl message lost"
    );
    sleep(Duration::from_millis(10)).await;
  }

  cli_conn.close().await;
  mock_srv.cancel();
  let _ = mock_srv.await;
  n1.shutdown().await;
  n3.shutdown().await;
}
