//! C02 RPC catch-up batching, dedup persistence ordering, peer backpressure, and timeout tests.

#[path = "c02_helpers/common.rs"]
mod c02_helpers;
#[path = "c02_catchup_backpressure/cs2_02.rs"]
mod cs2_02;
#[path = "c02_catchup_backpressure/peer.rs"]
mod peer;

use std::{
  cell::{Cell, RefCell},
  path::PathBuf,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverErr, DurableLog, ERR_BAD_REQUEST, ERR_WITNESS_INTERNAL, EnvelopeAck, EnvelopeMsg,
  FrameSpec, M_ENVELOPE, SVC_WITNESS, WalIdentity, WitnessDriver, WitnessNetCfg, WitnessNode,
  decode_checkpoint_with, encode_wal_frame,
};
use anydb_mock_cluster::{CrashPoint, CrashableMemLog, envelope_to_wire};
use anydb_spi_cluster::{ConsensusEvent, ValueKey as SpiValueKey};
use c02_helpers::{
  TempDirGuard, loopback, make_temp_dir, start_node, test_net_cfg, wait_until_committed,
  wire_all_addrs,
};
use hio::{PlatDriver, current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{CallOpts, ERR_DEADLINE_EXCEEDED, RpcClient, RpcErr, RpcServer};
use hio_sync::Notify;
use ihash::{HashMap, HashMapExt};
use memento_hash::NodeId;
use peer::{CatchUpMockPeer, ModePeerHandler};
use quepaxa_io::{ConsensusCfg, Envelope, Msg, PersistRecord, Proposal, Slot, Snapshot, ValueKey};

async fn start_mem_witness(
  id: NodeId,
  members: &[NodeId],
  log: CrashableMemLog,
  mut cfg: WitnessNetCfg,
) -> WitnessNode<PlatDriver, CrashableMemLog> {
  cfg.connect_timeout = Duration::from_millis(300);
  let c_cfg = ConsensusCfg {
    self_id: id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  };
  let driver = WitnessDriver::open(c_cfg, log, 0).await.unwrap();
  let bind_ep = || bind_loopback_ep((id.0 & 0xFF) as u8);
  WitnessNode::start(driver, bind_ep(), bind_ep(), cfg).unwrap()
}

/// Builds a `Msg::Decided` wire frame sent by voter 2 to witness 1.
fn decided_env_wire(slot: u64, seq: u64, payload: &[u8]) -> EnvelopeMsg {
  voter2_wire(Msg::Decided {
    slot: Slot(slot),
    proposal: Proposal {
      priority: 1,
      key: ValueKey {
        origin: NodeId(2),
        incarnation: 0,
        seq,
      },
      payload: payload.to_vec(),
    },
  })
}

/// Encodes a checkpoint frame carrying the default unbound zero identity.
fn encode_frame(epoch: u64, records: &[PersistRecord]) -> Result<Vec<u8>, DriverErr> {
  encode_wal_frame(
    FrameSpec {
      epoch,
      is_checkpoint: true,
      ..FrameSpec::default()
    },
    records,
  )
  .map(|(bytes, _)| bytes)
}

/// Decodes a checkpoint frame carrying the default unbound zero identity.
fn decode_checkpoint(bytes: &[u8]) -> Result<(u64, Vec<PersistRecord>), DriverErr> {
  decode_checkpoint_with(bytes, WalIdentity::default())
}

const ENV_RPC_TIMEOUT: Duration = Duration::from_secs(2);

/// Wraps a message from voter 2 to witness 1 in a wire envelope.
fn voter2_wire(msg: Msg) -> EnvelopeMsg {
  envelope_to_wire(&Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg,
  })
}

/// Binds a loopback endpoint with CRC32C framing.
fn bind_loopback_ep(dcid: u8) -> PlainEndpoint<PlatDriver> {
  PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, dcid)).with_mode(PlainMode::Crc32c),
  )
  .unwrap()
}

/// Sends one witness envelope and unwraps the acknowledgement.
async fn send_env_wire(client: &RpcClient<PlatDriver>, wire: &EnvelopeMsg) -> EnvelopeAck {
  let opts = CallOpts::default().with_timeout(ENV_RPC_TIMEOUT);
  client
    .unary_with_opts(SVC_WITNESS, M_ENVELOPE, wire, opts)
    .await
    .unwrap()
}

/// Returns true when the witness rejected the request as malformed.
fn is_bad_request<T>(result: &Result<T, RpcErr>) -> bool {
  matches!(
    result,
    Err(RpcErr::Status { code, .. }) if *code == ERR_BAD_REQUEST
  )
}

#[hio::test]
async fn rpc_idempotency_validation_slicing_and_non_blocking_propose() {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let dir = make_temp_dir("idem", 1);
  let _guard = TempDirGuard(vec![dir.clone()]);
  let mut cfg = test_net_cfg();
  cfg.max_catchup_batch_bytes = 4 * 1024;
  let node = start_node(NodeId(1), &members, dir, cfg.clone()).await;

  let mock_ep = bind_loopback_ep(55);
  let mock_addr = mock_ep.local_addr().unwrap();
  let received = Rc::new(RefCell::new(Vec::new()));
  let mock_handler = CatchUpMockPeer {
    pause_armed: Rc::new(Cell::new(false)),
    entered_pause: Rc::new(Notify::new()),
    release_pause: Rc::new(Notify::new()),
    received: Rc::clone(&received),
  };
  let mock_srv = spawn_local(async move {
    let _ = RpcServer::new(mock_ep).serve(mock_handler).await;
  });
  node.try_set_peer_addr(NodeId(2), mock_addr).unwrap();

  let raw_ep = bind_loopback_ep(99);
  let conn = raw_ep.connect(node.local_addr()).await.unwrap();
  let client = RpcClient::new(conn.clone());
  for s in 0..10_u64 {
    let payload = vec![(s & 0xFF) as u8; 1024];
    let wire = decided_env_wire(s, s + 1, &payload);
    assert!(send_env_wire(&client, &wire).await.ok);
  }
  let dl = Instant::now() + Duration::from_secs(5);
  while node.committed_slot() < Some(Slot(9)) {
    assert!(Instant::now() < dl, "timed out waiting for decided commits");
    sleep(Duration::from_millis(10)).await;
  }
  let req = voter2_wire(Msg::CatchUpReq { from_slot: Slot(0) });
  assert!(send_env_wire(&client, &req).await.ok);
  let batch_li = loop {
    let batch_li: Vec<Vec<(Slot, Vec<u8>)>> = received
      .borrow()
      .iter()
      .filter_map(|m| match m {
        Msg::CatchUpReply {
          entry_li,
          snap_slot: None,
        } => Some(
          entry_li
            .iter()
            .map(|(s, p)| (*s, p.payload.clone()))
            .collect(),
        ),
        _ => None,
      })
      .collect();
    let mut covered = [false; 10];
    for (slot, _) in batch_li.iter().flatten() {
      if let Some(seen) = covered.get_mut(slot.0 as usize) {
        *seen = true;
      }
    }
    if covered.iter().all(|&seen| seen) {
      break batch_li;
    }
    assert!(
      Instant::now() < dl,
      "timed out waiting for catch-up replies"
    );
    sleep(Duration::from_millis(10)).await;
  };
  assert!(batch_li.len() > 1, "expected sliced catch-up replies");
  let slices = node.stats().catchup_slices;
  assert!(slices >= 4, "expected >= 4 catch-up slices, got {slices}");
  for batch in &batch_li {
    assert!(!batch.is_empty(), "empty catch-up batch");
    let est: usize = batch.iter().map(|(_, p)| 32 + p.len()).sum();
    assert!(est <= cfg.max_catchup_batch_bytes, "batch estimate {est}");
  }
  let mut flat: Vec<(Slot, Vec<u8>)> = batch_li.into_iter().flatten().collect();
  flat.sort_by_key(|(slot, _)| slot.0);
  assert_eq!(flat.len(), 10);
  for (idx, (slot, payload)) in flat.iter().enumerate() {
    assert_eq!(slot.0, idx as u64);
    assert_eq!(*payload, vec![(slot.0 & 0xFF) as u8; 1024]);
  }
  mock_srv.cancel();
  let _ = mock_srv.await;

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
  let before_recv = node.stats().recv_envelopes;
  let rpc_opts = CallOpts::default().with_timeout(ENV_RPC_TIMEOUT);
  let bad_raw: Result<EnvelopeAck, RpcErr> = client
    .unary_with_opts(SVC_WITNESS, M_ENVELOPE, &vec![0xFF_u8; 7], rpc_opts.clone())
    .await;
  assert!(is_bad_request(&bad_raw));

  let unknown_sender = envelope_to_wire(&Envelope {
    from: NodeId(99),
    to: NodeId(1),
    msg: Msg::Heartbeat {
      sender: NodeId(99),
      committed_slot: None,
    },
  });
  let bad_sender: Result<EnvelopeAck, RpcErr> = client
    .unary_with_opts(SVC_WITNESS, M_ENVELOPE, &unknown_sender, rpc_opts)
    .await;
  assert!(is_bad_request(&bad_sender));
  assert_eq!(node.stats().recv_envelopes, before_recv);

  let hb = voter2_wire(Msg::Heartbeat {
    sender: NodeId(2),
    committed_slot: None,
  });
  let opts = CallOpts::default()
    .with_timeout(ENV_RPC_TIMEOUT)
    .with_idem_key(0xDEAD_BEEF_1234);

  let ack1: EnvelopeAck = client
    .unary_with_opts(SVC_WITNESS, M_ENVELOPE, &hb, opts.clone())
    .await
    .unwrap();
  assert!(ack1.ok && !ack1.deduplicated);

  let ack2: EnvelopeAck = client
    .unary_with_opts(SVC_WITNESS, M_ENVELOPE, &hb, opts.clone())
    .await
    .unwrap();
  assert!(ack2.ok && ack2.deduplicated);
  assert!(node.stats().rpc_dedup_hits >= 1);
  conn.close().await;

  // A transport reconnect retries the very same item, with its original key.
  let reconnected = raw_ep.connect(node.local_addr()).await.unwrap();
  let ack3: EnvelopeAck = RpcClient::new(reconnected.clone())
    .unary_with_opts(SVC_WITNESS, M_ENVELOPE, &hb, opts)
    .await
    .unwrap();
  assert!(ack3.ok && ack3.deduplicated);
  assert_eq!(node.stats().recv_envelopes, before_recv + 1);
  reconnected.close().await;
  node.shutdown().await;
}

#[hio::test]
async fn rv25_03_large_uncompacted_catchup_exceeding_peer_queue_and_16mib_crc() {
  let payload_16mib: Vec<u8> = (0..(16 * 1024 * 1024))
    .map(|i| ((i * 29 + (i >> 11)) & 0xFF) as u8)
    .collect();
  let snap = Snapshot::new(Slot(42), payload_16mib);
  let frame = encode_frame(7, &[PersistRecord::Snapshot(snap.clone())]).unwrap();
  let (ep, recs) = decode_checkpoint(&frame).unwrap();
  assert_eq!(ep, 7);
  assert_eq!(recs, vec![PersistRecord::Snapshot(snap)]);

  let mut corrupt_frame = frame;
  let mid = corrupt_frame.len() / 2;
  corrupt_frame[mid] ^= 0x01;
  assert!(matches!(
    decode_checkpoint(&corrupt_frame),
    Err(DriverErr::CorruptRecord(_))
  ));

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
  let collect = |ev_li: Vec<ConsensusEvent>| -> HashMap<u64, (SpiValueKey, Vec<u8>)> {
    let mut m = HashMap::new();
    for ev in ev_li {
      if let ConsensusEvent::Commit(c) = ev {
        m.insert(c.slot.0, (c.key, c.payload));
      }
    }
    m
  };
  let m0 = collect(nodes[0].drain_events());
  let m2 = collect(nodes[2].drain_events());
  for s in 0..total_slots {
    assert_eq!(
      m2.get(&s),
      m0.get(&s),
      "slot {s} diverged on caught-up node 3"
    );
  }

  for n in nodes {
    n.shutdown().await;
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

  let cli_ep = bind_loopback_ep(44);
  let cli_conn = cli_ep.connect(n1.local_addr()).await.unwrap();
  let client = RpcClient::new(cli_conn.clone());

  n1.set_peer_blocked(NodeId(2), false);
  pause_armed.set(true);
  n1.propose(b"rv35-02-pause-gate".to_vec()).await.unwrap();
  entered_pause.notified().await;

  for start_slot in [0_u64, 2, 4, 6] {
    let req = voter2_wire(Msg::CatchUpReq {
      from_slot: Slot(start_slot),
    });
    assert!(send_env_wire(&client, &req).await.ok);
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

  while n1.committed_slot() < Some(Slot(9)) || n3.committed_slot() < Some(Slot(9)) {
    assert!(Instant::now() < dl_recv);
    sleep(Duration::from_millis(10)).await;
  }
  let big_lens: Vec<usize> = received
    .borrow()
    .iter()
    .filter_map(|m| match m {
      Msg::CatchUpReply { entry_li, .. } if entry_li.iter().any(|(s, _)| s.0 <= 7) => {
        Some(entry_li.len())
      }
      _ => None,
    })
    .collect();
  assert!(!big_lens.is_empty(), "missing oversized catch-up batch");
  assert!(
    big_lens.iter().all(|&len| len == 1),
    "oversized catch-up batch must be single-entry: {big_lens:?}"
  );
  assert!(
    n1.stats().catchup_slices > 4,
    "expected > 4 catch-up slices, got {}",
    n1.stats().catchup_slices
  );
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
  let req_big = voter2_wire(Msg::CatchUpReq {
    from_slot: Slot(10),
  });
  assert!(send_env_wire(&client, &req_big).await.ok);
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

#[hio::test]
async fn cs2_02_unpersisted_msg_not_deduped_and_saturated_sem_allows_heartbeat_and_catchup() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let log = CrashableMemLog::new();
  let mut cfg = test_net_cfg();
  cfg.max_pending_persist_batches = 1;
  cfg.rpc_timeout = Duration::from_millis(150);
  let n1 = Rc::new(start_mem_witness(NodeId(1), &members, log.clone(), cfg).await);
  n1.set_peer_blocked(NodeId(3), true);

  let ep = bind_loopback_ep(61);
  let conn = ep.connect(n1.local_addr()).await.unwrap();
  let cli = RpcClient::new(conn.clone());

  // 1. Paused persistence: unpersisted Decided does not pre-record semantic dedup.
  log.pause_persist();
  let decided_wire = decided_env_wire(0, 1, b"paused-decided");
  let cli1 = cli.clone();
  let w1 = decided_wire.clone();
  let t1 = spawn_local(async move {
    cli1
      .unary_with_opts::<_, EnvelopeAck>(
        SVC_WITNESS,
        M_ENVELOPE,
        &w1,
        CallOpts::default()
          .with_timeout(Duration::from_secs(2))
          .with_idem_key(101),
      )
      .await
  });
  log.wait_persist_paused().await;
  assert_eq!(n1.stats().leased_persist_permits, 1);

  // 2. Bypass persist_sem for Heartbeat and CatchUpReq even while saturated.
  for msg in [
    Msg::Heartbeat {
      sender: NodeId(2),
      committed_slot: None,
    },
    Msg::CatchUpReq { from_slot: Slot(0) },
  ] {
    let raw = envelope_to_wire(&Envelope {
      from: NodeId(2),
      to: NodeId(1),
      msg,
    });
    let ack: EnvelopeAck = cli
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &raw,
        CallOpts::default().with_timeout(Duration::from_millis(250)),
      )
      .await
      .unwrap();
    assert!(ack.ok);
  }
  // persist_sem stayed saturated by t1 while both Heartbeat and CatchUpReq
  // completed within their bounded RPC timeout.
  assert_eq!(n1.stats().leased_persist_permits, 1);
  assert_eq!(n1.stats().rpc_dedup_hits, 0);

  // 3. Non-fencing failure (persist permit canceled by deadline) must NOT poison semantic dedup.
  let non_fencing_wire = decided_env_wire(1, 2, b"retry-after-cancel");
  let recv_before_cancel = n1.stats().recv_envelopes;
  let canceled_res: Result<EnvelopeAck, RpcErr> = cli
    .unary_with_opts(
      SVC_WITNESS,
      M_ENVELOPE,
      &non_fencing_wire,
      CallOpts::default().with_timeout(Duration::from_millis(20)),
    )
    .await;
  let failed_by_deadline = match &canceled_res {
    Err(RpcErr::Timeout) => true,
    Err(RpcErr::Status { code, .. }) => *code == ERR_DEADLINE_EXCEEDED,
    _ => false,
  };
  assert!(
    failed_by_deadline,
    "saturated persist permit must fail by deadline without fencing, got {canceled_res:?}"
  );
  assert!(!n1.is_fenced());
  assert_eq!(n1.stats().recv_envelopes, recv_before_cancel);
  assert_eq!(n1.stats().semantic_dedup_hits, 0);
  assert_eq!(n1.stats().rpc_dedup_hits, 0);

  // Let the server-side deadline cancel the queued request before releasing the permit.
  sleep(Duration::from_millis(50)).await;

  log.resume_persist();
  let res1 = t1.await.unwrap().unwrap();
  assert!(res1.ok && !res1.deduplicated);

  // Retry the identical Msg::Decided: it must run fresh, not hit a poisoned dedup window.
  let retry_ack: EnvelopeAck = cli
    .unary_with_opts(
      SVC_WITNESS,
      M_ENVELOPE,
      &non_fencing_wire,
      CallOpts::default().with_timeout(Duration::from_secs(1)),
    )
    .await
    .unwrap();
  assert!(retry_ack.ok && !retry_ack.deduplicated);
  assert_eq!(n1.stats().semantic_dedup_hits, 0);

  // 4. Failed persistence (BeforeWalWrite) must NOT poison semantic dedup.
  log.arm_crash(CrashPoint::BeforeWalWrite);
  let fail_wire = decided_env_wire(2, 3, b"fail-decided");
  let err_res: Result<EnvelopeAck, RpcErr> = cli
    .unary_with_opts(
      SVC_WITNESS,
      M_ENVELOPE,
      &fail_wire,
      CallOpts::default().with_timeout(Duration::from_secs(1)),
    )
    .await;
  assert!(
    matches!(&err_res, Err(RpcErr::Status { code, .. }) if *code == ERR_WITNESS_INTERNAL),
    "expected witness internal persist failure, got {err_res:?}"
  );
  assert_eq!(n1.stats().rpc_dedup_hits, 0);
  assert_eq!(n1.stats().semantic_dedup_hits, 0);
  assert!(n1.is_fenced());

  conn.close().await;
  Rc::try_unwrap(n1).ok().unwrap().shutdown().await;
}

#[hio::test]
async fn cs2_04_overloaded_nack_and_timeout_preserve_healthy_peer_conn() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let log = CrashableMemLog::new();
  let mut cfg = test_net_cfg();
  cfg.tick_interval = Duration::from_millis(300);
  cfg.rpc_timeout = Duration::from_millis(120);
  cfg.reconnect_backoff = Duration::from_millis(20);
  let n1 = start_mem_witness(NodeId(1), &members, log, cfg).await;
  n1.set_peer_blocked(NodeId(3), true);

  let srv_ep = bind_loopback_ep(62);
  let srv_addr = srv_ep.local_addr().unwrap();
  let mode = Rc::new(Cell::new(0_u8));
  let hits = Rc::new(Cell::new(0_usize));
  let handler = ModePeerHandler {
    mode: Rc::clone(&mode),
    delay_ms: 200,
    hits: Rc::clone(&hits),
  };
  let srv_task = spawn_local(async move {
    let _ = RpcServer::new(srv_ep).serve(handler).await;
  });

  n1.try_set_peer_addr(NodeId(2), srv_addr).unwrap();
  let dl = Instant::now() + Duration::from_secs(3);

  // 1. ERR_OVERLOADED preserves active peer connection.
  n1.propose(b"overload-check".to_vec()).await.unwrap();
  while hits.get() < 1 {
    assert!(Instant::now() < dl);
    sleep(Duration::from_millis(5)).await;
  }
  sleep(Duration::from_millis(10)).await;
  assert_eq!(n1.stats().active_peer_conns, 1);

  // 2. ack.ok == false preserves active peer connection.
  mode.set(1);
  n1.propose(b"nack-check".to_vec()).await.unwrap();
  while n1.stats().dropped_envelopes < 2 {
    assert!(Instant::now() < dl);
    sleep(Duration::from_millis(5)).await;
  }
  assert_eq!(n1.stats().active_peer_conns, 1);

  // 3. Single RpcErr::Timeout does NOT tear down conn or double-block 2 * rpc_timeout.
  let hits_before_to = hits.get();
  mode.set(2);
  let t0 = Instant::now();
  n1.propose(b"timeout-item".to_vec()).await.unwrap();
  while hits.get() <= hits_before_to {
    assert!(Instant::now() < dl);
    sleep(Duration::from_millis(5)).await;
  }
  mode.set(3);
  n1.propose(b"fast-after-timeout".to_vec()).await.unwrap();
  while n1.stats().sent_envelopes == 0 {
    assert!(Instant::now() < dl);
    sleep(Duration::from_millis(5)).await;
  }
  assert!(
    t0.elapsed() < Duration::from_millis(230),
    "timeout burned double window: {:?}",
    t0.elapsed()
  );
  assert_eq!(n1.stats().active_peer_conns, 1);
  assert!(n1.stats().cur_outbox_bytes <= 1024);

  srv_task.cancel();
  let _ = srv_task.await;
  n1.shutdown().await;
}

#[hio::test]
async fn ul1_55_same_sender_restart_must_not_ack_an_undelivered_record() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let sender_log = CrashableMemLog::new();
  let mut receiver_log = CrashableMemLog::new();
  let mut cfg = test_net_cfg();
  // Keep ticks out of the schedule. Neither retransmission nor expiry may mask
  // a cached success on the first envelope of the second incarnation.
  cfg.tick_interval = Duration::from_secs(60);
  let receiver = start_mem_witness(members[1], &members, receiver_log.clone(), cfg.clone()).await;
  let mut sent = Vec::new();
  for payload in [b"first".as_slice(), b"second"] {
    let sender = start_mem_witness(members[0], &members, sender_log.clone(), cfg.clone()).await;
    sender.set_peer_blocked(members[2], true);
    // Deliberately omit the reverse route so only one RecordReq is sent.
    sender
      .try_set_peer_addr(members[1], receiver.local_addr())
      .unwrap();
    let (key, slot) = sender.propose(payload.to_vec()).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while sender.stats().sent_envelopes == 0 {
      assert!(Instant::now() < deadline, "missing RPC acknowledgement");
      sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(sender.stats().sent_envelopes, 1);
    sent.push((key, slot, payload));
    sender.shutdown().await;
  }
  let stats = receiver.stats();
  receiver.shutdown().await;
  assert!(sent[0].0.incarnation < sent[1].0.incarnation);
  assert_ne!(sent[0].1, sent[1].1);
  assert_eq!(stats.rpc_dedup_hits, 0);
  assert_eq!(stats.recv_envelopes, 2);
  let records = receiver_log.load().await.unwrap();
  for (key, slot, payload) in sent {
    assert!(records.iter().any(|record| matches!(
      record, PersistRecord::Register { slot: stored, register, .. }
        if *stored == slot && register.first.as_ref().is_some_and(|p| p.key == key && p.payload == payload)
    )), "missing acknowledged record at {slot}");
  }
}
