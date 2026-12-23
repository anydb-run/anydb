//! Real loopback `hio_rpc` integration tests for `C02` witness networking, catch-up, and pruning.

use std::{
  cell::Cell,
  env::temp_dir,
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::{
  ConsensusCfg, ERR_BAD_REQUEST, Envelope, EnvelopeAck, FsDurableLog, M_ENVELOPE, Msg, Proposal,
  SVC_WITNESS, Slot, ValueKey, WitnessDriver, WitnessNetCfg, WitnessNode, envelope_to_wire,
  slice_catchup_envelope,
};
use anydb_spi_cluster::{ConsensusEvent, Slot as SpiSlot};
use hio::{PlatDriver, current_net_core, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{CallOpts, RpcClient, RpcErr};
use memento_hash::NodeId;

const SNAP_QUEUE_BUDGET: usize = 32 * 1024;
const SNAP_CHUNK_BYTE: usize = 8 * 1024;

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn make_temp_dir(tag: &str, node_id: u64) -> PathBuf {
  let seq = DIR_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .unwrap_or_default()
    .as_nanos();
  let dir = temp_dir().join(format!("anydb_c02_{tag}_n{node_id}_{nanos}_{seq}"));
  fs::create_dir_all(&dir).unwrap();
  dir
}

struct TempDirGuard(Vec<PathBuf>);

impl Drop for TempDirGuard {
  fn drop(&mut self) {
    for dir in &self.0 {
      let _ = fs::remove_dir_all(dir);
    }
  }
}

fn test_net_cfg() -> WitnessNetCfg {
  WitnessNetCfg {
    tick_interval: Duration::from_millis(25),
    rpc_timeout: Duration::from_millis(400),
    connect_timeout: Duration::from_millis(300),
    reconnect_backoff: Duration::from_millis(30),
    snap_timeout: Duration::from_secs(5),
    snap_chunk_byte: SNAP_CHUNK_BYTE,
    max_snap_queue_bytes: SNAP_QUEUE_BUDGET,
    max_snap_total_bytes: 4 * 1024 * 1024,
    max_catchup_batch_bytes: 16 * 1024,
    max_peer_queue_bytes: 512 * 1024,
    ..WitnessNetCfg::default()
  }
}

fn make_cfg(self_id: NodeId, members: &[NodeId]) -> ConsensusCfg {
  ConsensusCfg {
    self_id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 64 * 1024,
  }
}

async fn start_node(
  id: NodeId,
  members: &[NodeId],
  dir: PathBuf,
  net_cfg: WitnessNetCfg,
) -> WitnessNode<PlatDriver, FsDurableLog> {
  let log = FsDurableLog::open_current(dir).await.unwrap();
  let driver = WitnessDriver::open(make_cfg(id, members), log, 0)
    .await
    .unwrap();
  let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(route)
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(net_cfg.connect_timeout),
  )
  .unwrap();
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(route)
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(net_cfg.connect_timeout),
  )
  .unwrap();
  WitnessNode::start(driver, srv_ep, cli_ep, net_cfg).unwrap()
}

fn wire_all_addrs(nodes: &[WitnessNode<PlatDriver, FsDurableLog>]) {
  let addrs: Vec<(NodeId, SocketAddr)> = nodes
    .iter()
    .map(|n| (n.self_id(), n.local_addr()))
    .collect();
  for node in nodes {
    for &(peer_id, addr) in &addrs {
      if peer_id != node.self_id() {
        node.set_peer_addr(peer_id, addr);
      }
    }
  }
}

fn set_partition(
  nodes: &[WitnessNode<PlatDriver, FsDurableLog>],
  majority_cnt: usize,
  blocked: bool,
) {
  for (i, a) in nodes.iter().enumerate() {
    for (j, b) in nodes.iter().enumerate() {
      let a_maj = i < majority_cnt;
      let b_maj = j < majority_cnt;
      if a_maj != b_maj {
        a.set_peer_blocked(b.self_id(), blocked);
      }
    }
  }
}

async fn wait_until_committed(
  nodes: &[WitnessNode<PlatDriver, FsDurableLog>],
  indices: &[usize],
  target: Slot,
  timeout: Duration,
) {
  let deadline = Instant::now() + timeout;
  loop {
    let all_done = indices
      .iter()
      .all(|&idx| nodes[idx].committed_slot().is_some_and(|s| s >= target));
    if all_done {
      return;
    }
    if Instant::now() >= deadline {
      let state: Vec<(u64, Option<Slot>)> = indices
        .iter()
        .map(|&idx| (nodes[idx].self_id().0, nodes[idx].committed_slot()))
        .collect();
      panic!("timed out waiting for {target:?}, observed: {state:?}");
    }
    sleep(Duration::from_millis(20)).await;
  }
}

fn deterministic_state(len: usize, seed: u8) -> Vec<u8> {
  (0..len)
    .map(|i| {
      seed
        .wrapping_add((i as u8).wrapping_mul(31))
        .wrapping_add((i >> 8) as u8)
    })
    .collect()
}

async fn run_cluster_partition_restart_scenario(
  tag: &str,
  total: usize,
  majority_cnt: usize,
  snap_bytes: usize,
) {
  let members: Vec<NodeId> = (1..=total as u64).map(NodeId).collect();
  let dirs: Vec<PathBuf> = members.iter().map(|id| make_temp_dir(tag, id.0)).collect();
  let _guard = TempDirGuard(dirs.clone());
  let net_cfg = test_net_cfg();

  let mut nodes = Vec::with_capacity(total);
  for (&id, dir) in members.iter().zip(dirs.iter()) {
    nodes.push(start_node(id, &members, dir.clone(), net_cfg.clone()).await);
  }
  wire_all_addrs(&nodes);

  let all_idx: Vec<usize> = (0..total).collect();
  let maj_idx: Vec<usize> = (0..majority_cnt).collect();
  let min_idx: Vec<usize> = (majority_cnt..total).collect();

  // Phase 1: commit slots 0..=2 across the full witness group.
  for s in 0..=2_u64 {
    nodes[0]
      .propose(format!("{tag}-init-{s}").into_bytes())
      .await
      .unwrap();
  }
  wait_until_committed(&nodes, &all_idx, Slot(2), Duration::from_secs(10)).await;
  for s in 0..=2_u64 {
    let expected = nodes[0].committed_entry(Slot(s)).unwrap();
    for &idx in &all_idx[1..] {
      assert_eq!(nodes[idx].committed_entry(Slot(s)).unwrap(), expected);
    }
  }

  // Phase 2: isolate minority from majority; minority must commit 0 new slots.
  set_partition(&nodes, majority_cnt, true);
  let minority_before = nodes[majority_cnt].committed_slot();
  nodes[majority_cnt]
    .propose(format!("{tag}-minority-blocked").into_bytes())
    .await
    .unwrap();
  sleep(Duration::from_millis(260)).await;
  for &idx in &min_idx {
    assert_eq!(
      nodes[idx].committed_slot(),
      minority_before,
      "minority node {} must not commit while partitioned",
      nodes[idx].self_id().0
    );
  }

  // Phase 3: majority commits slots 3..=8, compacts through slot 6, commits 9..=11.
  for s in 3..=8_u64 {
    nodes[0]
      .propose(format!("{tag}-maj-{s}").into_bytes())
      .await
      .unwrap();
  }
  wait_until_committed(&nodes, &maj_idx, Slot(8), Duration::from_secs(10)).await;

  let snap_payload = deterministic_state(snap_bytes, total as u8);
  for &idx in &maj_idx {
    let snap = nodes[idx]
      .compact_through(Slot(6), snap_payload.clone())
      .await
      .unwrap();
    assert!(snap.verify());
    assert_eq!(snap.through_slot, Slot(6));
    assert!(nodes[idx].committed_len() <= 2);
  }

  for s in 9..=11_u64 {
    nodes[0]
      .propose(format!("{tag}-post-{s}").into_bytes())
      .await
      .unwrap();
  }
  wait_until_committed(&nodes, &maj_idx, Slot(11), Duration::from_secs(10)).await;

  // Phase 4: shut down and restart the last minority node from durable disk state.
  let restart_idx = total - 1;
  let restart_id = nodes[restart_idx].self_id();
  nodes[restart_idx].shutdown().await;
  let restarted = start_node(
    restart_id,
    &members,
    dirs[restart_idx].clone(),
    net_cfg.clone(),
  )
  .await;
  nodes[restart_idx] = restarted;
  wire_all_addrs(&nodes);

  // Phase 5: heal partition and verify full convergence via chunked snapshot streaming.
  set_partition(&nodes, majority_cnt, false);
  wait_until_committed(&nodes, &all_idx, Slot(11), Duration::from_secs(12)).await;

  for &idx in &min_idx {
    let snap = nodes[idx]
      .last_snapshot()
      .expect("rejoined minority node must install snapshot");
    assert!(snap.verify());
    assert_eq!(snap.through_slot, Slot(6));
    assert_eq!(snap.state_byte, snap_payload);
    assert!(
      nodes[idx].committed_len() <= 5,
      "node {} retained {} committed entries after snapshot install",
      nodes[idx].self_id().0,
      nodes[idx].committed_len()
    );
    let events = nodes[idx].drain_events();
    assert!(
      events.iter().any(|ev| matches!(
        ev,
        ConsensusEvent::Snapshot {
          through: SpiSlot(6),
          state_byte,
        } if state_byte == &snap_payload
      )),
      "node {} did not deliver snapshot state_byte to upper state machine",
      nodes[idx].self_id().0
    );
  }

  // Verify post-snapshot committed entries agree across every replica with 0 conflicts.
  for s in 7..=11_u64 {
    let expected = nodes[0].committed_entry(Slot(s)).unwrap();
    for &idx in &all_idx[1..] {
      assert_eq!(
        nodes[idx].committed_entry(Slot(s)).unwrap(),
        expected,
        "slot {s} mismatch on node {}",
        nodes[idx].self_id().0
      );
    }
  }

  for node in &nodes {
    let stats = node.stats();
    assert!(
      stats.peak_snap_queue_bytes <= SNAP_QUEUE_BUDGET,
      "node {} peak_snap_queue_bytes {} exceeded budget {}",
      node.self_id().0,
      stats.peak_snap_queue_bytes,
      SNAP_QUEUE_BUDGET
    );
    assert_eq!(
      stats.cur_snap_queue_bytes, 0,
      "node {} leaked {} snapshot budget bytes",
      node.self_id().0,
      stats.cur_snap_queue_bytes
    );
  }

  for node in &nodes {
    node.shutdown().await;
  }
}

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
  assert!(batches.len() > 1, "expected large catch-up reply to be split");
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
