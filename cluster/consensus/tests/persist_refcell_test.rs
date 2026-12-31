//! Integration tests verifying `persist_loop` handles follow-up `Persist` actions from
//! `Replica::step_persisted_with` without triggering a `RefCell` re-entrant borrow panic.

use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_cluster_consensus::{
  EnvelopeAck, M_ENVELOPE, SVC_WITNESS, WitnessDriver, WitnessNetCfg, WitnessNode,
};
use anydb_mock_cluster::{CrashableMemLog, envelope_to_wire};
use anydb_spi_cluster::ConsensusEvent;
use hio::{
  MockRuntime,
  mock::MockDriver,
  time::{sleep, try_now_ns},
};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{CallOpts, RpcClient};
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, Envelope, Msg, Proposal, Slot};

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

async fn start_mock_cluster_node(
  id: NodeId,
  members: &[NodeId],
  log: CrashableMemLog,
  max_pending_persist_batches: usize,
  net_core: NetCore<MockDriver>,
) -> WitnessNode<MockDriver, CrashableMemLog> {
  let cfg_net = WitnessNetCfg {
    tick_interval: Duration::from_millis(20),
    rpc_timeout: Duration::from_millis(200),
    connect_timeout: Duration::from_millis(200),
    reconnect_backoff: Duration::from_millis(20),
    max_pending_persist_batches,
    ..WitnessNetCfg::default()
  };
  let c_cfg = ConsensusCfg {
    self_id: id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  };
  let driver = WitnessDriver::open(c_cfg, log, 0).await.unwrap();
  let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
  WitnessNode::start(
    driver,
    PlainEndpoint::bind(
      net_core.clone(),
      loopback(),
      PlainCfg::new(route)
        .with_mode(PlainMode::Crc32c)
        .with_handshake_timeout(cfg_net.connect_timeout),
    )
    .unwrap(),
    PlainEndpoint::bind(
      net_core,
      loopback(),
      PlainCfg::new(route)
        .with_mode(PlainMode::Crc32c)
        .with_handshake_timeout(cfg_net.connect_timeout),
    )
    .unwrap(),
    cfg_net,
  )
  .unwrap()
}

struct PersistDrainOutcome {
  through_slot: Option<Slot>,
  committed_slot: Option<Slot>,
  is_fenced: bool,
  event_cnt: usize,
  leased_persist_permits: usize,
  pending_persist_jobs: usize,
  pending_persist_waiters: usize,
}

fn run_install_snapshot_drain_scenario(n3_persist_budget: usize) -> PersistDrainOutcome {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1), NodeId(2), NodeId(3)];

    let log1 = CrashableMemLog::new();
    let log2 = CrashableMemLog::new();
    let log3 = CrashableMemLog::new();

    let n1 = start_mock_cluster_node(NodeId(1), &members, log1, 8, mock_core.clone()).await;
    let n2 = start_mock_cluster_node(NodeId(2), &members, log2, 8, mock_core.clone()).await;
    let n3 = start_mock_cluster_node(
      NodeId(3),
      &members,
      log3.clone(),
      n3_persist_budget,
      mock_core.clone(),
    )
    .await;

    n1.try_set_peer_addr(NodeId(2), n2.local_addr()).unwrap();
    n1.try_set_peer_addr(NodeId(3), n3.local_addr()).unwrap();
    n2.try_set_peer_addr(NodeId(1), n1.local_addr()).unwrap();
    n2.try_set_peer_addr(NodeId(3), n3.local_addr()).unwrap();
    n3.try_set_peer_addr(NodeId(1), n1.local_addr()).unwrap();
    n3.try_set_peer_addr(NodeId(2), n2.local_addr()).unwrap();

    // Isolate node 3 while nodes 1 and 2 commit slots 0..=2.
    n1.set_peer_blocked(NodeId(3), true);
    n2.set_peer_blocked(NodeId(3), true);
    n3.set_peer_blocked(NodeId(1), true);
    n3.set_peer_blocked(NodeId(2), true);

    let mut key2 = None;
    for slot_idx in 0..=2_u64 {
      let (key, _slot) = n1
        .propose(format!("payload-{slot_idx}").into_bytes())
        .await
        .unwrap();
      if slot_idx == 2 {
        key2 = Some(key);
      }
    }
    let key2 = key2.expect("slot 2 key");
    let deadline_ns = try_now_ns().unwrap() + 5_000_000_000;
    while n1.committed_slot() < Some(Slot(2)) || n2.committed_slot() < Some(Slot(2)) {
      assert!(
        try_now_ns().unwrap() < deadline_ns,
        "timed out waiting for n1/n2 to commit slot 2"
      );
      sleep(Duration::from_millis(5)).await;
    }

    // Compact node 1 through slot 1 so node 3 must install a snapshot to bridge 0..=1.
    n1.compact_through(Slot(1), b"snap-through-1".to_vec())
      .await
      .unwrap();

    // Pre-deliver slot 2 decision to node 3 while slots 0..=1 are still missing, so slot 2 sits
    // in `decided_map` waiting for snapshot installation to advance `next_commit_slot` to 2.
    n3.set_peer_blocked(NodeId(2), false);

    let raw_ep = PlainEndpoint::bind(
      mock_core,
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 99))
        .with_mode(PlainMode::Crc32c)
        .with_handshake_timeout(Duration::from_millis(200)),
    )
    .unwrap();
    let conn = raw_ep.connect(n3.local_addr()).await.unwrap();
    let client = RpcClient::new(conn.clone());
    let decided_wire = envelope_to_wire(&Envelope {
      from: NodeId(2),
      to: NodeId(3),
      msg: Msg::Decided {
        slot: Slot(2),
        proposal: Proposal {
          priority: 0,
          key: key2,
          payload: b"payload-2".to_vec(),
        },
      },
    });
    let ack: EnvelopeAck = client
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &decided_wire,
        CallOpts::default().with_timeout(Duration::from_millis(500)),
      )
      .await
      .unwrap();
    assert!(ack.ok);
    conn.close().await;
    assert_eq!(n3.committed_slot(), None);

    // Pause node 3 persistence briefly so `InstallSnapshot` is observed in flight before completion.
    log3.pause_persist();
    n1.set_peer_blocked(NodeId(3), false);
    n3.set_peer_blocked(NodeId(1), false);
    log3.wait_persist_paused().await;
    assert!(n3.last_snapshot().is_none());
    log3.resume_persist();

    // When `InstallSnapshot` finishes persistence, `step_persisted_with` drains slot 2 and emits
    // a follow-up `Action::Persist` (`emitted == 1`) while holding `replica.borrow_mut()`.
    let commit_deadline_ns = try_now_ns().unwrap() + 5_000_000_000;
    while n3.committed_slot() < Some(Slot(2)) {
      assert!(
        try_now_ns().unwrap() < commit_deadline_ns,
        "timed out waiting for n3 to commit slot 2 after snapshot install"
      );
      sleep(Duration::from_millis(5)).await;
    }
    let is_fenced = n3.is_fenced();
    assert!(!is_fenced);

    let through_slot = n3.last_snapshot().map(|s| s.through_slot);
    let committed_slot = n3.committed_slot();
    assert_eq!(through_slot, Some(Slot(1)));
    let events = n3.drain_events();
    assert!(events.iter().any(|ev| {
      matches!(
        ev,
        ConsensusEvent::Snapshot { through, .. } if through.0 == 1
      )
    }));
    assert!(events.iter().any(|ev| {
      matches!(
        ev,
        ConsensusEvent::Commit(c) if c.slot.0 == 2 && c.payload == b"payload-2"
      )
    }));
    let stats = n3.stats();
    assert_eq!(stats.leased_persist_permits, 0);
    assert_eq!(stats.pending_persist_jobs, 0);
    assert_eq!(stats.pending_persist_waiters, 0);

    n3.shutdown().await;
    n2.shutdown().await;
    n1.shutdown().await;
    PersistDrainOutcome {
      through_slot,
      committed_slot,
      is_fenced,
      event_cnt: events.len(),
      leased_persist_permits: stats.leased_persist_permits,
      pending_persist_jobs: stats.pending_persist_jobs,
      pending_persist_waiters: stats.pending_persist_waiters,
    }
  }))
}

#[test]
fn persist_loop_install_snapshot_followup_persist_with_extra_permits() {
  let out = run_install_snapshot_drain_scenario(8);
  assert!(!out.is_fenced);
  assert_eq!(out.through_slot, Some(Slot(1)));
  assert_eq!(out.committed_slot, Some(Slot(2)));
  assert!(out.event_cnt >= 2);
  assert_eq!(out.leased_persist_permits, 0);
  assert_eq!(out.pending_persist_jobs, 0);
  assert_eq!(out.pending_persist_waiters, 0);
}

#[test]
fn persist_loop_install_snapshot_followup_persist_with_single_permit() {
  let out = run_install_snapshot_drain_scenario(1);
  assert!(!out.is_fenced);
  assert_eq!(out.through_slot, Some(Slot(1)));
  assert_eq!(out.committed_slot, Some(Slot(2)));
  assert!(out.event_cnt >= 2);
  assert_eq!(out.leased_persist_permits, 0);
  assert_eq!(out.pending_persist_jobs, 0);
  assert_eq!(out.pending_persist_waiters, 0);
}
