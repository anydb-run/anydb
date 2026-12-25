//! Conformance and async suspension tests verifying `SpiConsensusDriver` and `WitnessNode`.

use std::{
  collections::BTreeMap,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  CrashPoint, CrashableMemLog, DriverErr as ConsensusDriverErr, DurableLog, ERR_BAD_REQUEST,
  EnvelopeAck, M_ENVELOPE, SVC_WITNESS, SpiConsensusDriver, WitnessDriver, WitnessNetCfg,
  WitnessNode,
};
use anydb_mock_cluster::conformance::{
  ConsensusTestCtrl, verify_consensus_cluster, verify_consensus_driver,
};
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverErr, DriverResult, Slot as SpiSlot,
};
use anydb_spi_type::NodeId as SpiNodeId;
use hio::{MockRuntime, PlatDriver, spawn_local, time::sleep};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{CallOpts, RpcClient, RpcErr};
use hio_trait::UdpDriver;
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, PersistRecord, Proposal, Register, Slot, ValueKey};

async fn start_mem_node(
  id: NodeId,
  members: &[NodeId],
  log: CrashableMemLog,
) -> WitnessNode<PlatDriver, CrashableMemLog> {
  start_mem_node_with_driver(id, members, log, net_cfg(), hio::current_net_core()).await
}

async fn start_mem_node_with_driver<D: UdpDriver + 'static>(
  id: NodeId,
  members: &[NodeId],
  log: CrashableMemLog,
  cfg: WitnessNetCfg,
  net_core: NetCore<D>,
) -> WitnessNode<D, CrashableMemLog> {
  let driver = WitnessDriver::open(cluster_cfg(id, members), log, 0)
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

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn net_cfg() -> WitnessNetCfg {
  WitnessNetCfg {
    tick_interval: Duration::from_millis(20),
    rpc_timeout: Duration::from_millis(300),
    connect_timeout: Duration::from_millis(300),
    reconnect_backoff: Duration::from_millis(25),
    ..WitnessNetCfg::default()
  }
}

fn cluster_cfg(self_id: NodeId, members: &[NodeId]) -> ConsensusCfg {
  ConsensusCfg {
    self_id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  }
}

struct RealClusterCtrl {
  members: [NodeId; 3],
  addrs: [SocketAddr; 3],
  logs: [CrashableMemLog; 3],
  nodes: [Rc<WitnessNode<PlatDriver, CrashableMemLog>>; 3],
}

impl ConsensusTestCtrl for RealClusterCtrl {
  fn isolate(&mut self, group_a: &[SpiNodeId], group_b: &[SpiNodeId]) {
    for &a in group_a {
      for &b in group_b {
        if let Some(idx_a) = self.members.iter().position(|m| m.0 == a.0) {
          self.nodes[idx_a].set_peer_blocked(NodeId(b.0), true);
        }
        if let Some(idx_b) = self.members.iter().position(|m| m.0 == b.0) {
          self.nodes[idx_b].set_peer_blocked(NodeId(a.0), true);
        }
      }
    }
  }

  fn heal(&mut self) {
    for (i, node) in self.nodes.iter().enumerate() {
      for (j, &peer) in self.members.iter().enumerate() {
        if i != j {
          node.set_peer_blocked(peer, false);
        }
      }
    }
  }

  async fn pump(&mut self) {
    sleep(Duration::from_millis(450)).await;
  }

  async fn deliver_invalid(&mut self, target: SpiNodeId) -> DriverResult<()> {
    let idx = self
      .members
      .iter()
      .position(|&m| m.0 == target.0)
      .ok_or_else(|| DriverErr::NotFound("target node".into()))?;
    let addr = self.addrs[idx];
    let ep = PlainEndpoint::bind(
      hio::current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 77)).with_mode(PlainMode::Crc32c),
    )
    .map_err(|e| DriverErr::Internal(e.to_string().into()))?;
    let conn = ep
      .connect(addr)
      .await
      .map_err(|e| DriverErr::Internal(e.to_string().into()))?;
    let client = RpcClient::new(conn.clone());
    let res: Result<EnvelopeAck, RpcErr> = client
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &vec![0xDE_u8, 0xAD, 0xBE, 0xEF],
        CallOpts::default().with_timeout(Duration::from_secs(1)),
      )
      .await;
    conn.close().await;
    match res {
      Ok(_) => Ok(()),
      Err(RpcErr::Status {
        code: ERR_BAD_REQUEST,
        msg,
      }) => Err(DriverErr::InvalidInput(msg)),
      Err(err) => Err(DriverErr::Internal(err.to_string().into())),
    }
  }

  fn arm_persist_fail(&mut self, node: SpiNodeId) {
    if let Some(idx) = self.members.iter().position(|m| m.0 == node.0) {
      self.logs[idx].arm_crash(CrashPoint::BeforeWalWrite);
    }
  }
}

struct SharedWitnessDriver(Rc<WitnessNode<PlatDriver, CrashableMemLog>>);

impl ConsensusDriver for SharedWitnessDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<anydb_spi_cluster::ProposalTicket> {
    let (key, slot) = self
      .0
      .propose(payload.to_vec())
      .await
      .map_err(DriverErr::from)?;
    Ok(anydb_spi_cluster::ProposalTicket {
      key: anydb_spi_cluster::ValueKey {
        origin: SpiNodeId(key.origin.0),
        seq: key.seq,
      },
      slot: SpiSlot(slot.0),
    })
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    self.0.drain_events()
  }

  fn committed_slot(&self) -> Option<SpiSlot> {
    self.0.committed_slot().map(|s| SpiSlot(s.0))
  }

  async fn compact_through(&mut self, through: SpiSlot, state_byte: &[u8]) -> DriverResult<()> {
    let _ = self
      .0
      .compact_through(Slot(through.0), state_byte.to_vec())
      .await
      .map_err(DriverErr::from)?;
    Ok(())
  }

  fn fence(&mut self) {
    self.0.fence();
  }

  fn is_fenced(&self) -> bool {
    self.0.is_fenced()
  }
}

#[hio::test]
async fn spi_consensus_driver_passes_single_node_conformance() {
  let members = [NodeId(1)];
  let node = start_mem_node(NodeId(1), &members, CrashableMemLog::new()).await;
  let mut driver = SpiConsensusDriver::new(node);
  verify_consensus_driver(&mut driver, b"consensus-cmd")
    .await
    .unwrap();
  driver.into_inner().shutdown().await;
}

#[hio::test]
async fn async_persist_suspend_keeps_core_timer_alive_and_gates_replies() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let log1 = CrashableMemLog::new();
  let log2 = CrashableMemLog::new();
  let log3 = CrashableMemLog::new();

  let n1 = start_mem_node(NodeId(1), &members, log1.clone()).await;
  let n2 = start_mem_node(NodeId(2), &members, log2).await;
  let n3 = start_mem_node(NodeId(3), &members, log3).await;
  for a in [&n1, &n2, &n3] {
    for b in [&n1, &n2, &n3] {
      if a.self_id() != b.self_id() {
        a.try_set_peer_addr(b.self_id(), b.local_addr()).unwrap();
      }
    }
  }

  log1.pause_persist();
  let n1_rc = Rc::new(n1);
  let prop_rc = Rc::clone(&n1_rc);
  let prop_task = spawn_local(async move { prop_rc.propose(b"suspended-proposal".to_vec()).await });

  log1.wait_persist_paused().await;
  let tick_before = n1_rc.tick_now();
  sleep(Duration::from_millis(85)).await;
  assert!(n1_rc.tick_now() > tick_before);
  assert_eq!(n1_rc.stats().sent_envelopes, 0);
  assert_eq!(n2.stats().recv_envelopes, 0);
  assert_eq!(n1_rc.committed_slot(), None);

  log1.resume_persist();
  let (key, _slot) = prop_task.await.unwrap().unwrap();
  let deadline = Instant::now() + Duration::from_secs(5);
  while n1_rc.committed_slot().is_none() || n2.committed_slot().is_none() {
    assert!(
      Instant::now() < deadline,
      "timed out waiting for commit after resume"
    );
    sleep(Duration::from_millis(20)).await;
  }
  assert!(n1_rc.stats().sent_envelopes > 0);
  let ev1 = n1_rc.drain_events();
  assert!(ev1.iter().any(|ev| matches!(
    ev,
    ConsensusEvent::Commit(c) if c.slot == SpiSlot(0) && c.key.seq == key.seq
  )));

  n1_rc.shutdown().await;
  n2.shutdown().await;
  n3.shutdown().await;
}

#[hio::test]
async fn real_witness_node_cluster_passes_verify_consensus_cluster() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let logs = [
    CrashableMemLog::new(),
    CrashableMemLog::new(),
    CrashableMemLog::new(),
  ];
  let w1 = Rc::new(start_mem_node(NodeId(1), &members, logs[0].clone()).await);
  let w2 = Rc::new(start_mem_node(NodeId(2), &members, logs[1].clone()).await);
  let w3 = Rc::new(start_mem_node(NodeId(3), &members, logs[2].clone()).await);
  let addrs = [w1.local_addr(), w2.local_addr(), w3.local_addr()];
  for (i, node) in [&w1, &w2, &w3].iter().enumerate() {
    for (j, &id) in members.iter().enumerate() {
      if i != j {
        node.try_set_peer_addr(id, addrs[j]).unwrap();
      }
    }
  }

  let mut ctrl = RealClusterCtrl {
    members,
    addrs,
    logs,
    nodes: [Rc::clone(&w1), Rc::clone(&w2), Rc::clone(&w3)],
  };
  let mut drivers = [
    SharedWitnessDriver(Rc::clone(&w1)),
    SharedWitnessDriver(Rc::clone(&w2)),
    SharedWitnessDriver(Rc::clone(&w3)),
  ];
  verify_consensus_cluster(
    &mut drivers,
    [SpiNodeId(1), SpiNodeId(2), SpiNodeId(3)],
    &mut ctrl,
  )
  .await
  .unwrap();

  w1.shutdown().await;
  w2.shutdown().await;
  w3.shutdown().await;
}

#[derive(Default, PartialEq, Eq, Debug)]
struct SpiStateMachine {
  snap: Option<(u64, Vec<u8>)>,
  applied: BTreeMap<u64, Vec<u8>>,
}

impl SpiStateMachine {
  fn apply(&mut self, events: Vec<ConsensusEvent>) {
    for ev in events {
      match ev {
        ConsensusEvent::Snapshot {
          through,
          state_byte,
        } => {
          self.snap = Some((through.0, state_byte));
          self.applied.retain(|&s, _| s > through.0);
        }
        ConsensusEvent::Commit(entry) => {
          let prev = self.applied.insert(entry.slot.0, entry.payload);
          assert!(prev.is_none(), "duplicate commit at slot {}", entry.slot.0);
        }
        ConsensusEvent::ConfigChanged { .. } | ConsensusEvent::ProposalDropped { .. } => {}
      }
    }
  }
}

#[hio::test]
async fn if11_shutdown_settles_inflight_append_replace_cancel_and_write_failure() {
  // 1. Paused append: in-flight + queued + post-shutdown enqueue, then resume.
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

  // 2. Paused replace_checkpoint: in-flight + queued + post-shutdown enqueue, then resume.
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

  // 3. Cancelled caller + write failure across 3 nodes + zero outbound reply after close.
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

#[hio::test]
async fn if12_spi_driver_cold_restart_replays_snapshot_and_committed_prefix() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let logs = [
    CrashableMemLog::new(),
    CrashableMemLog::new(),
    CrashableMemLog::new(),
  ];
  let mut w1 = SpiConsensusDriver::new(start_mem_node(NodeId(1), &members, logs[0].clone()).await);
  let w2 = start_mem_node(NodeId(2), &members, logs[1].clone()).await;
  let w3 = start_mem_node(NodeId(3), &members, logs[2].clone()).await;
  let addrs = [w1.inner().local_addr(), w2.local_addr(), w3.local_addr()];
  for (i, id) in members.iter().enumerate() {
    if i != 0 {
      w1.inner().try_set_peer_addr(*id, addrs[i]).unwrap();
    }
  }
  w2.try_set_peer_addr(NodeId(1), addrs[0]).unwrap();
  w2.try_set_peer_addr(NodeId(3), addrs[2]).unwrap();
  w3.try_set_peer_addr(NodeId(1), addrs[0]).unwrap();
  w3.try_set_peer_addr(NodeId(2), addrs[1]).unwrap();

  let mut sm_before = SpiStateMachine::default();
  for s in 0..=4_u64 {
    w1.propose(format!("spi-{s}").as_bytes()).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while w1.committed_slot() < Some(SpiSlot(s)) {
      assert!(Instant::now() < deadline);
      sleep(Duration::from_millis(10)).await;
    }
    sm_before.apply(w1.drain_events());
  }
  assert_eq!(sm_before.applied.len(), 5);

  // Uncompacted restart -> replays 0..=4.
  w1.into_inner().shutdown().await;
  let mut w1_a =
    SpiConsensusDriver::new(start_mem_node(NodeId(1), &members, logs[0].reboot()).await);
  let mut sm_a = SpiStateMachine::default();
  sm_a.apply(w1_a.drain_events());
  assert_eq!(sm_a, sm_before);

  // Compact to 2, restart -> exact Snapshot(2) + Commit(3), Commit(4).
  w1_a
    .compact_through(SpiSlot(2), b"spi-snap-2".to_vec().as_slice())
    .await
    .unwrap();
  w1_a.into_inner().shutdown().await;
  let mut w1_b =
    SpiConsensusDriver::new(start_mem_node(NodeId(1), &members, logs[0].reboot()).await);
  let ev_b = w1_b.drain_events();
  assert_eq!(ev_b.len(), 3);
  assert!(matches!(
    &ev_b[0],
    ConsensusEvent::Snapshot { through: SpiSlot(2), state_byte } if state_byte == b"spi-snap-2"
  ));
  assert!(matches!(&ev_b[1], ConsensusEvent::Commit(c) if c.slot == SpiSlot(3)));
  assert!(matches!(&ev_b[2], ConsensusEvent::Commit(c) if c.slot == SpiSlot(4)));
  let mut sm_b = SpiStateMachine::default();
  sm_b.apply(ev_b);

  // Commit slot 5 after restart -> applies once.
  w1_b.inner().try_set_peer_addr(NodeId(2), addrs[1]).unwrap();
  w1_b.inner().try_set_peer_addr(NodeId(3), addrs[2]).unwrap();
  w2.try_set_peer_addr(NodeId(1), w1_b.inner().local_addr())
    .unwrap();
  w3.try_set_peer_addr(NodeId(1), w1_b.inner().local_addr())
    .unwrap();
  w1_b.propose(b"spi-5").await.unwrap();
  let deadline = Instant::now() + Duration::from_secs(5);
  while w1_b.committed_slot() < Some(SpiSlot(5)) {
    assert!(Instant::now() < deadline);
    sleep(Duration::from_millis(10)).await;
  }
  sm_b.apply(w1_b.drain_events());
  assert_eq!(sm_b.applied.get(&5), Some(&b"spi-5".to_vec()));

  // Compact to 4, restart, plus out-of-frontier Decided(7) + uncommitted Register(6) -> 0 premature.
  w1_b
    .compact_through(SpiSlot(4), b"spi-snap-4".to_vec().as_slice())
    .await
    .unwrap();
  w1_b.into_inner().shutdown().await;
  let mut frontier = logs[0].reboot();
  frontier.load().await.unwrap();
  let mut reg = Register::default();
  reg.record(
    1,
    Proposal {
      priority: 1,
      key: ValueKey {
        origin: NodeId(1),
        seq: 77,
      },
      payload: b"reg-6".to_vec(),
    },
  );
  frontier
    .append_batch(&[
      PersistRecord::Register {
        slot: Slot(6),
        register: reg,
      },
      PersistRecord::Decided {
        slot: Slot(7),
        proposal: Proposal {
          priority: 1,
          key: ValueKey {
            origin: NodeId(1),
            seq: 78,
          },
          payload: b"dec-7".to_vec(),
        },
      },
    ])
    .await
    .unwrap();
  let mut w1_c =
    SpiConsensusDriver::new(start_mem_node(NodeId(1), &members, frontier.reboot()).await);
  let ev_c = w1_c.drain_events();
  assert_eq!(ev_c.len(), 2);
  assert!(matches!(
    &ev_c[0],
    ConsensusEvent::Snapshot { through: SpiSlot(4), state_byte } if state_byte == b"spi-snap-4"
  ));
  assert!(matches!(&ev_c[1], ConsensusEvent::Commit(c) if c.slot == SpiSlot(5)));
  w1_c.into_inner().shutdown().await;
  w2.shutdown().await;
  w3.shutdown().await;
}

#[hio::test]
async fn if12_spi_rejects_stale_compact_pending_persisted_and_meta_mismatch() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let logs = [
    CrashableMemLog::new(),
    CrashableMemLog::new(),
    CrashableMemLog::new(),
  ];
  let w1 = Rc::new(start_mem_node(NodeId(1), &members, logs[0].clone()).await);
  let w2 = start_mem_node(NodeId(2), &members, logs[1].clone()).await;
  let w3 = start_mem_node(NodeId(3), &members, logs[2].clone()).await;
  let addrs = [w1.local_addr(), w2.local_addr(), w3.local_addr()];
  w1.try_set_peer_addr(NodeId(2), addrs[1]).unwrap();
  w1.try_set_peer_addr(NodeId(3), addrs[2]).unwrap();
  w2.try_set_peer_addr(NodeId(1), addrs[0]).unwrap();
  w2.try_set_peer_addr(NodeId(3), addrs[2]).unwrap();
  w3.try_set_peer_addr(NodeId(1), addrs[0]).unwrap();
  w3.try_set_peer_addr(NodeId(2), addrs[1]).unwrap();

  let mut d1 = SharedWitnessDriver(Rc::clone(&w1));
  for s in 0..=4_u64 {
    d1.propose(format!("spi-if12-{s}").as_bytes())
      .await
      .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while d1.committed_slot() < Some(SpiSlot(s)) {
      assert!(Instant::now() < deadline);
      sleep(Duration::from_millis(10)).await;
    }
    let _ = d1.drain_events();
  }

  // 1. Pause persist while compact_through(4) is in flight; stale compact_through(2) is rejected.
  logs[0].pause_persist();
  let w1_c4 = Rc::clone(&w1);
  let c4_task = spawn_local(async move {
    w1_c4
      .compact_through(Slot(4), b"spi-pending-4".to_vec())
      .await
  });
  logs[0].wait_persist_paused().await;
  let stale_while_pending = d1.compact_through(SpiSlot(2), b"spi-stale-2").await;
  assert!(matches!(
    stale_while_pending,
    Err(DriverErr::InvalidInput(_))
  ));

  logs[0].resume_persist();
  let snap4 = c4_task.await.unwrap().unwrap();
  assert_eq!(snap4.through_slot, Slot(4));
  assert_eq!(snap4.state_byte, b"spi-pending-4");

  // 2. After slot 4 is persisted, stale compact_through(2) is also rejected & snapshot untouched.
  let stale_after_persist = d1.compact_through(SpiSlot(2), b"spi-stale-after").await;
  assert!(matches!(
    stale_after_persist,
    Err(DriverErr::InvalidInput(_))
  ));
  assert_eq!(w1.last_snapshot().unwrap(), snap4);

  // 3. Restart covers 0..=4 and slot 5 commits and applies once.
  drop(d1);
  Rc::try_unwrap(w1).ok().unwrap().shutdown().await;
  let mut d1_restarted =
    SpiConsensusDriver::new(start_mem_node(NodeId(1), &members, logs[0].reboot()).await);
  let mut sm = SpiStateMachine::default();
  sm.apply(d1_restarted.drain_events());
  assert_eq!(sm.snap, Some((4, b"spi-pending-4".to_vec())));
  assert!(sm.applied.is_empty());

  d1_restarted
    .inner()
    .try_set_peer_addr(NodeId(2), addrs[1])
    .unwrap();
  d1_restarted
    .inner()
    .try_set_peer_addr(NodeId(3), addrs[2])
    .unwrap();
  w2.try_set_peer_addr(NodeId(1), d1_restarted.inner().local_addr())
    .unwrap();
  w3.try_set_peer_addr(NodeId(1), d1_restarted.inner().local_addr())
    .unwrap();
  d1_restarted.propose(b"spi-if12-5").await.unwrap();
  let deadline = Instant::now() + Duration::from_secs(5);
  while d1_restarted.committed_slot() < Some(SpiSlot(5)) {
    assert!(Instant::now() < deadline);
    sleep(Duration::from_millis(10)).await;
  }
  sm.apply(d1_restarted.drain_events());
  assert_eq!(sm.applied.keys().copied().collect::<Vec<_>>(), vec![5]);
  assert_eq!(sm.applied.get(&5), Some(&b"spi-if12-5".to_vec()));
  d1_restarted.into_inner().shutdown().await;

  // 4. Corrupt checkpoint with snap.through_slot < meta.snap_through fails open.
  let mut bad_records = WitnessDriver::open(cluster_cfg(NodeId(1), &members), logs[0].reboot(), 1)
    .await
    .unwrap()
    .replica()
    .export_checkpoint(Some(quepaxa_io::Snapshot::new(
      Slot(2),
      b"mismatched-2".to_vec(),
    )));
  for rec in &mut bad_records {
    if let PersistRecord::Meta { snap_through, .. } = rec {
      *snap_through = Some(Slot(4));
    }
  }
  let mut bad_log = CrashableMemLog::new();
  bad_log.replace_checkpoint(&bad_records).await.unwrap();
  let bad_open = WitnessDriver::open(cluster_cfg(NodeId(1), &members), bad_log.reboot(), 2).await;
  assert!(matches!(
    bad_open,
    Err(ConsensusDriverErr::Consensus(
      quepaxa_io::ConsensusErr::SnapshotMetaMismatch { .. }
    ))
  ));

  w2.shutdown().await;
  w3.shutdown().await;
}

#[test]
fn if50_timer_and_backoff_do_not_leak_shutdown_waiters() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(async {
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

    // Unexpired long timers also terminate immediately on shutdown with zero waiters left.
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
  });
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
  for (i, h) in handles {
    let res = h.await;
    if i % 2 == 1 {
      assert!(
        res.unwrap().is_ok(),
        "non-cancelled proposal {i} must reach terminal Ok"
      );
    }
  }
  let after = node.stats();
  assert_eq!(after.leased_persist_permits, 0);
  assert_eq!(after.pending_persist_jobs, 0);
  assert_eq!(after.pending_persist_waiters, 0);

  // Persist failure followed by shutdown also leaves zero residual permits.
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

  // Commit slots 0..=1 and let learner 4 catch up to 1, then isolate 4 while slot 2 commits.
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

  // Start auto-reconfig while 4 lags at slot 1, then hold the single persist permit with checkpoint.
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

  // Unblock 4 so 4 catches up to slot 2 and delivers qualifying Heartbeat to 1 while checkpoint holds permit.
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

  // Resume checkpoint -> auto-reconfig proceeds and completes handoff within budget=1.
  log1.resume_persist();
  ckpt_task.await.unwrap().unwrap();
  let dl = Instant::now() + Duration::from_secs(5);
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
