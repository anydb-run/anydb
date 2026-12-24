//! Embedded consensus witness host, IF51 learner reconfiguration control, and cross-core relay (`P03` + `IF51` + `IF87`).

#[cfg(feature = "role-consensus")]
use core::{cell::{Cell, RefCell}, time::Duration};
use std::net::SocketAddr;
#[cfg(feature = "role-consensus")]
use std::{
  mem,
  net::{IpAddr, Ipv4Addr, Ipv6Addr},
  rc::Rc,
};

#[cfg(feature = "role-consensus")]
use anydb_net::Shutdown;
use anydb_spi_type::NodeId as SpiNodeId;
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
#[cfg(feature = "role-consensus")]
use hio_chan::CloseHandle;

#[cfg(feature = "role-consensus")]
use {
  anydb_cluster_consensus::{
    DriverErr, HioFsDurableLog, WitnessDriver, WitnessNetCfg, WitnessNode,
  },
  anydb_spi_cluster::{
    ConsensusDriver, ConsensusEvent, DriverErr as SpiDriverErr, DriverResult as SpiDriverResult,
    ProposalTicket, Slot as SpiSlot, ValueKey as SpiValueKey,
  },
  hio::{Either, PlatDriver, current_net_core, select, time::sleep, try_spawn_local_in},
  hio_quic_plain::PlainEndpoint,
  quepaxa_io::{ConsensusCfg, ConsensusErr, Slot},
};

#[cfg(feature = "role-consensus")]
use super::{
  node::{now_ms, plain_cfg, service_peer_addr},
  sched::BACKGROUND_GROUP,
};
#[cfg(feature = "role-consensus")]
use super::bootstrap::ListenerHandle;
#[cfg(feature = "role-consensus")]
use crate::config::DaemonCfg;
use crate::error::{Error, Result};
#[cfg(feature = "role-consensus")]
use crate::role::ResolvedRoles;

/// Live witness membership and endpoint status exposed over admin HTTP (`IF51`).
#[derive(Debug, Clone, serde::Serialize)]
pub struct WitnessStatus {
  /// Local witness node identifier.
  pub self_id: u64,
  /// Bound local UDP witness endpoint address.
  pub local_addr: String,
  /// Active voting member IDs in the committed configuration.
  pub member_li: Vec<u64>,
  /// All communication peer IDs (voters plus catch-up candidates).
  pub comm_peer_li: Vec<u64>,
  /// Whether this replica is fenced.
  pub fenced: bool,
  /// Highest contiguously committed slot, if any.
  pub committed_slot: Option<u64>,
}

/// Control request sent to the core-0 witness task (`IF51`).
pub enum WitnessCtrlCmd {
  /// Queries live voter & candidate state.
  Status {
    reply: MAsyncTx<mpmc::One<Result<WitnessStatus>>>,
  },
  /// Adds a catch-up candidate learner and configures its reachable UDP address.
  AddCandidate {
    peer_id: u32,
    addr: SocketAddr,
    reply: MAsyncTx<mpmc::One<Result<()>>>,
  },
  /// Updates a known peer address with explicit error reporting (`try_set_peer_addr`).
  TrySetPeerAddr {
    peer_id: u32,
    addr: SocketAddr,
    reply: MAsyncTx<mpmc::One<Result<()>>>,
  },
  /// Initiates catch-up-gated reconfiguration to `target_voters` (`IF51`).
  BeginReconfig {
    target_voters: Vec<u32>,
    candidate_addrs: Vec<(u32, SocketAddr)>,
    reply: MAsyncTx<mpmc::One<Result<()>>>,
  },
  /// Removes a non-voting catch-up candidate.
  RemoveCandidate {
    peer_id: u32,
    reply: MAsyncTx<mpmc::One<Result<()>>>,
  },
}

/// Sender handle forwarding witness reconfiguration commands to core 0.
pub type WitnessCtrlTx = MAsyncTx<mpmc::Ring<WitnessCtrlCmd>>;
/// Receiver handle serviced by core 0's witness host.
pub type WitnessCtrlRx = MAsyncRx<mpmc::Ring<WitnessCtrlCmd>>;

/// Builds the bounded witness control command channel (`IF51`).
#[must_use]
pub fn witness_ctrl_channel() -> (WitnessCtrlTx, WitnessCtrlRx) {
  mpmc::bounded_async(16)
}

/// Encodes a non-zero cluster-level [`SpiNodeId`] shared across witness, leases, and KV routing.
pub fn cluster_spi_node_id(node_id: u32) -> Result<SpiNodeId> {
  if node_id == 0 {
    return Err(Error::Invalid(String::from("cluster node_id must be non-zero")));
  }
  Ok(SpiNodeId::new(u64::from(node_id)))
}

/// Encodes a non-zero [`memento_hash::NodeId`] for witness consensus.
#[cfg(feature = "role-consensus")]
pub fn cluster_memento_node_id(node_id: u32) -> Result<memento_hash::NodeId> {
  if node_id == 0 {
    return Err(Error::Invalid(String::from("cluster node_id must be non-zero")));
  }
  Ok(memento_hash::NodeId(u64::from(node_id)))
}

/// Internal relay request from a KV worker core to core 0's single `!Send` [`WitnessNode`].
#[cfg(feature = "role-consensus")]
pub enum WitnessRelayCmd {
  Propose {
    payload: Vec<u8>,
    reply: MAsyncTx<mpmc::One<SpiDriverResult<ProposalTicket>>>,
  },
  CompactThrough {
    through: SpiSlot,
    state_byte: Vec<u8>,
    reply: MAsyncTx<mpmc::One<SpiDriverResult<()>>>,
  },
  Fence,
}

/// Event/state sync packet broadcast from core 0's [`WitnessNode`] to worker proxies.
#[cfg(feature = "role-consensus")]
#[derive(Clone)]
pub enum WitnessRelaySync {
  Event(ConsensusEvent),
  State {
    committed_slot: Option<SpiSlot>,
    fenced: bool,
  },
}

/// Cross-core consensus relay hub created before spawning worker runtimes (`IF87`).
#[derive(Clone)]
pub struct WitnessRelayMesh {
  #[cfg(feature = "role-consensus")]
  pub(super) req_tx: MAsyncTx<mpmc::Ring<WitnessRelayCmd>>,
  #[cfg(feature = "role-consensus")]
  pub(super) req_rx: MAsyncRx<mpmc::Ring<WitnessRelayCmd>>,
  #[cfg(feature = "role-consensus")]
  pub(super) event_tx_li: Vec<MAsyncTx<mpmc::Ring<WitnessRelaySync>>>,
  #[cfg(feature = "role-consensus")]
  pub(super) event_rx_li: Vec<MAsyncRx<mpmc::Ring<WitnessRelaySync>>>,
  pub(super) ctrl_tx: WitnessCtrlTx,
  #[cfg(feature = "role-consensus")]
  pub(super) ctrl_rx: WitnessCtrlRx,
  #[cfg(feature = "role-consensus")]
  pub(super) stopped_tx_slot: MAsyncRx<mpmc::One<CloseHandle<mpmc::Null>>>,
  #[cfg(feature = "role-consensus")]
  pub(super) stopped_rx: MAsyncRx<mpmc::Null>,
}

impl WitnessRelayMesh {
  /// Pre-allocates bounded consensus relay & control mailboxes for `core_cnt` cores.
  #[must_use]
  pub fn new(core_cnt: usize) -> Self {
    let count = core_cnt.max(1);
    #[cfg(feature = "role-consensus")]
    let (req_tx, req_rx) = mpmc::bounded_async(128);
    #[cfg(feature = "role-consensus")]
    let (event_tx_li, event_rx_li) = {
      let mut txs = Vec::with_capacity(count);
      let mut rxs = Vec::with_capacity(count);
      for _ in 0..count {
        let (tx, rx) = mpmc::bounded_async(2048);
        txs.push(tx);
        rxs.push(rx);
      }
      (txs, rxs)
    };
    #[cfg(not(feature = "role-consensus"))]
    let _ = count;
    let (ctrl_tx, _ctrl_rx) = witness_ctrl_channel();
    #[cfg(feature = "role-consensus")]
    let (stopped_tx_slot, stopped_rx) = {
      let (stx, srx) = mpmc::null_async();
      let (slot_tx, slot_rx) = mpmc::one_async();
      let _ = slot_tx.try_send(stx);
      (slot_rx, srx)
    };
    Self {
      #[cfg(feature = "role-consensus")]
      req_tx,
      #[cfg(feature = "role-consensus")]
      req_rx,
      #[cfg(feature = "role-consensus")]
      event_tx_li,
      #[cfg(feature = "role-consensus")]
      event_rx_li,
      ctrl_tx,
      #[cfg(feature = "role-consensus")]
      ctrl_rx: _ctrl_rx,
      #[cfg(feature = "role-consensus")]
      stopped_tx_slot,
      #[cfg(feature = "role-consensus")]
      stopped_rx,
    }
  }

  /// Returns the control channel sender for wiring into [`crate::admin::http::AdminState`].
  #[must_use]
  pub fn ctrl_tx(&self) -> WitnessCtrlTx {
    self.ctrl_tx.clone()
  }

  /// Builds a per-core [`CoreWitnessProxy`] (`ConsensusDriver`) for `core_idx`.
  #[cfg(feature = "role-consensus")]
  #[must_use]
  pub fn core_proxy(&self, core_idx: usize) -> Option<CoreWitnessProxy> {
    let event_rx = self.event_rx_li.get(core_idx)?.clone();
    Some(CoreWitnessProxy {
      req_tx: self.req_tx.clone(),
      event_rx,
      stopped_rx: self.stopped_rx.clone(),
      pending_events: RefCell::new(Vec::new()),
      committed_slot: Cell::new(None),
      fenced: Cell::new(false),
    })
  }
}

/// Per-core `anydb_spi_cluster::ConsensusDriver` client relaying proposals through core 0's `WitnessNode`.
#[cfg(feature = "role-consensus")]
pub struct CoreWitnessProxy {
  req_tx: MAsyncTx<mpmc::Ring<WitnessRelayCmd>>,
  event_rx: MAsyncRx<mpmc::Ring<WitnessRelaySync>>,
  stopped_rx: MAsyncRx<mpmc::Null>,
  pending_events: RefCell<Vec<ConsensusEvent>>,
  committed_slot: Cell<Option<SpiSlot>>,
  fenced: Cell<bool>,
}

#[cfg(feature = "role-consensus")]
impl CoreWitnessProxy {
  fn sync_rx(&self) {
    while let Ok(pkt) = self.event_rx.try_recv() {
      match pkt {
        WitnessRelaySync::State { committed_slot, fenced } => {
          if let Some(slot) = committed_slot {
            let prev = self.committed_slot.get();
            if prev.is_none_or(|p| slot.0 > p.0) {
              self.committed_slot.set(Some(slot));
            }
          }
          if fenced {
            self.fenced.set(true);
          }
        }
        WitnessRelaySync::Event(ev) => {
          match &ev {
            ConsensusEvent::Commit(entry) => {
              let prev = self.committed_slot.get();
              if prev.is_none_or(|p| entry.slot.0 > p.0) {
                self.committed_slot.set(Some(entry.slot));
              }
            }
            ConsensusEvent::ConfigChanged { slot } => {
              let prev = self.committed_slot.get();
              if prev.is_none_or(|p| slot.0 > p.0) {
                self.committed_slot.set(Some(*slot));
              }
            }
            ConsensusEvent::Snapshot { through, .. } => {
              let prev = self.committed_slot.get();
              if prev.is_none_or(|p| through.0 > p.0) {
                self.committed_slot.set(Some(*through));
              }
            }
            _ => {}
          }
          self.pending_events.borrow_mut().push(ev);
        }
      }
    }
  }
}

#[cfg(feature = "role-consensus")]
impl CoreWitnessProxy {
  async fn call_relay<T: Send>(
    &self,
    cmd: WitnessRelayCmd,
    reply_rx: MAsyncRx<mpmc::One<SpiDriverResult<T>>>,
  ) -> SpiDriverResult<T> {
    if !matches!(select(self.stopped_rx.recv(), self.req_tx.send(cmd)).await, Either::Right(Ok(()))) {
      self.fenced.set(true);
      return Err(SpiDriverErr::Fenced);
    }
    let res = match select(self.stopped_rx.recv(), reply_rx.recv()).await {
      Either::Right(Ok(res)) => res,
      Either::Left(_) | Either::Right(Err(_)) => {
        self.fenced.set(true);
        return Err(SpiDriverErr::Fenced);
      }
    };
    if matches!(res, Err(SpiDriverErr::Fenced)) {
      self.fenced.set(true);
    }
    res
  }
}

#[cfg(feature = "role-consensus")]
impl ConsensusDriver for CoreWitnessProxy {
  async fn propose(&mut self, payload: &[u8]) -> SpiDriverResult<ProposalTicket> {
    let (reply_tx, reply_rx) = mpmc::one_async();
    self
      .call_relay(
        WitnessRelayCmd::Propose { payload: payload.to_vec(), reply: reply_tx },
        reply_rx,
      )
      .await
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    self.sync_rx();
    mem::take(&mut *self.pending_events.borrow_mut())
  }

  fn committed_slot(&self) -> Option<SpiSlot> {
    self.sync_rx();
    self.committed_slot.get()
  }

  async fn compact_through(&mut self, through: SpiSlot, state_byte: &[u8]) -> SpiDriverResult<()> {
    let (reply_tx, reply_rx) = mpmc::one_async();
    self
      .call_relay(
        WitnessRelayCmd::CompactThrough {
          through,
          state_byte: state_byte.to_vec(),
          reply: reply_tx,
        },
        reply_rx,
      )
      .await
  }

  fn fence(&mut self) {
    self.fenced.set(true);
    let _ = self.req_tx.try_send(WitnessRelayCmd::Fence);
  }

  fn is_fenced(&self) -> bool {
    self.sync_rx();
    self.fenced.get()
  }
}

#[cfg(feature = "role-consensus")]
fn map_driver_err(err: DriverErr) -> SpiDriverErr {
  match err {
    DriverErr::Io(msg) => SpiDriverErr::Io(msg),
    DriverErr::Codec(msg) | DriverErr::InvalidState(msg) | DriverErr::Rpc(msg) => {
      SpiDriverErr::Internal(msg)
    }
    DriverErr::CorruptRecord(_) | DriverErr::CorruptSnapshot => SpiDriverErr::TornLog { offset: 0 },
    DriverErr::Consensus(ConsensusErr::Fenced) | DriverErr::Closed => SpiDriverErr::Fenced,
    DriverErr::Consensus(ConsensusErr::CorruptSnapshot)
    | DriverErr::Consensus(ConsensusErr::SnapshotMetaMismatch { .. }) => {
      SpiDriverErr::TornLog { offset: 0 }
    }
    DriverErr::Consensus(ConsensusErr::UncommittedCompact { .. })
    | DriverErr::Consensus(ConsensusErr::PayloadTooLarge { .. })
    | DriverErr::Consensus(ConsensusErr::StaleSnapshot { .. }) => {
      SpiDriverErr::InvalidInput(err.to_string().into())
    }
    DriverErr::Consensus(other) => SpiDriverErr::Internal(other.to_string().into()),
    DriverErr::NoSnapshot => SpiDriverErr::NotFound("no covering snapshot".into()),
    DriverErr::SnapshotBudgetExceeded => {
      SpiDriverErr::Internal("snapshot chunk exceeds byte budget".into())
    }
  }
}

#[cfg(feature = "role-consensus")]
fn sync_witness_state(
  witness: &WitnessNode<PlatDriver, HioFsDurableLog<PlatDriver>>,
  relay: &WitnessRelayMesh,
) {
  let state = WitnessRelaySync::State {
    committed_slot: witness.committed_slot().map(|s| SpiSlot(s.0)),
    fenced: witness.is_fenced(),
  };
  let events = witness.drain_events();
  for tx in &relay.event_tx_li {
    for ev in &events {
      let _ = tx.try_send(WitnessRelaySync::Event(ev.clone()));
    }
    let _ = tx.try_send(state.clone());
  }
}

#[cfg(feature = "role-consensus")]
async fn exec_witness_ctrl(
  witness: &WitnessNode<PlatDriver, HioFsDurableLog<PlatDriver>>,
  cmd: WitnessCtrlCmd,
) {
  match cmd {
    WitnessCtrlCmd::Status { reply } => {
      let st = WitnessStatus {
        self_id: witness.self_id().0,
        local_addr: witness.local_addr().to_string(),
        member_li: witness.member_li().into_iter().map(|n| n.0).collect(),
        comm_peer_li: witness.comm_peer_li().into_iter().map(|n| n.0).collect(),
        fenced: witness.is_fenced(),
        committed_slot: witness.committed_slot().map(|s| s.0),
      };
      let _ = reply.try_send(Ok(st));
    }
    WitnessCtrlCmd::AddCandidate { peer_id, addr, reply } => {
      let res = cluster_memento_node_id(peer_id).and_then(|mid| {
        witness
          .add_candidate(mid, addr)
          .map_err(|err| Error::Server(format!("witness add_candidate `{peer_id}` failed: {err}")))
      });
      let _ = reply.try_send(res);
    }
    WitnessCtrlCmd::TrySetPeerAddr { peer_id, addr, reply } => {
      let res = cluster_memento_node_id(peer_id).and_then(|mid| {
        witness
          .try_set_peer_addr(mid, addr)
          .map_err(|err| Error::Server(format!("witness try_set_peer_addr `{peer_id}` failed: {err}")))
      });
      let _ = reply.try_send(res);
    }
    WitnessCtrlCmd::BeginReconfig { target_voters, candidate_addrs, reply } => {
      let res = (|| -> Result<_> {
        let voters = target_voters
          .into_iter()
          .map(cluster_memento_node_id)
          .collect::<Result<Vec<_>>>()?;
        let cands = candidate_addrs
          .into_iter()
          .map(|(id, addr)| cluster_memento_node_id(id).map(|mid| (mid, addr)))
          .collect::<Result<Vec<_>>>()?;
        Ok((voters, cands))
      })();
      let outcome = match res {
        Ok((voters, cands)) => witness
          .begin_reconfig(voters, cands)
          .await
          .map_err(|err| Error::Server(format!("witness begin_reconfig failed: {err}"))),
        Err(err) => Err(err),
      };
      let _ = reply.try_send(outcome);
    }
    WitnessCtrlCmd::RemoveCandidate { peer_id, reply } => {
      let res = cluster_memento_node_id(peer_id).and_then(|mid| {
        witness
          .remove_candidate(mid)
          .map_err(|err| Error::Server(format!("witness remove_candidate `{peer_id}` failed: {err}")))
      });
      let _ = reply.try_send(res);
    }
  }
}

#[cfg(feature = "role-consensus")]
fn ephemeral_client_addr(listen_addr: SocketAddr) -> SocketAddr {
  if listen_addr.is_ipv6() {
    SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0)
  } else {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)
  }
}

#[cfg(feature = "role-consensus")]
async fn start_witness_node(
  cfg: &DaemonCfg,
  node_id: u32,
  core_idx: usize,
  listen_addr: SocketAddr,
  learner_mode: bool,
  peer_li: &[(u32, SocketAddr)],
) -> Result<Rc<WitnessNode<PlatDriver, HioFsDurableLog<PlatDriver>>>> {
  let base_dir = cfg
    .engine
    .data_dir
    .as_ref()
    .ok_or_else(|| Error::Invalid(String::from("role-consensus requires data_dir")))?;
  let witness_dir = base_dir.join(format!("witness-node-{node_id}"));
  let driver = hio::current_driver().clone();
  let log = HioFsDurableLog::open(driver, witness_dir)
    .await
    .map_err(|err| Error::Server(format!("witness log open failed: {err}")))?;
  let self_id = cluster_memento_node_id(node_id)?;
  let mut member_li = if learner_mode { Vec::new() } else { vec![self_id] };
  for &(peer_id, _) in peer_li {
    let mid = cluster_memento_node_id(peer_id)?;
    if (!learner_mode || mid != self_id) && !member_li.contains(&mid) {
      member_li.push(mid);
    }
  }
  if learner_mode && member_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "consensus_learner requires at least one initial voter in consensus_peer_li",
    )));
  }
  let cons_cfg = ConsensusCfg {
    self_id,
    member_li,
    retransmit_tick: 4,
    heartbeat_tick: 2,
    max_payload_byte: 64 * 1024,
  };
  let driver = if learner_mode {
    WitnessDriver::open_learner(cons_cfg, log, now_ms()).await
  } else {
    WitnessDriver::open(cons_cfg, log, now_ms()).await
  }
  .map_err(|err| Error::Server(format!("witness driver open failed: {err}")))?;
  let server_ep = PlainEndpoint::bind(current_net_core(), listen_addr, plain_cfg(core_idx))
    .map_err(|err| Error::Server(format!("witness bind `{listen_addr}` failed: {err}")))?;
  let client_ep = PlainEndpoint::bind(current_net_core(), ephemeral_client_addr(listen_addr), plain_cfg(core_idx))
    .map_err(|err| Error::Server(format!("witness client ep bind failed: {err}")))?;
  let witness = Rc::new(
    WitnessNode::start(driver, server_ep, client_ep, WitnessNetCfg::default())
      .map_err(|err| Error::Server(format!("witness node start failed: {err}")))?,
  );
  let comm_peers = witness.comm_peer_li();
  for &(peer_id, addr) in peer_li {
    if peer_id != node_id {
      let mid = cluster_memento_node_id(peer_id)?;
      if comm_peers.contains(&mid) {
        witness
          .try_set_peer_addr(mid, addr)
          .map_err(|err| Error::Server(format!("witness try_set_peer_addr `{peer_id}` failed: {err}")))?;
      }
    }
  }
  Ok(witness)
}

#[cfg(feature = "role-consensus")]
fn spawn_witness_loops(
  witness: Rc<WitnessNode<PlatDriver, HioFsDurableLog<PlatDriver>>>,
  relay: Option<WitnessRelayMesh>,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  if let Some(relay_mesh) = relay {
    sync_witness_state(&witness, &relay_mesh);
    let relay_stop = stop.clone();
    let relay_witness = Rc::clone(&witness);
    let ctrl_rx = relay_mesh.ctrl_rx.clone();
    let stopped_tx = relay_mesh.stopped_tx_slot.try_recv().ok();
    try_spawn_local_in(BACKGROUND_GROUP, async move {
      let _stop_guard = stopped_tx;
      loop {
        match select(
          relay_stop.wait(),
          select(relay_mesh.req_rx.recv(), sleep(Duration::from_millis(2))),
        )
        .await
        {
          Either::Left(()) => break,
          Either::Right(Either::Left(Ok(WitnessRelayCmd::Propose { payload, reply }))) => {
            let res = match relay_witness.propose(payload).await {
              Ok((key, slot)) => Ok(ProposalTicket {
                key: SpiValueKey { origin: SpiNodeId(key.origin.0), seq: key.seq },
                slot: SpiSlot(slot.0),
              }),
              Err(err) => Err(map_driver_err(err)),
            };
            sync_witness_state(&relay_witness, &relay_mesh);
            let _ = reply.try_send(res);
          }
          Either::Right(Either::Left(Ok(WitnessRelayCmd::CompactThrough {
            through,
            state_byte,
            reply,
          }))) => {
            let res = relay_witness
              .compact_through(Slot(through.0), state_byte)
              .await
              .map(|_| ())
              .map_err(map_driver_err);
            sync_witness_state(&relay_witness, &relay_mesh);
            let _ = reply.try_send(res);
          }
          Either::Right(Either::Left(Ok(WitnessRelayCmd::Fence))) => {
            relay_witness.fence();
            sync_witness_state(&relay_witness, &relay_mesh);
          }
          Either::Right(Either::Left(Err(_))) => break,
          Either::Right(Either::Right(())) => sync_witness_state(&relay_witness, &relay_mesh),
        }
      }
      drop(_stop_guard);
      while let Ok(cmd) = relay_mesh.req_rx.try_recv() {
        drop(cmd);
      }
    })
    .map_err(|err| Error::Server(format!("failed to spawn witness relay loop: {err}")))?;

    let ctrl_stop = stop.clone();
    let ctrl_witness = Rc::clone(&witness);
    try_spawn_local_in(BACKGROUND_GROUP, async move {
      loop {
        match select(ctrl_stop.wait(), ctrl_rx.recv()).await {
          Either::Left(()) | Either::Right(Err(_)) => break,
          Either::Right(Ok(cmd)) => {
            let w = Rc::clone(&ctrl_witness);
            exec_witness_ctrl(&w, cmd).await;
          }
        }
      }
      while let Ok(cmd) = ctrl_rx.try_recv() {
        drop(cmd);
      }
    })
    .map_err(|err| Error::Server(format!("failed to spawn witness control loop: {err}")))?;
  }

  let task_stop = stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    task_stop.wait().await;
    witness.shutdown().await;
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn witness lifecycle loop: {err}")))
}

/// Starts embedded witness consensus (`quepaxa_io::Replica` via `WitnessNode`) on `core_idx == 0`.
#[cfg(feature = "role-consensus")]
pub async fn boot_node_witness(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  node_id: u32,
  core_idx: usize,
  stop: &Shutdown,
) -> Result<Option<ListenerHandle>> {
  boot_node_witness_with_relay(cfg, roles, node_id, core_idx, None, stop).await
}

/// Starts embedded witness consensus wired to `relay` (`IF51` + `IF87`) on `core_idx == 0`.
#[cfg(feature = "role-consensus")]
pub async fn boot_node_witness_with_relay(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  node_id: u32,
  core_idx: usize,
  relay: Option<WitnessRelayMesh>,
  stop: &Shutdown,
) -> Result<Option<ListenerHandle>> {
  if core_idx != 0 {
    return Ok(None);
  }
  if roles.consensus {
    let peer_base = cfg
      .node
      .peer_listen
      .ok_or_else(|| Error::Invalid(String::from("role-consensus requires peer_listen")))?;
    let listen_addr = service_peer_addr(peer_base, 2);
    let witness = start_witness_node(
      cfg,
      node_id,
      core_idx,
      listen_addr,
      cfg.node.consensus_learner,
      &cfg.node.consensus_peer_li,
    )
    .await?;
    return Ok(Some(spawn_witness_loops(witness, relay, stop)?));
  }
  if roles.kv && relay.is_some() {
    if !cfg.node.consensus_peer_li.is_empty() {
      return Err(Error::Invalid(String::from(
        "role-kv with external consensus_peer_li requires role-consensus enabled on witness participant",
      )));
    }
    let listen_addr: SocketAddr = "127.0.0.1:0"
      .parse()
      .map_err(|_| Error::Invalid(String::from("invalid local witness addr")))?;
    let witness = start_witness_node(cfg, node_id, core_idx, listen_addr, false, &[]).await?;
    return Ok(Some(spawn_witness_loops(witness, relay, stop)?));
  }
  Ok(None)
}
