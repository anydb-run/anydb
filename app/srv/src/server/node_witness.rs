//! Embedded consensus witness host, authoritative core-0 lease/topo state machine, and `SVC_LEASE` RPC (`P03` + `IF51` + `IF145`).

#[cfg(feature = "role-consensus")]
use core::{cell::RefCell, future::Future, hash::BuildHasher, pin::Pin};
use std::net::SocketAddr;
#[cfg(feature = "role-consensus")]
use std::{
  cell::Cell,
  net::{IpAddr, Ipv4Addr, Ipv6Addr},
  rc::Rc,
  thread,
};

#[cfg(feature = "role-consensus")]
pub(super) use anydb_cluster_consensus::lease_sm::host::WitnessLeaseOp;
#[cfg(feature = "role-consensus")]
use anydb_net::Shutdown;
use anydb_spi_type::NodeId as SpiNodeId;
#[cfg(feature = "role-consensus")]
use hio_chan::CloseHandle;
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
#[cfg(feature = "role-consensus")]
use {
  anydb_cluster_consensus::{
    HioFsDurableLog, WitnessDriver, WitnessExtHandler, WitnessNetCfg, WitnessNode,
    lease_sm::{
      host::{TAG_TOPO, WitnessLeaseHost, WitnessTopoSink, decode_lease_op},
      rpc::{LeaseRpcResp, SVC_LEASE, WireLeaseErr},
    },
  },
  anydb_spi_cluster::{
    DriverErr as SpiDriverErr, DriverResult as SpiDriverResult, DropReason, ProposalTicket,
    Slot as SpiSlot, ValueKey as SpiValueKey,
  },
  hio::{Either, PlatDriver, current_net_core, select, try_spawn_local_in},
  hio_quic_plain::{PlainEndpoint, PlainStream},
  hio_rpc::{CallCtx, MsgKind, RpcFrame, RpcResult, encode_msg, send_err, write_frame},
  hio_sync::AbortSource,
  ihash::{HashMap, HashMapExt},
  quepaxa_io::ConsensusCfg,
};

#[cfg(feature = "role-consensus")]
use super::{
  bootstrap::ListenerHandle,
  node::{now_ms, plain_cfg, service_peer_addr},
  sched::BACKGROUND_GROUP,
};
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
    return Err(Error::Invalid(String::from(
      "cluster node_id must be non-zero",
    )));
  }
  Ok(SpiNodeId::new(u64::from(node_id)))
}

/// Encodes a non-zero [`memento_hash::NodeId`] for witness consensus.
#[cfg(feature = "role-consensus")]
pub fn cluster_memento_node_id(node_id: u32) -> Result<memento_hash::NodeId> {
  if node_id == 0 {
    return Err(Error::Invalid(String::from(
      "cluster node_id must be non-zero",
    )));
  }
  Ok(memento_hash::NodeId(u64::from(node_id)))
}

/// Topology event stream pushed synchronously from core 0's single [`WitnessNode`] consumer to `node_topo`.
#[cfg(feature = "role-consensus")]
pub(super) enum WitnessTopoSync {
  Commit {
    slot: SpiSlot,
    payload: Vec<u8>,
  },
  ConfigChanged {
    slot: SpiSlot,
  },
  Snapshot {
    through: SpiSlot,
    state_byte: Vec<u8>,
  },
  State {
    committed_slot: Option<SpiSlot>,
    fenced: bool,
  },
  ProposalDropped {
    key: SpiValueKey,
    reason: DropReason,
  },
}

#[cfg(feature = "role-consensus")]
type TopoProposeReq = (
  Vec<u8>,
  MAsyncTx<mpmc::One<SpiDriverResult<ProposalTicket>>>,
);
#[cfg(feature = "role-consensus")]
type LeaseOpReq = (WitnessLeaseOp, MAsyncTx<mpmc::One<LeaseRpcResp>>);
#[cfg(feature = "role-consensus")]
type DynWitnessExt = Rc<dyn WitnessExtHandler<PlatDriver>>;
#[cfg(feature = "role-consensus")]
type TopoSnapFn = Rc<dyn Fn() -> Vec<u8> + 'static>;
#[cfg(feature = "role-consensus")]
type TopoApplyFn = Rc<dyn Fn(WitnessTopoSync) + 'static>;
#[cfg(feature = "role-consensus")]
type TopoHandlerTuple = (DynWitnessExt, TopoSnapFn, TopoApplyFn);

#[cfg(feature = "role-consensus")]
thread_local! {
  static RELAY_SEQ: Cell<u64> = const { Cell::new(1) };
  static TOPO_HANDLER_MAP: RefCell<HashMap<u64, TopoHandlerTuple>> = RefCell::new(HashMap::new());
}

#[cfg(feature = "role-consensus")]
fn alloc_relay_id() -> u64 {
  let seq = RELAY_SEQ.with(|c| {
    let cur = c.get();
    c.set(cur.wrapping_add(1).max(1));
    cur
  });
  ihash::IBuildHasher::default().hash_one((thread::current().id(), seq))
}

/// Cross-core consensus relay hub created before spawning worker runtimes (`IF87` + `IF143` + `IF145`).
#[derive(Clone)]
pub struct WitnessRelayMesh {
  #[cfg(feature = "role-consensus")]
  id: u64,
  #[cfg(feature = "role-consensus")]
  topo_req_tx: MAsyncTx<mpmc::Ring<TopoProposeReq>>,
  #[cfg(feature = "role-consensus")]
  topo_req_rx: MAsyncRx<mpmc::Ring<TopoProposeReq>>,
  #[cfg(feature = "role-consensus")]
  lease_req_tx: MAsyncTx<mpmc::Ring<LeaseOpReq>>,
  #[cfg(feature = "role-consensus")]
  lease_req_rx: MAsyncRx<mpmc::Ring<LeaseOpReq>>,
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
    let _ = core_cnt.max(1);
    #[cfg(feature = "role-consensus")]
    let id = alloc_relay_id();
    #[cfg(feature = "role-consensus")]
    let (topo_req_tx, topo_req_rx) = mpmc::bounded_async(128);
    #[cfg(feature = "role-consensus")]
    let (lease_req_tx, lease_req_rx) = mpmc::bounded_async(256);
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
      id,
      #[cfg(feature = "role-consensus")]
      topo_req_tx,
      #[cfg(feature = "role-consensus")]
      topo_req_rx,
      #[cfg(feature = "role-consensus")]
      lease_req_tx,
      #[cfg(feature = "role-consensus")]
      lease_req_rx,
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

  /// Proposes an opaque topology payload tagged with `TAG_TOPO` (`IF143`).
  #[cfg(feature = "role-consensus")]
  pub(super) async fn propose_topo(
    &self,
    topo_payload: Vec<u8>,
  ) -> SpiDriverResult<ProposalTicket> {
    let (reply_tx, reply_rx) = mpmc::one_async();
    if !matches!(
      select(
        self.stopped_rx.recv(),
        self.topo_req_tx.send((topo_payload, reply_tx))
      )
      .await,
      Either::Right(Ok(()))
    ) {
      return Err(SpiDriverErr::Fenced);
    }
    match select(self.stopped_rx.recv(), reply_rx.recv()).await {
      Either::Right(Ok(res)) => res,
      Either::Left(_) | Either::Right(Err(_)) => Err(SpiDriverErr::Fenced),
    }
  }

  /// Registers core-0 topology RPC handler, snapshot serializer, and synchronous apply sink (`IF143`).
  #[cfg(feature = "role-consensus")]
  pub(super) fn register_topo_handlers(
    &self,
    rpc: Rc<dyn WitnessExtHandler<PlatDriver>>,
    snapshot_fn: Rc<dyn Fn() -> Vec<u8>>,
    apply_fn: Rc<dyn Fn(WitnessTopoSync)>,
  ) {
    TOPO_HANDLER_MAP.with(|map| {
      map
        .borrow_mut()
        .insert(self.id, (rpc, snapshot_fn, apply_fn));
    });
  }

  /// Executes a lease operation against core 0's authoritative [`LeaseStateMachine`].
  #[cfg(feature = "role-consensus")]
  pub(super) async fn call_lease(&self, op: WitnessLeaseOp) -> LeaseRpcResp {
    let (reply_tx, reply_rx) = mpmc::one_async();
    if !matches!(
      select(
        self.stopped_rx.recv(),
        self.lease_req_tx.send((op, reply_tx))
      )
      .await,
      Either::Right(Ok(()))
    ) {
      return LeaseRpcResp::Err(WireLeaseErr::NoQuorum);
    }
    match select(self.stopped_rx.recv(), reply_rx.recv()).await {
      Either::Right(Ok(resp)) => resp,
      Either::Left(_) | Either::Right(Err(_)) => LeaseRpcResp::Err(WireLeaseErr::NoQuorum),
    }
  }
}

#[cfg(feature = "role-consensus")]
struct RelayTopoSink {
  apply_fn: Option<TopoApplyFn>,
}

#[cfg(feature = "role-consensus")]
impl WitnessTopoSink for RelayTopoSink {
  fn on_snapshot(&self, through: SpiSlot, state_byte: Vec<u8>) {
    if let Some(ref apply) = self.apply_fn {
      apply(WitnessTopoSync::Snapshot {
        through,
        state_byte,
      });
    }
  }
  fn on_config_changed(&self, slot: SpiSlot) {
    if let Some(ref apply) = self.apply_fn {
      apply(WitnessTopoSync::ConfigChanged { slot });
    }
  }
  fn on_commit(&self, slot: SpiSlot, payload: Vec<u8>) {
    if let Some(ref apply) = self.apply_fn {
      apply(WitnessTopoSync::Commit { slot, payload });
    }
  }
  fn on_state(&self, committed_slot: Option<SpiSlot>, fenced: bool) {
    if let Some(ref apply) = self.apply_fn {
      apply(WitnessTopoSync::State {
        committed_slot,
        fenced,
      });
    }
  }
  fn on_proposal_dropped(&self, key: SpiValueKey, reason: DropReason) {
    if let Some(ref apply) = self.apply_fn {
      apply(WitnessTopoSync::ProposalDropped { key, reason });
    }
  }
}

#[cfg(feature = "role-consensus")]
struct WitnessCoreExtHandler {
  lease_req_tx: MAsyncTx<mpmc::Ring<LeaseOpReq>>,
  stopped_rx: MAsyncRx<mpmc::Null>,
  topo_rpc: RefCell<Option<DynWitnessExt>>,
}

#[cfg(feature = "role-consensus")]
impl WitnessExtHandler<PlatDriver> for WitnessCoreExtHandler {
  fn handles(&self, service_id: u32) -> bool {
    service_id == SVC_LEASE
      || self
        .topo_rpc
        .borrow()
        .as_ref()
        .is_some_and(|h| h.handles(service_id))
  }

  fn handle<'a>(
    &'a self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> Pin<Box<dyn Future<Output = RpcResult<()>> + 'a>> {
    if first.service_id != SVC_LEASE {
      let topo = self.topo_rpc.borrow().clone();
      return Box::pin(async move {
        if let Some(h) = topo
          && h.handles(first.service_id)
        {
          return h.handle(ctx, first, stream).await;
        }
        send_err(
          &mut stream,
          first.service_id,
          first.method_id,
          404,
          "unknown service",
        )
        .await
      });
    }
    Box::pin(async move {
      let Some(op) = decode_lease_op(first.method_id, &first.payload)? else {
        return send_err(
          &mut stream,
          SVC_LEASE,
          first.method_id,
          404,
          "unknown lease method",
        )
        .await;
      };
      let (reply_tx, reply_rx) = mpmc::one_async();
      let sent = matches!(
        select(
          ctx.cancelled(),
          select(
            self.stopped_rx.recv(),
            self.lease_req_tx.send((op, reply_tx))
          )
        )
        .await,
        Either::Right(Either::Right(Ok(())))
      );
      let resp = if !sent {
        LeaseRpcResp::Err(WireLeaseErr::NoQuorum)
      } else {
        match select(
          ctx.cancelled(),
          select(self.stopped_rx.recv(), reply_rx.recv()),
        )
        .await
        {
          Either::Right(Either::Right(Ok(r))) => r,
          _ => LeaseRpcResp::Err(WireLeaseErr::NoQuorum),
        }
      };
      let payload = encode_msg(&resp)?;
      write_frame(
        &mut stream,
        &RpcFrame::new(MsgKind::RespOk, SVC_LEASE, first.method_id, payload),
        true,
      )
      .await
    })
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
    WitnessCtrlCmd::AddCandidate {
      peer_id,
      addr,
      reply,
    } => {
      let res = cluster_memento_node_id(peer_id).and_then(|mid| {
        witness
          .add_candidate(mid, addr)
          .map_err(|err| Error::Server(format!("witness add_candidate `{peer_id}` failed: {err}")))
      });
      let _ = reply.try_send(res);
    }
    WitnessCtrlCmd::TrySetPeerAddr {
      peer_id,
      addr,
      reply,
    } => {
      let res = cluster_memento_node_id(peer_id).and_then(|mid| {
        witness.try_set_peer_addr(mid, addr).map_err(|err| {
          Error::Server(format!(
            "witness try_set_peer_addr `{peer_id}` failed: {err}"
          ))
        })
      });
      let _ = reply.try_send(res);
    }
    WitnessCtrlCmd::BeginReconfig {
      target_voters,
      candidate_addrs,
      reply,
    } => {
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
        witness.remove_candidate(mid).map_err(|err| {
          Error::Server(format!(
            "witness remove_candidate `{peer_id}` failed: {err}"
          ))
        })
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
  let log = HioFsDurableLog::open(hio::current_driver().clone(), witness_dir)
    .await
    .map_err(|err| Error::Server(format!("witness log open failed: {err}")))?;
  let self_id = cluster_memento_node_id(node_id)?;
  let mut member_li = if learner_mode {
    Vec::new()
  } else {
    vec![self_id]
  };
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
  let client_ep = PlainEndpoint::bind(
    current_net_core(),
    ephemeral_client_addr(listen_addr),
    plain_cfg(core_idx),
  )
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
        witness.try_set_peer_addr(mid, addr).map_err(|err| {
          Error::Server(format!(
            "witness try_set_peer_addr `{peer_id}` failed: {err}"
          ))
        })?;
      }
    }
  }
  Ok(witness)
}

#[cfg(feature = "role-consensus")]
fn spawn_witness_loops(
  witness: Rc<WitnessNode<PlatDriver, HioFsDurableLog<PlatDriver>>>,
  relay_mesh: WitnessRelayMesh,
  ext_handler: Rc<WitnessCoreExtHandler>,
  topo_hooks: Option<(TopoSnapFn, TopoApplyFn)>,
  topo_handle: ListenerHandle,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  type Host = WitnessLeaseHost<PlatDriver, HioFsDurableLog<PlatDriver>, RelayTopoSink>;
  let (has_topo_snap, topo_snap_fn, apply_fn) = match topo_hooks {
    Some((sf, af)) => (true, Some(sf), Some(af)),
    None => (false, None, None),
  };
  let sink = RelayTopoSink { apply_fn };
  let host = Rc::new(RefCell::new(Host::new(Rc::clone(&witness), sink)));
  host.borrow_mut().drain_events();

  let event_notify = witness.event_notify();
  let (relay_stop, host_loop) = (stop.clone(), Rc::clone(&host));
  let stopped_tx = relay_mesh.stopped_tx_slot.try_recv().ok();
  let (relay_id, ext_clear, loop_witness) =
    (relay_mesh.id, Rc::clone(&ext_handler), Rc::clone(&witness));
  let snap_fn_for_compact = topo_snap_fn.unwrap_or_else(|| Rc::new(Vec::new));

  let event_handle = try_spawn_local_in(BACKGROUND_GROUP, async move {
    let _stop_guard = stopped_tx;
    let abort_src = AbortSource::new();
    let stop_tok = abort_src.token();
    loop {
      let next = select(
        relay_stop.wait(),
        select(
          event_notify.notified(),
          select(
            relay_mesh.topo_req_rx.recv(),
            relay_mesh.lease_req_rx.recv(),
          ),
        ),
      )
      .await;
      match next {
        Either::Left(()) => break,
        Either::Right(Either::Left(())) => {
          host_loop.borrow_mut().drain_events();
          let sf = Rc::clone(&snap_fn_for_compact);
          Host::maybe_compact(&host_loop, &stop_tok, has_topo_snap, move || sf());
        }
        Either::Right(Either::Right(Either::Left(Ok((topo_payload, reply))))) => {
          let (w, h, s, sf) = (
            Rc::clone(&loop_witness),
            Rc::clone(&host_loop),
            relay_stop.clone(),
            Rc::clone(&snap_fn_for_compact),
          );
          let sr = stop_tok.clone();
          let _ = try_spawn_local_in(BACKGROUND_GROUP, async move {
            let mut tagged = Vec::with_capacity(1 + topo_payload.len());
            tagged.push(TAG_TOPO);
            tagged.extend_from_slice(&topo_payload);
            let res = match select(s.wait(), w.propose(tagged)).await {
              Either::Left(()) => Err(SpiDriverErr::Fenced),
              Either::Right(Ok((key, slot))) => Ok(ProposalTicket {
                key: SpiValueKey {
                  origin: SpiNodeId(key.origin.0),
                  seq: key.seq,
                },
                slot: SpiSlot(slot.0),
              }),
              Either::Right(Err(err)) => Err(SpiDriverErr::from(err)),
            };
            h.borrow_mut().drain_events();
            Host::maybe_compact(&h, &sr, has_topo_snap, move || sf());
            let _ = reply.try_send(res);
          });
        }
        Either::Right(Either::Right(Either::Right(Ok((op, reply))))) => {
          let (h, sf, sr) = (
            Rc::clone(&host_loop),
            Rc::clone(&snap_fn_for_compact),
            stop_tok.clone(),
          );
          let _ = try_spawn_local_in(BACKGROUND_GROUP, async move {
            let resp = Host::execute_op(&h, op, &sr).await;
            h.borrow_mut().drain_events();
            Host::maybe_compact(&h, &sr, has_topo_snap, move || sf());
            let _ = reply.try_send(resp);
          });
        }
        Either::Right(Either::Right(_)) => break,
      }
    }
    abort_src.abort();
    drop(_stop_guard);
    while let Ok(cmd) = relay_mesh.topo_req_rx.try_recv() {
      drop(cmd);
    }
    while let Ok(cmd) = relay_mesh.lease_req_rx.try_recv() {
      drop(cmd);
    }
    TOPO_HANDLER_MAP.with(|map| map.borrow_mut().remove(&relay_id));
    *ext_clear.topo_rpc.borrow_mut() = None;
    Ok::<(), Error>(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn witness relay loop: {err}")))?;

  let (ctrl_stop, ctrl_witness, ctrl_rx) = (
    stop.clone(),
    Rc::clone(&witness),
    relay_mesh.ctrl_rx.clone(),
  );
  let ctrl_handle = try_spawn_local_in(BACKGROUND_GROUP, async move {
    loop {
      match select(ctrl_stop.wait(), ctrl_rx.recv()).await {
        Either::Left(()) | Either::Right(Err(_)) => break,
        Either::Right(Ok(cmd)) => exec_witness_ctrl(&ctrl_witness, cmd).await,
      }
    }
    while let Ok(cmd) = ctrl_rx.try_recv() {
      drop(cmd);
    }
    Ok::<(), Error>(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn witness control loop: {err}")))?;

  let task_stop = stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    task_stop.wait().await;
    witness.shutdown().await;
    let _ = event_handle.await;
    let _ = ctrl_handle.await;
    let _ = topo_handle.await;
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn witness lifecycle loop: {err}")))
}

/// Returns `true` when this node hosts a local co-located or dedicated witness replica.
#[cfg(feature = "role-consensus")]
pub(super) fn uses_local_witness(cfg: &DaemonCfg, roles: ResolvedRoles) -> bool {
  if roles.consensus {
    return cfg!(feature = "role-consensus");
  }
  roles.kv
    && roles.obj
    && cfg.node.consensus_peer_li.is_empty()
    && cfg.node.kv_peer_li.is_empty()
    && cfg.node.obj_peer_li.is_empty()
    && !cfg.node.consensus_learner
    && cfg!(feature = "role-consensus")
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

/// Starts embedded witness consensus wired to `relay` (`IF51` + `IF143` + `IF145`) on `core_idx == 0`.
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
  let listen_addr = if roles.consensus {
    let peer_base = cfg
      .node
      .peer_listen
      .ok_or_else(|| Error::Invalid(String::from("role-consensus requires peer_listen")))?;
    service_peer_addr(peer_base, 2)
  } else if roles.kv {
    if !cfg.node.consensus_peer_li.is_empty() {
      return Ok(None);
    }
    if !uses_local_witness(cfg, roles) {
      return Err(Error::Invalid(String::from(
        "role-kv requires non-empty consensus_peer_li or explicit role-consensus",
      )));
    }
    "127.0.0.1:0"
      .parse()
      .map_err(|_| Error::Invalid(String::from("invalid local witness addr")))?
  } else {
    return Ok(None);
  };

  let relay_mesh = relay.unwrap_or_else(|| WitnessRelayMesh::new(1));
  let peer_li: &[(u32, SocketAddr)] = if roles.consensus {
    &cfg.node.consensus_peer_li
  } else {
    &[]
  };
  let learner = roles.consensus && cfg.node.consensus_learner;
  let witness = start_witness_node(cfg, node_id, core_idx, listen_addr, learner, peer_li).await?;
  let ext_handler = Rc::new(WitnessCoreExtHandler {
    lease_req_tx: relay_mesh.lease_req_tx.clone(),
    stopped_rx: relay_mesh.stopped_rx.clone(),
    topo_rpc: RefCell::new(None),
  });
  witness.set_ext_handler(Some(
    Rc::clone(&ext_handler) as Rc<dyn WitnessExtHandler<PlatDriver>>
  ));

  let topo_handle = super::node_topo::boot_witness_topo(cfg, roles, node_id, &relay_mesh, stop)?;
  let topo_hooks = TOPO_HANDLER_MAP
    .with(|map| map.borrow_mut().remove(&relay_mesh.id))
    .map(|(rpc, snap_fn, apply_fn)| {
      *ext_handler.topo_rpc.borrow_mut() = Some(rpc);
      (snap_fn, apply_fn)
    });

  Ok(Some(spawn_witness_loops(
    witness,
    relay_mesh,
    ext_handler,
    topo_hooks,
    topo_handle,
    stop,
  )?))
}
