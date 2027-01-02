//! Cross-core witness consensus relay hub, RPC dispatch extension, and topology sink.

#[cfg(feature = "role-consensus")]
use core::{
  cell::RefCell,
  future::Future,
  pin::{Pin, pin},
};
use std::net::SocketAddr;

#[cfg(feature = "role-consensus")]
pub(in crate::server) use anydb_cluster_consensus::lease_sm::host::WitnessLeaseOp;
use anydb_spi_type::NodeId as SpiNodeId;
#[cfg(feature = "role-consensus")]
use anydb_spi_type::{MAX_NODE_ENDPOINTS, NodeEndpoint, NodeEndpointSet, PlaneMask};
#[cfg(feature = "role-consensus")]
use hio_chan::CloseHandle;
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
use hio_exec::{Either, select};
#[cfg(feature = "role-consensus")]
use ihash::{HashMap, HashMapExt};
#[cfg(feature = "role-consensus")]
use {
  anydb_cluster_consensus::{
    WitnessStreamExtHandler,
    lease_sm::{
      LeaseStateMachine,
      host::{WitnessTopoSink, decode_lease_op},
      rpc::{LeaseRpcResp, SVC_LEASE, WireLeaseErr},
    },
  },
  anydb_spi_cluster::{
    DriverErr as SpiDriverErr, DriverResult as SpiDriverResult, DropReason, ProposalTicket,
    Slot as SpiSlot, ValueKey as SpiValueKey,
  },
  hio_rpc::{
    CallCtx, MsgKind, RpcFrame, RpcResult, RpcStream, encode_msg, send_rpc_err, write_rpc_frame,
  },
  hio_sync::AbortSource,
};

use crate::error::{Error, Result};
#[cfg(feature = "role-consensus")]
use crate::server::{node::resolve_net_class, node_topo::WitnessTopoHooks};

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
  /// Monotonically increasing replica startup incarnation exposed as consensus term.
  pub term: u64,
  /// Monotonically increasing committed voter configuration epoch (`cfg_epoch`).
  pub member_epoch: u64,
  /// All bound local UDP witness endpoint addresses in binding order.
  pub local_addr_li: Vec<String>,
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
  /// Adds a catch-up candidate learner with ordered multi-endpoint failover addresses (`G11`).
  AddCandidateEndpoints {
    peer_id: u32,
    addr_li: Vec<SocketAddr>,
    reply: MAsyncTx<mpmc::One<Result<()>>>,
  },
  /// Updates a known peer address with explicit error reporting (`try_set_peer_addr`).
  TrySetPeerAddr {
    peer_id: u32,
    addr: SocketAddr,
    reply: MAsyncTx<mpmc::One<Result<()>>>,
  },
  /// Updates a known peer's ordered control endpoints (`try_set_peer_endpoints`).
  TrySetPeerEndpoints {
    peer_id: u32,
    addr_li: Vec<SocketAddr>,
    reply: MAsyncTx<mpmc::One<Result<()>>>,
  },
  /// Initiates catch-up-gated reconfiguration to `target_voters` (`IF51`).
  BeginReconfig {
    target_voters: Vec<u32>,
    candidate_addrs: Vec<(u32, SocketAddr)>,
    reply: MAsyncTx<mpmc::One<Result<()>>>,
  },
  /// Initiates catch-up-gated reconfiguration with ordered candidate endpoint lists (`G11`).
  BeginReconfigEndpoints {
    target_voter_li: Vec<u32>,
    candidate_li: Vec<(u32, Vec<SocketAddr>)>,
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

/// Validates, deduplicates, and builds an ordered `PlaneMask::CONTROL` [`NodeEndpointSet`].
#[cfg(feature = "role-consensus")]
pub(super) fn build_control_endpoint_set(
  addr_li: Vec<SocketAddr>,
  endpoints: Option<&NodeEndpointSet>,
) -> Result<NodeEndpointSet> {
  if addr_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "witness endpoint list must not be empty",
    )));
  }
  let mut unique = Vec::with_capacity(addr_li.len());
  for addr in addr_li {
    if !unique.contains(&addr) {
      if unique.len() >= MAX_NODE_ENDPOINTS {
        return Err(Error::Invalid(format!(
          "witness endpoints exceed MAX_NODE_ENDPOINTS ({MAX_NODE_ENDPOINTS})"
        )));
      }
      unique.push(addr);
    }
  }
  let eps = unique
    .into_iter()
    .enumerate()
    .map(|(idx, addr)| {
      let weight = 1000_u16.saturating_sub(idx as u16).max(1);
      NodeEndpoint::new(
        addr,
        resolve_net_class(addr, endpoints, 2),
        PlaneMask::CONTROL,
        idx as u8,
        weight,
      )
      .map_err(|err| Error::Invalid(format!("invalid witness endpoint `{addr}`: {err}")))
    })
    .collect::<Result<Vec<_>>>()?;
  NodeEndpointSet::new(eps)
    .map_err(|err| Error::Invalid(format!("invalid witness endpoint set: {err}")))
}

/// Groups static `consensus_peer_li` entries by peer ID into validated control endpoint sets.
#[cfg(feature = "role-consensus")]
pub fn witness_peer_endpoint_sets(
  node_id: u32,
  peer_li: &[(u32, SocketAddr)],
) -> Result<Vec<(u32, NodeEndpointSet)>> {
  witness_peer_endpoint_sets_with_endpoints(node_id, peer_li, None)
}

#[cfg(feature = "role-consensus")]
pub(super) fn witness_peer_endpoint_sets_with_endpoints(
  node_id: u32,
  peer_li: &[(u32, SocketAddr)],
  endpoints: Option<&NodeEndpointSet>,
) -> Result<Vec<(u32, NodeEndpointSet)>> {
  let mut by_peer: HashMap<u32, Vec<SocketAddr>> = HashMap::new();
  let mut order = Vec::new();
  for &(peer_id, addr) in peer_li {
    if peer_id == 0 {
      return Err(Error::Invalid(String::from(
        "cluster node_id must be non-zero",
      )));
    }
    if peer_id == node_id {
      continue;
    }
    let addrs = by_peer.entry(peer_id).or_insert_with(|| {
      order.push(peer_id);
      Vec::new()
    });
    if !addrs.contains(&addr) {
      if addrs.len() >= MAX_NODE_ENDPOINTS {
        return Err(Error::Invalid(format!(
          "witness peer `{peer_id}` exceeds MAX_NODE_ENDPOINTS ({MAX_NODE_ENDPOINTS})"
        )));
      }
      addrs.push(addr);
    }
  }
  let mut out = Vec::with_capacity(order.len());
  for peer_id in order {
    let Some(addrs) = by_peer.remove(&peer_id) else {
      continue;
    };
    let set = build_control_endpoint_set(addrs, endpoints)?;
    out.push((peer_id, set));
  }
  Ok(out)
}

/// Topology event stream pushed synchronously from core 0's single [`WitnessNode`] consumer to `node_topo`.
#[cfg(feature = "role-consensus")]
pub(in crate::server) enum WitnessTopoSync<'a> {
  Commit {
    slot: SpiSlot,
    payload: &'a [u8],
    leases: &'a LeaseStateMachine,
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
pub(super) type TopoProposeReq = (
  Vec<u8>,
  MAsyncTx<mpmc::One<SpiDriverResult<ProposalTicket>>>,
);
#[cfg(feature = "role-consensus")]
pub(super) type LeaseOpReq = (
  WitnessLeaseOp,
  MAsyncTx<mpmc::One<LeaseRpcResp>>,
  MAsyncRx<mpmc::Null>,
);

#[cfg(feature = "role-consensus")]
pub(super) fn send_lease_reply(
  reply: MAsyncTx<mpmc::One<LeaseRpcResp>>,
  val: LeaseRpcResp,
  canceled: bool,
) {
  if reply.try_send(val).is_err() {
    if canceled {
      log::debug!("witness `lease_op` reply channel closed after client cancel");
    } else {
      log::warn!("witness `lease_op` reply channel closed before completion");
    }
  }
}

/// Runs `fut` until it completes or `cancel_rx` closes, aborting `req_abort` and draining `fut`
/// cleanly on client cancellation so in-flight lease proposals unwind all guards.
#[cfg(feature = "role-consensus")]
pub(super) async fn race_cancel<T, F: Future<Output = T>>(
  req_abort: &AbortSource,
  cancel_rx: &MAsyncRx<mpmc::Null>,
  fut: F,
) -> Option<T> {
  if cancel_rx.is_closed() {
    req_abort.abort();
    return None;
  }
  let mut exec_fut = pin!(fut);
  let mut cancel_fut = pin!(cancel_rx.recv());
  match select(cancel_fut.as_mut(), exec_fut.as_mut()).await {
    Either::Right(val) => Some(val),
    Either::Left(_) => {
      req_abort.abort();
      let _ = exec_fut.as_mut().await;
      None
    }
  }
}

/// Sends one command carrying an `mpmc::One` reply channel and awaits its response while
/// racing `stopped_rx`, returning `None` if stopped or either channel closes.
#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
pub(in crate::server) async fn rpc_one_with_stop<Cmd: Send, R: Send>(
  tx: &MAsyncTx<mpmc::Ring<Cmd>>,
  stopped_rx: &MAsyncRx<mpmc::Null>,
  make: impl FnOnce(MAsyncTx<mpmc::One<R>>) -> Cmd,
) -> Option<R> {
  let (reply_tx, reply_rx) = mpmc::one_async();
  if !matches!(
    select(stopped_rx.recv(), tx.send(make(reply_tx))).await,
    Either::Right(Ok(()))
  ) {
    return None;
  }
  match select(stopped_rx.recv(), reply_rx.recv()).await {
    Either::Right(Ok(res)) => Some(res),
    Either::Left(_) | Either::Right(Err(_)) => None,
  }
}

/// Cross-core consensus relay hub created before spawning worker runtimes (`IF87` + `IF143` + `IF145`).
#[derive(Clone)]
pub struct WitnessRelayMesh {
  #[cfg(feature = "role-consensus")]
  pub(super) topo_req_tx: MAsyncTx<mpmc::Ring<TopoProposeReq>>,
  #[cfg(feature = "role-consensus")]
  pub(super) topo_req_rx: MAsyncRx<mpmc::Ring<TopoProposeReq>>,
  #[cfg(feature = "role-consensus")]
  pub(super) lease_req_tx: MAsyncTx<mpmc::Ring<LeaseOpReq>>,
  #[cfg(feature = "role-consensus")]
  pub(super) lease_req_rx: MAsyncRx<mpmc::Ring<LeaseOpReq>>,
  pub(super) ctrl_tx: WitnessCtrlTx,
  #[cfg(feature = "role-consensus")]
  pub(super) ctrl_rx: WitnessCtrlRx,
  #[cfg(feature = "role-consensus")]
  pub(super) stopped_tx_slot: MAsyncRx<mpmc::One<CloseHandle<mpmc::Null>>>,
  #[cfg(feature = "role-consensus")]
  pub(super) stopped_rx: MAsyncRx<mpmc::Null>,
  #[cfg(feature = "role-kv")]
  pub(super) kv_reg_tx: MAsyncTx<mpmc::Ring<MAsyncRx<mpmc::Null>>>,
  #[cfg(feature = "role-consensus")]
  pub(super) kv_reg_rx: MAsyncRx<mpmc::Ring<MAsyncRx<mpmc::Null>>>,
}

impl WitnessRelayMesh {
  /// Pre-allocates bounded consensus relay & control mailboxes scaled to `core_cnt`.
  #[must_use]
  pub fn new(core_cnt: usize) -> Self {
    let cores = core_cnt.max(1);
    #[cfg(feature = "role-consensus")]
    let (topo_req_tx, topo_req_rx) = mpmc::bounded_async(cores.saturating_mul(128).min(4096));
    #[cfg(feature = "role-consensus")]
    let (lease_req_tx, lease_req_rx) = mpmc::bounded_async(cores.saturating_mul(256).min(8192));
    let (ctrl_tx, _ctrl_rx) = mpmc::bounded_async(cores.saturating_mul(16).clamp(16, 1024));
    #[cfg(feature = "role-consensus")]
    let (stopped_tx_slot, stopped_rx) = {
      let (stx, srx) = mpmc::null_async();
      let (slot_tx, slot_rx) = mpmc::one_async();
      if slot_tx.try_send(stx).is_err() {
        log::error!("failed to initialize witness stopped handle slot");
      }
      (slot_rx, srx)
    };
    #[cfg(all(feature = "role-consensus", feature = "role-kv"))]
    let (kv_reg_tx, kv_reg_rx) = mpmc::bounded_async(cores.saturating_mul(2).max(16));
    #[cfg(all(feature = "role-kv", not(feature = "role-consensus")))]
    let (kv_reg_tx, _) = mpmc::bounded_async(cores.saturating_mul(2).max(16));
    #[cfg(all(feature = "role-consensus", not(feature = "role-kv")))]
    let (_, kv_reg_rx) = mpmc::bounded_async(cores.saturating_mul(2).max(16));
    Self {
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
      #[cfg(feature = "role-kv")]
      kv_reg_tx,
      #[cfg(feature = "role-consensus")]
      kv_reg_rx,
    }
  }

  /// Registers a per-core KV lease loop completion handle so local witness shutdown waits for lease revocation.
  #[cfg(feature = "role-kv")]
  pub(in crate::server) fn register_kv_lease_loop(&self, done_rx: MAsyncRx<mpmc::Null>) {
    if self.kv_reg_tx.try_send(done_rx).is_err() {
      log::debug!("witness relay kv lease registration channel full or closed");
    }
  }

  /// Returns the control channel sender for wiring into [`crate::admin::http::AdminState`].
  #[must_use]
  pub fn ctrl_tx(&self) -> WitnessCtrlTx {
    self.ctrl_tx.clone()
  }

  /// Proposes an opaque topology payload tagged with `TAG_TOPO` (`IF143`).
  #[cfg(feature = "role-consensus")]
  pub(in crate::server) async fn propose_topo(
    &self,
    topo_payload: Vec<u8>,
  ) -> SpiDriverResult<ProposalTicket> {
    match rpc_one_with_stop(&self.topo_req_tx, &self.stopped_rx, |reply_tx| {
      (topo_payload, reply_tx)
    })
    .await
    {
      Some(res) => res,
      None => Err(SpiDriverErr::Fenced),
    }
  }

  /// Executes a lease operation against core 0's authoritative [`LeaseStateMachine`].
  #[cfg(feature = "role-consensus")]
  pub(in crate::server) async fn call_lease(&self, op: WitnessLeaseOp) -> LeaseRpcResp {
    let (_cancel_tx, cancel_rx) = mpmc::null_async();
    match rpc_one_with_stop(&self.lease_req_tx, &self.stopped_rx, |reply_tx| {
      (op, reply_tx, cancel_rx)
    })
    .await
    {
      Some(resp) => resp,
      None => LeaseRpcResp::Err(WireLeaseErr::NoQuorum),
    }
  }
}

#[cfg(feature = "role-consensus")]
pub(super) struct RelayTopoSink {
  pub(super) hooks: WitnessTopoHooks,
}

#[cfg(feature = "role-consensus")]
impl WitnessTopoSink for RelayTopoSink {
  fn on_snapshot(&self, through: SpiSlot, state_byte: Vec<u8>) -> SpiDriverResult<()> {
    self.hooks.apply_sync_event(WitnessTopoSync::Snapshot {
      through,
      state_byte,
    })
  }

  fn on_config_changed(&self, slot: SpiSlot) {
    let _ = self
      .hooks
      .apply_sync_event(WitnessTopoSync::ConfigChanged { slot });
  }

  fn on_commit(
    &self,
    slot: SpiSlot,
    payload: &[u8],
    leases: &LeaseStateMachine,
  ) -> SpiDriverResult<()> {
    self.hooks.apply_sync_event(WitnessTopoSync::Commit {
      slot,
      payload,
      leases,
    })
  }

  fn on_state(&self, committed_slot: Option<SpiSlot>, fenced: bool) {
    let _ = self.hooks.apply_sync_event(WitnessTopoSync::State {
      committed_slot,
      fenced,
    });
  }

  fn on_proposal_dropped(&self, key: SpiValueKey, reason: DropReason) {
    let _ = self
      .hooks
      .apply_sync_event(WitnessTopoSync::ProposalDropped { key, reason });
  }

  fn down_member_ids(&self) -> Vec<u64> {
    self.hooks.down_member_ids()
  }

  fn retired_lease_grants(&self) -> Vec<(u64, u64, u64)> {
    self.hooks.retired_lease_grants()
  }
}

#[cfg(feature = "role-consensus")]
pub(super) struct WitnessCoreExtHandler {
  pub(super) lease_req_tx: MAsyncTx<mpmc::Ring<LeaseOpReq>>,
  pub(super) stopped_rx: MAsyncRx<mpmc::Null>,
  pub(super) topo_hooks: RefCell<Option<WitnessTopoHooks>>,
}

#[cfg(feature = "role-consensus")]
impl<St: RpcStream + 'static> WitnessStreamExtHandler<St> for WitnessCoreExtHandler {
  fn handles(&self, service_id: u32) -> bool {
    service_id == SVC_LEASE
      || self
        .topo_hooks
        .borrow()
        .as_ref()
        .is_some_and(|h| h.handles_service(service_id))
  }

  fn handle<'a>(
    &'a self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: St,
  ) -> Pin<Box<dyn Future<Output = RpcResult<()>> + 'a>> {
    if first.service_id != SVC_LEASE {
      let topo = self.topo_hooks.borrow().clone();
      return Box::pin(async move {
        if let Some(h) = topo
          && h.handles_service(first.service_id)
        {
          return h.handle_rpc(ctx, first, stream).await;
        }
        send_rpc_err(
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
        return send_rpc_err(
          &mut stream,
          SVC_LEASE,
          first.method_id,
          404,
          "unknown lease method",
        )
        .await;
      };
      if ctx.is_canceled() {
        return Ok(());
      }
      let (reply_tx, reply_rx) = mpmc::one_async();
      let (cancel_tx, cancel_rx) = mpmc::null_async();
      let sent = match select(
        ctx.cancelled(),
        select(
          self.stopped_rx.recv(),
          self.lease_req_tx.send((op, reply_tx, cancel_rx)),
        ),
      )
      .await
      {
        Either::Left(()) => {
          drop(cancel_tx);
          return Ok(());
        }
        Either::Right(Either::Right(Ok(()))) => true,
        _ => false,
      };
      let resp = if !sent {
        LeaseRpcResp::Err(WireLeaseErr::NoQuorum)
      } else {
        match select(
          ctx.cancelled(),
          select(self.stopped_rx.recv(), reply_rx.recv()),
        )
        .await
        {
          Either::Left(()) => {
            drop(cancel_tx);
            return Ok(());
          }
          Either::Right(Either::Right(Ok(r))) => r,
          _ => LeaseRpcResp::Err(WireLeaseErr::NoQuorum),
        }
      };
      drop(cancel_tx);
      let payload = encode_msg(&resp)?;
      write_rpc_frame(
        &mut stream,
        &RpcFrame::new(MsgKind::RespOk, SVC_LEASE, first.method_id, payload),
        true,
      )
      .await
    })
  }
}
