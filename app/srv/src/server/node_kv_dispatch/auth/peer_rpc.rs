//! Remote witness lease multi-path RPC client and topology-aware peer failover (`IF145` + `IF146`).

use core::{
  cell::{Cell, RefCell},
  cmp::Reverse,
  fmt::Display,
  future::Future,
  result::Result as CoreResult,
  time::Duration,
};
use std::{net::SocketAddr, rc::Rc};

use anydb_kv_shard::lease_rpc::{LeaseRpcResp, SVC_LEASE};
use anydb_runtime_meta::ResolvedPeerMtlsCfg;
use anydb_spi_cluster::{DriverErr, DriverResult, MemberInfo, MemberState, NodeRoleMask};
use anydb_spi_type::{
  NetClass as SpiNetClass, NodeEndpointSet, NodeId, PlaneMask, offset_peer_addr,
};
use hio::{PlatDriver, current_net_core};
use hio_ctrl::KeyedCooldown;
use hio_exec::{join_all, timeout, try_now_ns};
#[cfg(not(feature = "quic-mtls"))]
use hio_quic_plain::{PlainConn, PlainEndpoint};
#[cfg(feature = "quic-mtls")]
use hio_rpc::PeerRpcConn;
use hio_rpc::{
  CallOpts, CallPlan, EcfBlestPathSelector, MAX_PATHS, MultiPathCfg, MultiPathRpcClient,
  NetClass as RpcNetClass, PathMeta, PathSlotView, PathState, Plane, PlaneMask as RpcPlaneMask,
  RpcErr, SchedMode,
};

#[cfg(not(feature = "quic-mtls"))]
use crate::server::node::{ephemeral_bind_for, plain_cfg};
use crate::server::node_topo::NodeTopoCoord;
#[cfg(feature = "quic-mtls")]
use crate::server::peer_mtls::{DEFAULT_PEER_ALPN, PeerClientEndpoint, PeerTransportCfg};

const LEASE_CONNECT_TIMEOUT: Duration = Duration::from_millis(500);
const LEASE_RPC_TIMEOUT: Duration = Duration::from_millis(4_000);
const LEASE_SINGLE_TIMEOUT: Duration = Duration::from_secs(5);
const LEASE_FAIL_COOLDOWN: Duration = Duration::from_millis(5_000);

#[cfg(feature = "quic-mtls")]
type LeaseRpcConn = PeerRpcConn<PlatDriver>;
#[cfg(not(feature = "quic-mtls"))]
type LeaseRpcConn = PlainConn<PlatDriver>;

struct PeerLeaseSlot {
  node_id: NodeId,
  metas: Vec<PathMeta>,
  mp: Option<Rc<MultiPathRpcClient<LeaseRpcConn>>>,
  inactive: bool,
  dynamic: bool,
  seen_as_witness: bool,
  port_offset_2: Option<bool>,
}

struct RpcWitnessLeaseInner {
  core_idx: usize,
  peer_mtls: RefCell<Option<ResolvedPeerMtlsCfg>>,
  peers: RefCell<Vec<PeerLeaseSlot>>,
  fail_cooldown: RefCell<KeyedCooldown<NodeId, ()>>,
  topo: Option<NodeTopoCoord>,
  last_topo_ver: Cell<Option<u64>>,
  #[cfg(feature = "quic-mtls")]
  peer_ep: RefCell<Option<Rc<PeerClientEndpoint<PlatDriver>>>>,
  #[cfg(not(feature = "quic-mtls"))]
  v4_ep: RefCell<Option<Rc<PlainEndpoint<PlatDriver>>>>,
  #[cfg(not(feature = "quic-mtls"))]
  v6_ep: RefCell<Option<Rc<PlainEndpoint<PlatDriver>>>>,
  active_idx: Cell<usize>,
}

#[derive(Clone)]
pub struct RpcWitnessLeaseAuthority {
  inner: Rc<RpcWitnessLeaseInner>,
}

fn lease_mp_cfg() -> MultiPathCfg {
  MultiPathCfg {
    fail_threshold: 1,
    control_sched: SchedMode::LowestRtt,
    ..MultiPathCfg::default()
  }
}

fn endpoint_set_to_control_metas(set: &NodeEndpointSet, offset_2: bool) -> Vec<PathMeta> {
  let mut ep_li: Vec<_> = set.for_plane(PlaneMask::CONTROL).collect();
  ep_li.sort_by_key(|ep| (ep.net_class, Reverse(ep.weight), ep.addr));
  let mut out = Vec::with_capacity(ep_li.len().min(MAX_PATHS));
  for ep in ep_li {
    let addr = if offset_2 && ep.plane.intersects(PlaneMask::DATA | PlaneMask::BULK) {
      offset_peer_addr(ep.addr, 2)
    } else {
      ep.addr
    };
    if out.iter().any(|seen: &PathMeta| seen.addr == addr) {
      continue;
    }
    let net_class = match ep.net_class {
      SpiNetClass::Private => RpcNetClass::Private,
      SpiNetClass::Public => RpcNetClass::Public,
    };
    let mut planes = RpcPlaneMask::CONTROL;
    if ep.plane.contains(PlaneMask::DATA) {
      planes = planes.union(RpcPlaneMask::DATA);
    }
    if ep.plane.contains(PlaneMask::BULK) {
      planes = planes.union(RpcPlaneMask::BULK);
    }
    out.push(
      PathMeta::new(addr)
        .with_net_class(net_class)
        .with_planes(planes)
        .with_nic_group(ep.nic_group)
        .with_weight(ep.weight),
    );
    if out.len() >= MAX_PATHS {
      break;
    }
  }
  out
}

fn control_path_metas(set: &NodeEndpointSet) -> Vec<PathMeta> {
  endpoint_set_to_control_metas(set, false)
}

/// Projects `member`'s `PlaneMask::CONTROL` endpoints into witness RPC paths,
/// applying the `+2` service offset only to co-located `DATA`/`BULK` endpoints.
fn control_path_metas_for_member(member: &MemberInfo, offset_2: bool) -> Vec<PathMeta> {
  endpoint_set_to_control_metas(&member.endpoint_li, offset_2)
}

fn infer_member_port_offset_2(member: &MemberInfo) -> bool {
  member.roles.contains(NodeRoleMask::DATA)
    || member
      .endpoint_li
      .for_plane(PlaneMask::CONTROL)
      .any(|ep| ep.plane.intersects(PlaneMask::DATA | PlaneMask::BULK))
}

fn resolve_slot_port_offset_2(slot: &PeerLeaseSlot, member: &MemberInfo) -> bool {
  if let Some(offset_2) = slot.port_offset_2 {
    return offset_2;
  }
  if member
    .endpoint_li
    .for_plane(PlaneMask::CONTROL)
    .any(|ep| slot.metas.iter().any(|m| m.addr == ep.addr))
  {
    return false;
  }
  if member.endpoint_li.for_plane(PlaneMask::CONTROL).any(|ep| {
    ep.plane.intersects(PlaneMask::DATA | PlaneMask::BULK)
      && slot
        .metas
        .iter()
        .any(|m| m.addr == offset_peer_addr(ep.addr, 2))
  }) {
    return true;
  }
  infer_member_port_offset_2(member)
}

fn reconcile_slot_metas(
  slot: &mut PeerLeaseSlot,
  new_metas: Vec<PathMeta>,
  fail_cooldown: &mut KeyedCooldown<NodeId, ()>,
) {
  fail_cooldown.remove(&slot.node_id);
  slot.metas = new_metas;
  let Some(existing) = slot.mp.take() else {
    return;
  };
  let views = existing.slot_views(Plane::Control);
  let kept_metas: Vec<PathMeta> = slot
    .metas
    .iter()
    .copied()
    .filter(|m| views.iter().any(|v| control_slot_matches(v, m)))
    .collect();
  if !kept_metas.is_empty()
    && existing
      .sync_paths(&kept_metas, |_| Err(RpcErr::Closed))
      .is_ok()
  {
    slot.mp = Some(existing);
  }
}

fn control_slot_matches(view: &PathSlotView, meta: &PathMeta) -> bool {
  view.state != PathState::CircuitOpen
    && view.meta.addr == meta.addr
    && view.meta.net_class == meta.net_class
    && view.meta.nic_group == meta.nic_group
}

fn mp_has_live_control(mp: &MultiPathRpcClient<LeaseRpcConn>) -> bool {
  mp.slot_views(Plane::Control)
    .iter()
    .any(|v| v.state != PathState::CircuitOpen)
}

async fn dial_lease_conn<Fut, E>(
  addr: SocketAddr,
  fut: Fut,
) -> CoreResult<(SocketAddr, LeaseRpcConn), String>
where
  Fut: Future<Output = CoreResult<LeaseRpcConn, E>>,
  E: Display,
{
  match timeout(LEASE_CONNECT_TIMEOUT, fut).await {
    Ok(Ok(conn)) => Ok((addr, conn)),
    Ok(Err(err)) => Err(format!("connect {addr} failed: {err}")),
    Err(_) => Err(format!(
      "connect {addr} timed out after {LEASE_CONNECT_TIMEOUT:?}"
    )),
  }
}

impl RpcWitnessLeaseAuthority {
  /// Constructs a topology-aware witness lease authority keyed by peer node id.
  pub(in crate::server) fn from_peer_endpoint_sets(
    core_idx: usize,
    peer_sets: Vec<(NodeId, NodeEndpointSet)>,
    topo: Option<NodeTopoCoord>,
  ) -> Self {
    let peers: Vec<PeerLeaseSlot> = peer_sets
      .into_iter()
      .filter_map(|(id, set)| {
        let metas = control_path_metas(&set);
        (!metas.is_empty()).then_some(PeerLeaseSlot {
          node_id: id,
          metas,
          mp: None,
          inactive: false,
          dynamic: false,
          seen_as_witness: false,
          port_offset_2: None,
        })
      })
      .collect();
    Self {
      inner: Rc::new(RpcWitnessLeaseInner {
        core_idx,
        peer_mtls: RefCell::new(None),
        peers: RefCell::new(peers),
        fail_cooldown: RefCell::new(KeyedCooldown::new()),
        topo,
        last_topo_ver: Cell::new(None),
        #[cfg(feature = "quic-mtls")]
        peer_ep: RefCell::new(None),
        #[cfg(not(feature = "quic-mtls"))]
        v4_ep: RefCell::new(None),
        #[cfg(not(feature = "quic-mtls"))]
        v6_ep: RefCell::new(None),
        active_idx: Cell::new(0),
      }),
    }
  }

  /// Attaches resolved peer mTLS credentials used for mixed plaintext/mTLS witness RPCs.
  #[must_use]
  pub(in crate::server) fn with_peer_mtls(self, peer_mtls: Option<ResolvedPeerMtlsCfg>) -> Self {
    *self.inner.peer_mtls.borrow_mut() = peer_mtls;
    #[cfg(feature = "quic-mtls")]
    {
      *self.inner.peer_ep.borrow_mut() = None;
    }
    self
  }

  /// Synchronizes peer liveness, `UpdateEndpoints` deltas, and dynamic `WITNESS` membership.
  async fn sync_peer_states(&self) {
    let Some(topo) = &self.inner.topo else {
      return;
    };
    let snap = match topo.snapshot().await {
      Ok((_, snap)) => snap,
      Err(err) => {
        log::debug!("witness peer state sync skipped: {err}");
        return;
      }
    };
    if self.inner.last_topo_ver.get() == Some(snap.ver.0) {
      return;
    }
    self.inner.last_topo_ver.set(Some(snap.ver.0));
    let mut peers = self.inner.peers.borrow_mut();
    let mut fail_cooldown = self.inner.fail_cooldown.borrow_mut();
    let prev_active_idx = self.inner.active_idx.get();
    let prev_active_node = peers.get(prev_active_idx).map(|slot| slot.node_id);

    peers.retain_mut(|slot| {
      let pid = slot.node_id;
      let Some(member) = snap.member_li.iter().find(|m| m.id == pid) else {
        if slot.dynamic || slot.seen_as_witness {
          fail_cooldown.remove(&pid);
          return false;
        }
        return true;
      };
      let is_witness = member.roles.contains(NodeRoleMask::WITNESS);
      if is_witness {
        slot.seen_as_witness = true;
      } else if slot.dynamic || slot.seen_as_witness {
        fail_cooldown.remove(&pid);
        return false;
      }
      if matches!(member.state, MemberState::Draining | MemberState::Down) {
        slot.inactive = true;
        slot.mp = None;
        return true;
      }
      if slot.inactive {
        slot.inactive = false;
        fail_cooldown.remove(&pid);
      }
      let offset_2 = resolve_slot_port_offset_2(slot, member);
      let new_metas = control_path_metas_for_member(member, offset_2);
      if !new_metas.is_empty() {
        slot.port_offset_2 = Some(offset_2);
        if slot.metas != new_metas {
          reconcile_slot_metas(slot, new_metas, &mut fail_cooldown);
        }
      }
      true
    });

    for member in &snap.member_li {
      if matches!(member.state, MemberState::Draining | MemberState::Down)
        || !member.roles.contains(NodeRoleMask::WITNESS)
        || peers.iter().any(|slot| slot.node_id == member.id)
      {
        continue;
      }
      let offset_2 = infer_member_port_offset_2(member);
      let metas = control_path_metas_for_member(member, offset_2);
      if metas.is_empty() {
        continue;
      }
      fail_cooldown.remove(&member.id);
      peers.push(PeerLeaseSlot {
        node_id: member.id,
        metas,
        mp: None,
        inactive: false,
        dynamic: true,
        seen_as_witness: true,
        port_offset_2: Some(offset_2),
      });
    }

    if peers.is_empty() {
      self.inner.active_idx.set(0);
    } else if let Some(nid) = prev_active_node
      && let Some(pos) = peers.iter().position(|slot| slot.node_id == nid)
    {
      self.inner.active_idx.set(pos);
    } else {
      self.inner.active_idx.set(prev_active_idx % peers.len());
    }
  }

  fn drop_conn(&self, node_id: NodeId) {
    if let Some(slot) = self
      .inner
      .peers
      .borrow_mut()
      .iter_mut()
      .find(|slot| slot.node_id == node_id)
    {
      slot.mp = None;
    }
  }

  fn mark_fail(&self, node_id: NodeId) {
    if let Ok(now_ns) = try_now_ns() {
      self
        .inner
        .fail_cooldown
        .borrow_mut()
        .arm(node_id, LEASE_FAIL_COOLDOWN, (), now_ns);
    }
  }

  fn clear_fail(&self, node_id: NodeId) {
    self.inner.fail_cooldown.borrow_mut().remove(&node_id);
  }

  fn in_cooldown(&self, node_id: NodeId) -> bool {
    try_now_ns().ok().is_some_and(|now_ns| {
      self
        .inner
        .fail_cooldown
        .borrow()
        .is_active(&node_id, now_ns)
    })
  }

  #[cfg(feature = "quic-mtls")]
  fn peer_ep(&self) -> CoreResult<Rc<PeerClientEndpoint<PlatDriver>>, String> {
    let mut slot = self.inner.peer_ep.borrow_mut();
    if let Some(ep) = slot.as_ref() {
      return Ok(Rc::clone(ep));
    }
    let creds = self.inner.peer_mtls.borrow();
    let mut transport =
      PeerTransportCfg::from_resolved(self.inner.core_idx, creds.as_ref(), DEFAULT_PEER_ALPN)
        .map_err(|err| format!("witness peer transport config failed: {err}"))?;
    transport.plain_cfg = transport
      .plain_cfg
      .with_handshake_timeout(LEASE_CONNECT_TIMEOUT);
    let ep_cfg = transport
      .endpoint_cfg
      .clone()
      .with_handshake_timeout(LEASE_CONNECT_TIMEOUT);
    transport = transport.with_endpoint_cfg(ep_cfg);
    let ep = Rc::new(PeerClientEndpoint::new(current_net_core(), transport));
    *slot = Some(Rc::clone(&ep));
    Ok(ep)
  }

  #[cfg(not(feature = "quic-mtls"))]
  fn ep_for(&self, addr: SocketAddr) -> CoreResult<Rc<PlainEndpoint<PlatDriver>>, String> {
    let mut slot = if addr.is_ipv6() {
      self.inner.v6_ep.borrow_mut()
    } else {
      self.inner.v4_ep.borrow_mut()
    };
    if let Some(ep) = slot.as_ref() {
      return Ok(Rc::clone(ep));
    }
    let bind_addr = ephemeral_bind_for(addr);
    let ep = PlainEndpoint::bind(
      current_net_core(),
      bind_addr,
      plain_cfg(self.inner.core_idx).with_accept_enabled(false),
    )
    .map(Rc::new)
    .map_err(|err| format!("witness endpoint bind {bind_addr} for {addr} failed: {err}"))?;
    *slot = Some(Rc::clone(&ep));
    Ok(ep)
  }

  async fn get_client(
    &self,
    node_id: NodeId,
  ) -> CoreResult<Rc<MultiPathRpcClient<LeaseRpcConn>>, String> {
    #[cfg(not(feature = "quic-mtls"))]
    if self.inner.peer_mtls.borrow().is_some() {
      return Err(String::from("peer mTLS requires the `quic-mtls` feature"));
    }
    let missing = {
      let peers = self.inner.peers.borrow();
      let slot = peers
        .iter()
        .find(|slot| slot.node_id == node_id)
        .ok_or_else(|| format!("missing witness peer slot {node_id}"))?;
      if slot.inactive {
        return Err(format!("witness peer {node_id} is inactive"));
      }
      let mut missing = slot.metas.clone();
      if let Some(mp) = slot.mp.as_ref() {
        let views = mp.slot_views(Plane::Control);
        let any_live = views.iter().any(|v| v.state != PathState::CircuitOpen);
        missing.retain(|m| !views.iter().any(|v| control_slot_matches(v, m)));
        let in_cooldown = self.in_cooldown(node_id);
        if missing.is_empty() || (any_live && in_cooldown) {
          return Ok(Rc::clone(mp));
        }
      }
      missing
    };
    let mut last_err: Option<String> = None;
    #[cfg(feature = "quic-mtls")]
    let fresh_conns: Vec<(SocketAddr, LeaseRpcConn)> = {
      let ep = self.peer_ep()?;
      let results = join_all(missing.iter().map(|m| {
        let ep = Rc::clone(&ep);
        let (addr, nc) = (
          m.addr,
          match m.net_class {
            RpcNetClass::Private => SpiNetClass::Private,
            RpcNetClass::Public => SpiNetClass::Public,
          },
        );
        async move { dial_lease_conn(addr, ep.connect_addr(addr, nc, true)).await }
      }))
      .await;
      let mut conns = Vec::new();
      for res in results {
        match res {
          Ok(conn) => conns.push(conn),
          Err(err) => last_err = Some(err),
        }
      }
      conns
    };
    #[cfg(not(feature = "quic-mtls"))]
    let fresh_conns: Vec<(SocketAddr, LeaseRpcConn)> = {
      if missing.iter().any(|m| m.net_class == RpcNetClass::Public) {
        return Err(String::from(
          "public witness peer requires the `quic-mtls` feature",
        ));
      }
      let mut targets = Vec::with_capacity(missing.len());
      for m in &missing {
        match self.ep_for(m.addr) {
          Ok(ep) => targets.push((m.addr, ep)),
          Err(err) => last_err = Some(err),
        }
      }
      let results = join_all(
        targets
          .into_iter()
          .map(|(addr, ep)| async move { dial_lease_conn(addr, ep.connect(addr)).await }),
      )
      .await;
      let mut conns = Vec::new();
      for res in results {
        match res {
          Ok(conn) => conns.push(conn),
          Err(err) => last_err = Some(err),
        }
      }
      conns
    };
    let mut peers = self.inner.peers.borrow_mut();
    let slot = peers
      .iter_mut()
      .find(|slot| slot.node_id == node_id)
      .ok_or_else(|| format!("missing witness peer slot {node_id}"))?;
    if slot.inactive {
      return Err(format!("witness peer {node_id} is inactive"));
    }
    let metas = slot.metas.clone();
    let mp = match slot.mp.take() {
      Some(existing) => {
        for (addr, _) in &fresh_conns {
          let _ = existing.remove_path(*addr);
        }
        let views = existing.slot_views(Plane::Control);
        let active_metas: Vec<PathMeta> = metas
          .iter()
          .copied()
          .filter(|m| {
            fresh_conns.iter().any(|(a, _)| *a == m.addr)
              || views.iter().any(|v| control_slot_matches(v, m))
          })
          .collect();
        if active_metas.is_empty() {
          None
        } else {
          match existing.sync_paths(&active_metas, |m| {
            fresh_conns
              .iter()
              .find(|(a, _)| *a == m.addr)
              .map(|(_, c)| c.clone())
              .ok_or(RpcErr::Closed)
          }) {
            Ok(()) => Some(existing),
            Err(err) => {
              last_err = Some(format!("sync witness control paths failed: {err}"));
              None
            }
          }
        }
      }
      None => {
        let created = Rc::new(MultiPathRpcClient::new(
          lease_mp_cfg(),
          EcfBlestPathSelector::new(),
        ));
        let mut added = 0_usize;
        for m in &metas {
          if let Some((_, conn)) = fresh_conns.iter().find(|(a, _)| *a == m.addr) {
            match created.add_path(*m, conn.clone()) {
              Ok(_slot) => added += 1,
              Err(err) => {
                last_err = Some(format!("add witness control path {} failed: {err}", m.addr))
              }
            }
          }
        }
        (added > 0).then_some(created)
      }
    };
    let Some(mp) = mp else {
      self.mark_fail(node_id);
      return Err(last_err.unwrap_or_else(|| String::from("no reachable witness control path")));
    };
    let live_cnt = mp
      .slot_views(Plane::Control)
      .iter()
      .filter(|v| v.state != PathState::CircuitOpen)
      .count();
    if live_cnt == 0 {
      self.mark_fail(node_id);
      return Err(
        last_err.unwrap_or_else(|| String::from("all witness control paths circuit-open")),
      );
    }
    slot.mp = Some(Rc::clone(&mp));
    if live_cnt < metas.len() {
      self.mark_fail(node_id);
    } else {
      self.clear_fail(node_id);
    }
    Ok(mp)
  }

  pub(super) async fn call_peer<Req: icode::Encode>(
    &self,
    method_id: u32,
    req: &Req,
    failover_on_sent_err: bool,
  ) -> DriverResult<LeaseRpcResp> {
    self.sync_peer_states().await;
    let peer_order: Vec<NodeId> = {
      let peers = self.inner.peers.borrow();
      let len = peers.len();
      if len == 0 {
        return Err(DriverErr::NoQuorum);
      }
      let start = self.inner.active_idx.get() % len;
      (0..len)
        .filter_map(|off| {
          let slot = peers.get((start + off) % len)?;
          (!slot.inactive).then_some(slot.node_id)
        })
        .collect()
    };
    let active_cnt = peer_order.len();
    if active_cnt == 0 {
      return Err(DriverErr::NoQuorum);
    }
    let (mut last_err, mut active_seen) = (None::<DriverErr>, 0_usize);
    let step_after = |pid: NodeId| {
      let peers = self.inner.peers.borrow();
      if peers.is_empty() {
        self.inner.active_idx.set(0);
      } else if let Some(pos) = peers.iter().position(|slot| slot.node_id == pid) {
        self.inner.active_idx.set((pos + 1) % peers.len());
      } else {
        self
          .inner
          .active_idx
          .set(self.inner.active_idx.get() % peers.len());
      }
    };
    let pin_active = |pid: NodeId| {
      let peers = self.inner.peers.borrow();
      if let Some(pos) = peers.iter().position(|slot| slot.node_id == pid) {
        self.inner.active_idx.set(pos);
      }
    };
    for pid in peer_order {
      let slot_live = {
        let peers = self.inner.peers.borrow();
        peers
          .iter()
          .find(|slot| slot.node_id == pid && !slot.inactive)
          .map(|slot| slot.mp.as_ref().is_some_and(|mp| mp_has_live_control(mp)))
      };
      let Some(live) = slot_live else {
        active_seen += 1;
        continue;
      };
      let skip =
        !live && self.in_cooldown(pid) && (active_seen + 1 < active_cnt || last_err.is_some());
      if skip {
        active_seen += 1;
        step_after(pid);
        continue;
      }
      active_seen += 1;
      let mp = match self.get_client(pid).await {
        Ok(mp) => mp,
        Err(err) => {
          log::warn!(
            "witness peer[{pid}] client setup failed on core {}: {err}",
            self.inner.core_idx
          );
          self.mark_fail(pid);
          step_after(pid);
          last_err.get_or_insert(DriverErr::NoQuorum);
          continue;
        }
      };
      let multi_peer = active_cnt > 1 || self.inner.peers.borrow().len() > 1;
      let plan = CallPlan::new(Plane::Control);
      let rpc_timeout = if multi_peer {
        LEASE_RPC_TIMEOUT
      } else {
        LEASE_SINGLE_TIMEOUT
      };
      let opts = CallOpts::default().with_timeout(rpc_timeout);
      match timeout(
        rpc_timeout,
        mp.unary_with_plan(plan, SVC_LEASE, method_id, req, opts),
      )
      .await
      {
        Ok(Ok(LeaseRpcResp::Err(err))) => {
          let derr = DriverErr::from(err);
          if matches!(
            derr,
            DriverErr::NoQuorum | DriverErr::Fenced | DriverErr::NotLeader { .. }
          ) {
            self.clear_fail(pid);
            step_after(pid);
            if failover_on_sent_err {
              last_err = Some(derr);
              continue;
            }
          } else if matches!(derr, DriverErr::Internal(_)) && failover_on_sent_err && multi_peer {
            // Peer may be evicted (`NotVoter`) or finalizing witness reconfiguration; fail over.
            self.mark_fail(pid);
            step_after(pid);
            last_err = Some(derr);
            continue;
          } else {
            self.clear_fail(pid);
          }
          return Err(derr);
        }
        Ok(Ok(resp)) => {
          self.clear_fail(pid);
          pin_active(pid);
          return Ok(resp);
        }
        Err(_) => {
          log::warn!(
            "witness peer[{pid}] rpc method {method_id} timed out after {rpc_timeout:?} on core {}",
            self.inner.core_idx
          );
          if !mp_has_live_control(&mp) {
            self.drop_conn(pid);
          }
          self.mark_fail(pid);
          step_after(pid);
          if failover_on_sent_err {
            last_err.get_or_insert(DriverErr::NoQuorum);
            continue;
          }
          return Err(last_err.unwrap_or(DriverErr::NoQuorum));
        }
        Ok(Err(
          err @ (RpcErr::Timeout
          | RpcErr::Closed
          | RpcErr::Transport(_)
          | RpcErr::Draining
          | RpcErr::Canceled),
        )) => {
          log::warn!(
            "witness peer[{pid}] rpc method {method_id} transport error on core {}: {err}",
            self.inner.core_idx
          );
          if !mp_has_live_control(&mp) {
            self.drop_conn(pid);
          }
          self.mark_fail(pid);
          step_after(pid);
          if failover_on_sent_err {
            last_err.get_or_insert(DriverErr::NoQuorum);
            continue;
          }
          return Err(last_err.unwrap_or(DriverErr::NoQuorum));
        }
        Ok(Err(err)) => {
          self.drop_conn(pid);
          return Err(DriverErr::Internal(err.to_string().into()));
        }
      }
    }
    Err(last_err.unwrap_or(DriverErr::NoQuorum))
  }
}
