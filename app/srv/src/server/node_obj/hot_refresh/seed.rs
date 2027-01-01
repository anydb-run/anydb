//! Seed `SVC_TOPO` RPC multi-path cache and long-poll helpers for `node_obj` endpoint hot refresh.

use core::{cmp::Reverse, fmt::Display, result::Result as CoreResult, time::Duration};
use std::{
  net::{IpAddr, SocketAddr},
  rc::Rc,
};

use anydb_cluster_topo::{TopoDelta, TopoOp, TopoSnapshot, WireTopoDelta};
use anydb_runtime_meta::ResolvedPeerMtlsCfg;
use anydb_spi_cluster::{MemberInfo, MemberState};
use anydb_spi_type::{NodeEndpoint, NodeEndpointSet, NodeId, PlaneMask, offset_peer_addr};
use hio::PlatDriver;
#[cfg(feature = "quic-mtls")]
use hio::current_net_core;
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
use ihash::{HashMap, HashMapExt};

use super::super::super::{
  node::{resolve_net_class, spi_to_rpc_net_class},
  node_topo::{SVC_TOPO, TopoSyncPayload, WireSyncResp},
  node_topo_sync::{
    SeedRpcCallErr, SeedTargetCall, TopoSeedPollOutcome, TopoSeedPollReq, TopoSeedPollSource,
    poll_topo_seed_once,
  },
};
#[cfg(not(feature = "quic-mtls"))]
use super::super::rpc::ec_pool_endpoint_for;
#[cfg(not(feature = "quic-mtls"))]
use super::ensure_refresh_mtls_allowed;
use crate::error::{Error, Result};
#[cfg(feature = "quic-mtls")]
use crate::server::node::rpc_to_spi_net_class;
#[cfg(feature = "quic-mtls")]
use crate::server::peer_mtls::{DEFAULT_PEER_ALPN, PeerClientEndpoint, PeerTransportCfg};

const SEED_CONNECT_TIMEOUT: Duration = Duration::from_millis(800);
const PROBE_CONNECT_TIMEOUT: Duration = Duration::from_millis(250);
const SEED_FAIL_COOLDOWN: Duration = Duration::from_millis(1_000);

#[cfg(feature = "quic-mtls")]
type SeedRpcConn = PeerRpcConn<PlatDriver>;
#[cfg(not(feature = "quic-mtls"))]
type SeedRpcConn = PlainConn<PlatDriver>;
type SeedDialPlan = (
  Option<Rc<MultiPathRpcClient<SeedRpcConn>>>,
  Vec<(PathMeta, SeedDialer)>,
);

/// Logical key identifying a cached `SVC_TOPO` seed target.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum SeedTargetKey {
  Member(NodeId),
  Addr(SocketAddr),
}

/// Ordered `PlaneMask::CONTROL` candidate pool for one seed node.
#[derive(Clone)]
pub(super) struct SeedTarget {
  key: SeedTargetKey,
  metas: Vec<PathMeta>,
  first_seed_idx: usize,
}

#[derive(Clone)]
enum SeedDialer {
  #[cfg(feature = "quic-mtls")]
  Peer(Rc<PeerClientEndpoint<PlatDriver>>),
  #[cfg(not(feature = "quic-mtls"))]
  Plain(Rc<PlainEndpoint<PlatDriver>>),
}

enum SeedDialErr {
  Fatal(Error),
  Transient(String),
}

#[inline]
fn control_slot_matches(v: &PathSlotView, m: &PathMeta) -> bool {
  v.state != PathState::CircuitOpen
    && v.meta.addr == m.addr
    && v.meta.net_class == m.net_class
    && v.meta.nic_group == m.nic_group
}

#[inline]
fn mp_has_live_control(mp: &MultiPathRpcClient<SeedRpcConn>) -> bool {
  mp.slot_views(Plane::Control)
    .iter()
    .any(|v| v.state != PathState::CircuitOpen)
}

fn same_subnet(a: IpAddr, b: IpAddr) -> bool {
  match (a, b) {
    (IpAddr::V4(va), IpAddr::V4(vb)) => {
      (va.is_loopback() && vb.is_loopback()) || va.octets()[..3] == vb.octets()[..3]
    }
    (IpAddr::V6(va), IpAddr::V6(vb)) => {
      (va.is_loopback() && vb.is_loopback()) || va.segments()[..4] == vb.segments()[..4]
    }
    _ => false,
  }
}

fn endpoint_to_control_meta(ep: &NodeEndpoint, offset_2: bool) -> PathMeta {
  let addr = if offset_2 && ep.plane.intersects(PlaneMask::DATA | PlaneMask::BULK) {
    offset_peer_addr(ep.addr, 2)
  } else {
    ep.addr
  };
  let mut planes = RpcPlaneMask::CONTROL;
  if ep.plane.contains(PlaneMask::DATA) {
    planes = planes.union(RpcPlaneMask::DATA);
  }
  if ep.plane.contains(PlaneMask::BULK) {
    planes = planes.union(RpcPlaneMask::BULK);
  }
  PathMeta::new(addr)
    .with_net_class(spi_to_rpc_net_class(ep.net_class))
    .with_planes(planes)
    .with_nic_group(ep.nic_group)
    .with_weight(ep.weight)
}

fn push_static_target(
  targets: &mut Vec<SeedTarget>,
  seed: SocketAddr,
  idx: usize,
  eps: Option<&NodeEndpointSet>,
) {
  let key = SeedTargetKey::Addr(seed);
  if !targets.iter().any(|t| t.key == key) {
    let nc = spi_to_rpc_net_class(resolve_net_class(seed, eps, 2));
    let meta = PathMeta::new(seed)
      .with_net_class(nc)
      .with_planes(RpcPlaneMask::CONTROL)
      .with_weight(100);
    targets.push(SeedTarget {
      key,
      metas: vec![meta],
      first_seed_idx: idx,
    });
  }
}

fn control_ep_matches_seed(ep: &NodeEndpoint, seed: SocketAddr, offset_2: bool) -> bool {
  if !offset_2 {
    ep.addr == seed
  } else {
    ep.plane.intersects(PlaneMask::DATA | PlaneMask::BULK) && offset_peer_addr(ep.addr, 2) == seed
  }
}

fn match_member_for_seed<'a>(
  seed: SocketAddr,
  members: &'a HashMap<NodeId, MemberInfo>,
  seed_node_map: &mut HashMap<SocketAddr, (NodeId, bool)>,
) -> Option<(&'a MemberInfo, bool)> {
  for offset_2 in [false, true] {
    for m in members.values().filter(|m| m.state != MemberState::Down) {
      if m
        .endpoint_li
        .for_plane(PlaneMask::CONTROL)
        .any(|ep| control_ep_matches_seed(ep, seed, offset_2))
      {
        seed_node_map.insert(seed, (m.id, offset_2));
        return Some((m, offset_2));
      }
    }
  }
  let &(nid, offset_2) = seed_node_map.get(&seed)?;
  let m = members.get(&nid).filter(|m| m.state != MemberState::Down)?;
  m.endpoint_li
    .for_plane(PlaneMask::CONTROL)
    .next()
    .map(|_| (m, offset_2))
}

fn collect_member_control_metas(
  m: &MemberInfo,
  offset_2: bool,
  seed_addrs: &[SocketAddr],
) -> Vec<PathMeta> {
  let mut raw: Vec<PathMeta> = m
    .endpoint_li
    .for_plane(PlaneMask::CONTROL)
    .map(|ep| endpoint_to_control_meta(ep, offset_2))
    .collect();
  raw.sort_by_key(|meta| {
    let subnet = u8::from(
      !seed_addrs
        .iter()
        .any(|&s| same_subnet(meta.addr.ip(), s.ip())),
    );
    (
      u8::from(meta.net_class != RpcNetClass::Private),
      subnet,
      Reverse(meta.weight),
      meta.addr,
    )
  });
  let mut out: Vec<PathMeta> = Vec::with_capacity(raw.len().min(MAX_PATHS));
  for meta in raw {
    if out.len() < MAX_PATHS && !out.iter().any(|s| s.addr == meta.addr) {
      out.push(meta);
    }
  }
  out
}

fn build_or_update_mp(
  existing: Option<Rc<MultiPathRpcClient<SeedRpcConn>>>,
  metas: &[PathMeta],
  fresh_conns: &[(SocketAddr, SeedRpcConn)],
) -> Option<Rc<MultiPathRpcClient<SeedRpcConn>>> {
  if let Some(mp) = existing {
    for (addr, _) in fresh_conns {
      let _ = mp.remove_path(*addr);
    }
    let views = mp.slot_views(Plane::Control);
    let active: Vec<PathMeta> = metas
      .iter()
      .copied()
      .filter(|m| {
        fresh_conns.iter().any(|(a, _)| *a == m.addr)
          || views.iter().any(|v| control_slot_matches(v, m))
      })
      .collect();
    let dial_fresh = |m: &PathMeta| {
      fresh_conns
        .iter()
        .find(|(a, _)| *a == m.addr)
        .map(|(_, c)| c.clone())
        .ok_or(RpcErr::Closed)
    };
    if !active.is_empty() && mp.sync_paths(&active, dial_fresh).is_ok() {
      return Some(mp);
    }
  }
  let created = Rc::new(MultiPathRpcClient::new(
    MultiPathCfg {
      fail_threshold: 1,
      control_sched: SchedMode::LowestRtt,
      ..MultiPathCfg::default()
    },
    EcfBlestPathSelector::new(),
  ));
  let mut added = 0_usize;
  for meta in metas {
    if let Some((_, conn)) = fresh_conns.iter().find(|(a, _)| *a == meta.addr)
      && created.add_path(*meta, conn.clone()).is_ok()
    {
      added += 1;
    }
  }
  (added > 0).then_some(created)
}

fn dial_err(addr: SocketAddr, msg: impl Display) -> SeedDialErr {
  SeedDialErr::Transient(format!("seed `{addr}` {msg}"))
}

async fn dial_seed_meta(
  dialer: SeedDialer,
  meta: PathMeta,
  dur: Duration,
) -> CoreResult<SeedRpcConn, SeedDialErr> {
  #[cfg(feature = "quic-mtls")]
  {
    let SeedDialer::Peer(ep) = dialer;
    let nc = rpc_to_spi_net_class(meta.net_class);
    match timeout(dur, ep.connect_addr(meta.addr, nc, true)).await {
      Ok(Ok(conn)) => Ok(conn),
      Ok(Err(err @ Error::Invalid(_))) => Err(SeedDialErr::Fatal(err)),
      Ok(Err(err)) => Err(dial_err(meta.addr, err)),
      Err(_) => Err(dial_err(meta.addr, "timed out")),
    }
  }
  #[cfg(not(feature = "quic-mtls"))]
  {
    if meta.net_class == RpcNetClass::Public {
      return Err(SeedDialErr::Fatal(Error::Invalid(String::from(
        "NetClass::Public seed link requires the `quic-mtls` feature",
      ))));
    }
    let SeedDialer::Plain(ep) = dialer;
    match timeout(dur, ep.connect(meta.addr)).await {
      Ok(Ok(conn)) => Ok(conn),
      Ok(Err(err)) => Err(dial_err(meta.addr, err)),
      Err(_) => Err(dial_err(meta.addr, "timed out")),
    }
  }
}

pub(super) struct ObjSeedConnCache {
  #[cfg(feature = "quic-mtls")]
  endpoint: Rc<PeerClientEndpoint<PlatDriver>>,
  #[cfg(not(feature = "quic-mtls"))]
  v4_ep: Option<Rc<PlainEndpoint<PlatDriver>>>,
  #[cfg(not(feature = "quic-mtls"))]
  v6_ep: Option<Rc<PlainEndpoint<PlatDriver>>>,
  endpoints: Option<NodeEndpointSet>,
  mp_map: HashMap<SeedTargetKey, Rc<MultiPathRpcClient<SeedRpcConn>>>,
  fail_until: KeyedCooldown<SocketAddr>,
  members: HashMap<NodeId, MemberInfo>,
  seed_node_map: HashMap<SocketAddr, (NodeId, bool)>,
  latest_ver: u64,
}

impl ObjSeedConnCache {
  pub(super) fn new(core_idx: usize, peer_mtls: Option<&ResolvedPeerMtlsCfg>) -> Result<Self> {
    #[cfg(feature = "quic-mtls")]
    let transport = {
      let hs = SEED_CONNECT_TIMEOUT;
      let mut t = PeerTransportCfg::from_resolved(core_idx, peer_mtls, DEFAULT_PEER_ALPN)?;
      t.plain_cfg = t.plain_cfg.with_handshake_timeout(hs);
      let ep_cfg = t.endpoint_cfg.clone().with_handshake_timeout(hs);
      t.with_endpoint_cfg(ep_cfg)
    };
    #[cfg(not(feature = "quic-mtls"))]
    {
      let _ = core_idx;
      ensure_refresh_mtls_allowed(peer_mtls)?;
    }
    Ok(Self {
      #[cfg(feature = "quic-mtls")]
      endpoint: Rc::new(PeerClientEndpoint::new(current_net_core(), transport)),
      #[cfg(not(feature = "quic-mtls"))]
      v4_ep: None,
      #[cfg(not(feature = "quic-mtls"))]
      v6_ep: None,
      endpoints: None,
      mp_map: HashMap::new(),
      fail_until: KeyedCooldown::new(),
      members: HashMap::new(),
      seed_node_map: HashMap::new(),
      latest_ver: 0,
    })
  }

  pub(super) fn clear(&mut self) {
    self.mp_map.clear();
    self.fail_until.clear();
    #[cfg(not(feature = "quic-mtls"))]
    {
      self.v4_ep = None;
      self.v6_ep = None;
    }
  }

  fn has_live_target(&self, target: &SeedTarget) -> bool {
    self
      .mp_map
      .get(&target.key)
      .is_some_and(|mp| mp_has_live_control(mp))
  }

  fn prune_mp_map(&mut self) {
    let is_live = |m: &MemberInfo| {
      m.state != MemberState::Down && m.endpoint_li.for_plane(PlaneMask::CONTROL).next().is_some()
    };
    self.mp_map.retain(|key, _| match *key {
      SeedTargetKey::Member(nid) => self.members.get(&nid).is_some_and(is_live),
      SeedTargetKey::Addr(addr) => {
        let by_map = self
          .seed_node_map
          .get(&addr)
          .and_then(|&(nid, _)| self.members.get(&nid))
          .is_some_and(is_live);
        let by_ep = self.members.values().filter(|m| is_live(m)).any(|m| {
          m.endpoint_li.for_plane(PlaneMask::CONTROL).any(|ep| {
            control_ep_matches_seed(ep, addr, false) || control_ep_matches_seed(ep, addr, true)
          })
        });
        !by_map && !by_ep
      }
    });
  }

  fn observe_wire_deltas(&mut self, wire_deltas: &[WireTopoDelta]) {
    let mut touched = false;
    for delta in wire_deltas
      .iter()
      .filter_map(|w| TopoDelta::from_wire(w.clone()).ok())
    {
      self.latest_ver = self.latest_ver.max(delta.ver.0);
      for op in delta.op_li {
        let TopoOp::UpsertMember {
          id,
          incarnation,
          locality,
          endpoint_li,
          state,
          roles,
          ready_roles,
          last_seen_ms,
        } = op
        else {
          continue;
        };
        if self.members.get(&id).is_none_or(|cur| {
          incarnation > cur.incarnation || (incarnation == cur.incarnation && delta.ver > cur.ver)
        }) {
          self.members.insert(
            id,
            MemberInfo {
              id,
              incarnation,
              locality,
              endpoint_li,
              state,
              roles,
              ready_roles,
              ver: delta.ver,
              last_seen_ms,
            },
          );
          touched = true;
        }
      }
    }
    if touched {
      self.prune_mp_map();
    }
  }

  fn prepare_target_dial(
    &mut self,
    core_idx: usize,
    target: &SeedTarget,
    now_ns: u64,
  ) -> Result<SeedDialPlan> {
    let (mut existing, mut missing) = (self.mp_map.get(&target.key).cloned(), target.metas.clone());
    if let Some(mp) = existing.as_ref() {
      let mut has_stale = false;
      for v in mp.slot_views(Plane::Control) {
        if !target.metas.iter().any(|m| control_slot_matches(&v, m)) {
          has_stale = true;
          if v.state == PathState::CircuitOpen {
            self.arm_fail(v.meta.addr, now_ns);
          }
          let _ = mp.remove_path(v.meta.addr);
        }
      }
      if has_stale && !mp_has_live_control(mp) {
        self.mp_map.remove(&target.key);
        existing = None;
      } else {
        let live_views = mp.slot_views(Plane::Control);
        missing.retain(|m| !live_views.iter().any(|v| control_slot_matches(v, m)));
      }
    }
    let has_live = existing.as_ref().is_some_and(|mp| mp_has_live_control(mp));
    let mut dial_metas: Vec<PathMeta> = missing
      .iter()
      .copied()
      .filter(|m| !self.fail_until.is_active(&m.addr, now_ns))
      .collect();
    if !has_live && dial_metas.is_empty() && !missing.is_empty() {
      dial_metas = missing;
    }
    #[cfg(feature = "quic-mtls")]
    let dial_targets = {
      let _ = core_idx;
      dial_metas
        .into_iter()
        .map(|m| (m, SeedDialer::Peer(Rc::clone(&self.endpoint))))
        .collect()
    };
    #[cfg(not(feature = "quic-mtls"))]
    let dial_targets = {
      if dial_metas
        .iter()
        .any(|m| m.net_class == RpcNetClass::Public)
      {
        return Err(Error::Invalid(String::from(
          "NetClass::Public seed link requires the `quic-mtls` feature",
        )));
      }
      let (v4, v6) = (&mut self.v4_ep, &mut self.v6_ep);
      dial_metas
        .into_iter()
        .map(|meta| {
          let ep = ec_pool_endpoint_for(meta.addr, core_idx, SEED_CONNECT_TIMEOUT, v4, v6)?;
          Ok((meta, SeedDialer::Plain(ep)))
        })
        .collect::<Result<Vec<_>>>()?
    };
    Ok((existing, dial_targets))
  }

  async fn ensure_target_mp(
    &mut self,
    core_idx: usize,
    target: &SeedTarget,
    conn_timeout: Duration,
    skip_addrs: &[SocketAddr],
  ) -> CoreResult<Rc<MultiPathRpcClient<SeedRpcConn>>, SeedDialErr> {
    let now_ns = try_now_ns().unwrap_or_default();
    let (existing, mut dial_targets) = self
      .prepare_target_dial(core_idx, target, now_ns)
      .map_err(SeedDialErr::Fatal)?;
    dial_targets.retain(|(m, _)| !skip_addrs.contains(&m.addr));
    let has_live = existing.as_ref().is_some_and(|mp| mp_has_live_control(mp));
    if has_live
      && (dial_targets.is_empty() || conn_timeout <= Duration::from_millis(250))
      && let Some(mp) = existing
    {
      return Ok(mp);
    }
    if dial_targets.is_empty() {
      return existing.ok_or_else(|| {
        SeedDialErr::Transient(String::from("no control endpoints available for seed"))
      });
    }
    let dial_timeout = if has_live {
      conn_timeout.min(PROBE_CONNECT_TIMEOUT)
    } else {
      conn_timeout
    };
    let outcomes = join_all(dial_targets.into_iter().map(|(meta, dialer)| async move {
      (meta.addr, dial_seed_meta(dialer, meta, dial_timeout).await)
    }))
    .await;
    let mut fresh_conns = Vec::new();
    let mut last_err = String::from("seed connect failed");
    let fail_ns = try_now_ns().unwrap_or_default();
    for (addr, res) in outcomes {
      match res {
        Ok(conn) => {
          self.fail_until.remove(&addr);
          fresh_conns.push((addr, conn));
        }
        Err(SeedDialErr::Fatal(err)) => return Err(SeedDialErr::Fatal(err)),
        Err(SeedDialErr::Transient(msg)) => {
          self.arm_fail(addr, fail_ns);
          last_err = msg;
        }
      }
    }
    build_or_update_mp(existing, &target.metas, &fresh_conns)
      .inspect(|mp| {
        self.mp_map.insert(target.key, Rc::clone(mp));
      })
      .ok_or_else(|| {
        self.mp_map.remove(&target.key);
        SeedDialErr::Transient(last_err)
      })
  }

  fn arm_fail(&mut self, addr: SocketAddr, now_ns: u64) {
    self.fail_until.arm(addr, SEED_FAIL_COOLDOWN, (), now_ns);
  }

  fn retire_failed_slots(
    &mut self,
    key: SeedTargetKey,
    mp: &Rc<MultiPathRpcClient<SeedRpcConn>>,
    attempted_addrs: &[SocketAddr],
  ) {
    let fail_ns = try_now_ns().unwrap_or_default();
    for v in mp.slot_views(Plane::Control) {
      if v.state == PathState::CircuitOpen {
        let _ = mp.remove_path(v.meta.addr);
        self.arm_fail(v.meta.addr, fail_ns);
      }
    }
    for &addr in attempted_addrs {
      let _ = mp.remove_path(addr);
      self.arm_fail(addr, fail_ns);
    }
    if !mp_has_live_control(mp) {
      self.mp_map.remove(&key);
    }
  }
}

pub(super) async fn poll_topo_seeds(
  cache: &mut ObjSeedConnCache,
  req: TopoSeedPollReq<'_>,
  seed_cursor: &mut usize,
) -> Option<TopoSyncPayload> {
  if let Some(eps) = req.endpoints {
    cache.endpoints = Some(eps.clone());
  }
  match poll_topo_seed_once(cache, req, seed_cursor).await {
    TopoSeedPollOutcome::Payload(payload) => Some(*payload),
    TopoSeedPollOutcome::Failed => None,
  }
}

impl TopoSeedPollSource for ObjSeedConnCache {
  type Target = SeedTarget;

  fn poll_seed_targets(&mut self, seed_addrs: &[SocketAddr]) -> Vec<SeedTarget> {
    let mut targets: Vec<SeedTarget> = Vec::with_capacity(seed_addrs.len());
    let mut member_seeds: HashMap<NodeId, (usize, bool, Vec<SocketAddr>)> = HashMap::new();
    let mut member_order: Vec<NodeId> = Vec::new();
    for (seed_idx, &seed) in seed_addrs.iter().enumerate() {
      if let Some((member, offset_2)) =
        match_member_for_seed(seed, &self.members, &mut self.seed_node_map)
      {
        let e = member_seeds.entry(member.id).or_insert_with(|| {
          member_order.push(member.id);
          (seed_idx, offset_2, Vec::new())
        });
        if !e.2.contains(&seed) {
          e.2.push(seed);
        }
      } else {
        push_static_target(&mut targets, seed, seed_idx, self.endpoints.as_ref());
      }
    }
    for nid in member_order {
      let (Some((first_seed_idx, offset_2, addrs)), Some(member)) =
        (member_seeds.remove(&nid), self.members.get(&nid))
      else {
        continue;
      };
      let metas = collect_member_control_metas(member, offset_2, &addrs);
      if !metas.is_empty() {
        targets.push(SeedTarget {
          key: SeedTargetKey::Member(nid),
          metas,
          first_seed_idx,
        });
      } else {
        for (off, seed) in addrs.into_iter().enumerate() {
          push_static_target(
            &mut targets,
            seed,
            first_seed_idx + off,
            self.endpoints.as_ref(),
          );
        }
      }
    }
    targets.sort_by_key(|t| {
      let best_nc = t
        .metas
        .iter()
        .map(|m| u8::from(m.net_class != RpcNetClass::Private))
        .min()
        .unwrap_or(1);
      (!self.has_live_target(t), best_nc, t.first_seed_idx)
    });
    self
      .mp_map
      .retain(|k, _| targets.iter().any(|t| t.key == *k));
    targets
  }

  fn poll_target_in_cooldown(&self, target: &SeedTarget, now_ns: u64) -> bool {
    !self.has_live_target(target)
      && target
        .metas
        .iter()
        .all(|m| self.fail_until.is_active(&m.addr, now_ns))
  }

  fn poll_target_has_live(&self, target: &SeedTarget) -> bool {
    self.has_live_target(target)
  }

  fn observe_poll_snapshot(&mut self, snap: &TopoSnapshot) {
    if snap.ver.0 < self.latest_ver {
      return;
    }
    self.latest_ver = snap.ver.0;
    self.members = snap.member_li.iter().map(|m| (m.id, m.clone())).collect();
    self.prune_mp_map();
  }

  fn invalidate_payload_target(&mut self, target: &SeedTarget) {
    let fail_ns = try_now_ns().unwrap_or_default();
    if let Some(mp) = self.mp_map.remove(&target.key) {
      for v in mp.slot_views(Plane::Control) {
        self.arm_fail(v.meta.addr, fail_ns);
      }
    } else if let Some(first) = target.metas.first() {
      self.arm_fail(first.addr, fail_ns);
    }
  }

  async fn call_seed_target(
    &mut self,
    target: &SeedTarget,
    call: SeedTargetCall<'_>,
  ) -> CoreResult<WireSyncResp, SeedRpcCallErr> {
    if let Some(eps) = call.endpoints {
      self.endpoints = Some(eps.clone());
    }
    let conn_timeout = if call.req.wait_ms == 0 && call.wait_dur <= Duration::from_millis(250) {
      PROBE_CONNECT_TIMEOUT.min(call.wait_dur)
    } else {
      SEED_CONNECT_TIMEOUT.min(call.wait_dur)
    };
    let mut tried_addrs: Vec<SocketAddr> = Vec::new();
    for attempt in 0..2_u8 {
      let mp = match self
        .ensure_target_mp(call.core_idx, target, conn_timeout, &tried_addrs)
        .await
      {
        Ok(mp) => mp,
        Err(SeedDialErr::Fatal(err)) => return Err(SeedRpcCallErr::Fatal(err)),
        Err(SeedDialErr::Transient(err)) => return Err(SeedRpcCallErr::Retry(err, true)),
      };
      let call_addrs: Vec<SocketAddr> = mp
        .slot_views(Plane::Control)
        .into_iter()
        .filter(|v| v.state != PathState::CircuitOpen)
        .map(|v| {
          if !tried_addrs.contains(&v.meta.addr) {
            tried_addrs.push(v.meta.addr);
          }
          v.meta.addr
        })
        .collect();
      let budget = if call.wait_dur <= Duration::from_millis(250) {
        call.wait_dur
      } else {
        call
          .wait_dur
          .saturating_mul(call_addrs.len().clamp(1, MAX_PATHS) as u32)
      };
      let err_msg = match timeout(
        budget.saturating_add(Duration::from_millis(50)),
        mp.unary_with_plan(
          CallPlan::new(Plane::Control),
          SVC_TOPO,
          call.method_id,
          call.req,
          CallOpts::default().with_timeout(budget),
        ),
      )
      .await
      {
        Ok(Ok(wire)) => {
          let fail_ns = try_now_ns().unwrap_or_default();
          for v in mp.slot_views(Plane::Control) {
            if v.state == PathState::CircuitOpen {
              let _ = mp.remove_path(v.meta.addr);
              self.arm_fail(v.meta.addr, fail_ns);
            } else {
              self.fail_until.remove(&v.meta.addr);
            }
          }
          if !mp_has_live_control(&mp) {
            self.mp_map.remove(&target.key);
          }
          if let WireSyncResp::Deltas { ref delta_li, .. } = wire {
            self.observe_wire_deltas(delta_li);
          }
          return Ok(wire);
        }
        Ok(Err(err @ (RpcErr::Status { .. } | RpcErr::Codec(_)))) => {
          return Err(SeedRpcCallErr::Retry(err.to_string(), false));
        }
        Ok(Err(err)) => err.to_string(),
        Err(_) => String::from("seed RPC timed out"),
      };
      self.retire_failed_slots(target.key, &mp, &call_addrs);
      let now_ns = try_now_ns().unwrap_or_default();
      let has_untried = target
        .metas
        .iter()
        .any(|m| !tried_addrs.contains(&m.addr) && !self.fail_until.is_active(&m.addr, now_ns));
      if attempt == 0 && has_untried {
        continue;
      }
      return Err(SeedRpcCallErr::Retry(err_msg, true));
    }
    Err(SeedRpcCallErr::Retry(
      String::from("seed RPC exhausted candidates"),
      true,
    ))
  }
}
