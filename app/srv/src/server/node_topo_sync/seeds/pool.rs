//! Control-plane seed endpoint aggregation (`PlaneMask::CONTROL`), locality/subnet ordering,
//! and multi-path RPC pooling for [`super::SeedConnCache`].

use core::{cmp::Reverse, result::Result as CoreResult, time::Duration};
use std::{
  net::{IpAddr, SocketAddr},
  rc::Rc,
};

use anydb_cluster_topo::TopoSnapshot;
use anydb_spi_cluster::{MemberInfo, MemberState, NodeRoleMask};
use anydb_spi_type::{
  LinkScope, Locality, NodeEndpoint, NodeEndpointSet, NodeId, PlaneMask, offset_peer_addr,
};
use hio_exec::{join_all, timeout, try_now_ns};
use hio_rpc::{
  CallOpts, CallPlan, EcfBlestPathSelector, MAX_PATHS, MultiPathCfg, MultiPathRpcClient,
  NetClass as RpcNetClass, PathMeta, PathSlotView, PathState, Plane, PlaneMask as RpcPlaneMask,
  RpcErr, SchedMode,
};
use ihash::{HashMap, HashMapExt};

use super::{
  super::SeedRpcCallErr,
  SeedConnCache,
  dial::{SeedDialErr, SeedRpcConn, SeedTargetDialer, dial_seed_target},
};
use crate::{
  error::Result,
  server::{
    node::{resolve_net_class, spi_to_rpc_net_class},
    node_topo::SVC_TOPO,
  },
};

pub(in crate::server::node_topo_sync) const FAIL_COOLDOWN: Duration = Duration::from_millis(5_000);
pub(in crate::server::node_topo_sync) const PROBE_CONNECT_TIMEOUT: Duration =
  Duration::from_millis(350);

/// Key identifying one logical seed node (a cluster member or an unmatched static seed socket).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(in crate::server::node_topo_sync) enum SeedTargetKey {
  Member(NodeId),
  Addr(SocketAddr),
}

/// Ordered `PlaneMask::CONTROL` candidate pool for one seed node.
#[derive(Clone)]
pub(in crate::server) struct SeedTarget {
  pub(in crate::server::node_topo_sync) key: SeedTargetKey,
  locality: Option<Locality>,
  pub(in crate::server::node_topo_sync) metas: Vec<PathMeta>,
  first_seed_idx: usize,
}

pub(in crate::server::node_topo_sync) type DialTargetMeta = (PathMeta, SeedTargetDialer);
pub(in crate::server::node_topo_sync) type PreparedSeedDial = (
  Option<Rc<MultiPathRpcClient<SeedRpcConn>>>,
  Vec<DialTargetMeta>,
);

/// Request payload and timeout parameters for [`SeedConnCache::unary_target`].
pub(in crate::server::node_topo_sync) struct SeedUnaryReq<'a, Req> {
  pub(in crate::server::node_topo_sync) core_idx: usize,
  pub(in crate::server::node_topo_sync) method_id: u32,
  pub(in crate::server::node_topo_sync) req: &'a Req,
  pub(in crate::server::node_topo_sync) conn_timeout: Duration,
  pub(in crate::server::node_topo_sync) rpc_timeout: Duration,
}

fn seed_mp_cfg() -> MultiPathCfg {
  MultiPathCfg {
    fail_threshold: 1,
    control_sched: SchedMode::LowestRtt,
    ..MultiPathCfg::default()
  }
}

#[inline]
fn control_slot_matches(view: &PathSlotView, meta: &PathMeta) -> bool {
  view.state != PathState::CircuitOpen
    && view.meta.addr == meta.addr
    && view.meta.net_class == meta.net_class
    && view.meta.nic_group == meta.nic_group
}

#[inline]
pub(in crate::server::node_topo_sync) fn mp_has_live_control(
  mp: &MultiPathRpcClient<SeedRpcConn>,
) -> bool {
  mp.slot_views(Plane::Control)
    .iter()
    .any(|v| v.state != PathState::CircuitOpen)
}

#[inline]
fn net_class_rank(nc: RpcNetClass) -> u8 {
  match nc {
    RpcNetClass::Private => 0,
    RpcNetClass::Public => 1,
  }
}

fn scope_rank(scope: LinkScope) -> u8 {
  match scope {
    LinkScope::SameHost | LinkScope::SameRack | LinkScope::SameDc => 0,
    LinkScope::SameRegion => 1,
    LinkScope::CrossRegion => 2,
  }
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

fn subnet_tier(addr: SocketAddr, local_ips: &[IpAddr], seed_addrs: &[SocketAddr]) -> u8 {
  if !local_ips.is_empty() {
    if local_ips.iter().any(|&lip| same_subnet(addr.ip(), lip)) {
      return 0;
    }
    return 1;
  }
  if seed_addrs.iter().any(|&s| same_subnet(addr.ip(), s.ip())) {
    0
  } else {
    1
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

fn static_seed_meta(addr: SocketAddr, endpoints: Option<&NodeEndpointSet>) -> PathMeta {
  let nc = resolve_net_class(addr, endpoints, 2);
  PathMeta::new(addr)
    .with_net_class(spi_to_rpc_net_class(nc))
    .with_planes(RpcPlaneMask::CONTROL)
    .with_weight(100)
}

fn match_member_for_seed<'a>(
  seed: SocketAddr,
  members: &'a [MemberInfo],
  seed_node_map: &mut HashMap<SocketAddr, (NodeId, bool)>,
) -> Option<(&'a MemberInfo, bool)> {
  for m in members {
    if m.state == MemberState::Down {
      continue;
    }
    if m
      .endpoint_li
      .for_plane(PlaneMask::CONTROL)
      .any(|ep| ep.addr == seed)
    {
      seed_node_map.insert(seed, (m.id, false));
      return Some((m, false));
    }
  }
  for m in members {
    if m.state == MemberState::Down {
      continue;
    }
    if m.endpoint_li.for_plane(PlaneMask::CONTROL).any(|ep| {
      ep.plane.intersects(PlaneMask::DATA | PlaneMask::BULK) && offset_peer_addr(ep.addr, 2) == seed
    }) {
      seed_node_map.insert(seed, (m.id, true));
      return Some((m, true));
    }
  }
  if let Some(&(nid, offset_2)) = seed_node_map.get(&seed)
    && let Some(m) = members
      .iter()
      .find(|m| m.id == nid && m.state != MemberState::Down)
    && m.endpoint_li.for_plane(PlaneMask::CONTROL).next().is_some()
  {
    return Some((m, offset_2));
  }
  None
}

fn collect_member_control_metas(
  m: &MemberInfo,
  offset_2: bool,
  local_ips: &[IpAddr],
  seed_addrs: &[SocketAddr],
) -> Vec<PathMeta> {
  let mut raw: Vec<PathMeta> = m
    .endpoint_li
    .for_plane(PlaneMask::CONTROL)
    .map(|ep| endpoint_to_control_meta(ep, offset_2))
    .collect();
  raw.sort_by_key(|meta| {
    (
      net_class_rank(meta.net_class),
      subnet_tier(meta.addr, local_ips, seed_addrs),
      Reverse(meta.weight),
      meta.addr,
    )
  });
  let mut out = Vec::with_capacity(raw.len().min(MAX_PATHS));
  for meta in raw {
    if out.iter().any(|seen: &PathMeta| seen.addr == meta.addr) {
      continue;
    }
    out.push(meta);
    if out.len() >= MAX_PATHS {
      break;
    }
  }
  out
}

fn reconcile_existing_mp(
  existing: Rc<MultiPathRpcClient<SeedRpcConn>>,
  metas: &[PathMeta],
  fresh_conns: &[(SocketAddr, SeedRpcConn)],
) -> Option<Rc<MultiPathRpcClient<SeedRpcConn>>> {
  for (addr, _) in fresh_conns {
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
    return None;
  }
  existing
    .sync_paths(&active_metas, |m| {
      fresh_conns
        .iter()
        .find(|(a, _)| *a == m.addr)
        .map(|(_, c)| c.clone())
        .ok_or(RpcErr::Closed)
    })
    .ok()
    .map(|()| existing)
}

pub(in crate::server::node_topo_sync) fn build_or_update_mp(
  existing: Option<Rc<MultiPathRpcClient<SeedRpcConn>>>,
  metas: &[PathMeta],
  fresh_conns: &[(SocketAddr, SeedRpcConn)],
) -> Option<Rc<MultiPathRpcClient<SeedRpcConn>>> {
  if let Some(mp) = existing
    && let Some(updated) = reconcile_existing_mp(mp, metas, fresh_conns)
  {
    return Some(updated);
  }
  let created = Rc::new(MultiPathRpcClient::new(
    seed_mp_cfg(),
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

impl SeedConnCache {
  /// Records the local node identity for locality- and subnet-aware seed preference.
  pub(in crate::server::node_topo_sync) fn set_self_node(&mut self, self_node: NodeId) {
    self.self_node = Some(self_node);
  }

  /// Updates cached member `CONTROL` endpoints from the latest adopted topology snapshot
  /// and prunes stale `mp_map` entries for `Down`, removed, or promoted seed targets.
  pub(in crate::server::node_topo_sync) fn observe_snapshot(&mut self, snap: &TopoSnapshot) {
    if self
      .latest_snap
      .as_ref()
      .is_some_and(|prev| prev.ver > snap.ver)
    {
      return;
    }
    let mut active_members = HashMap::with_capacity(snap.member_li.len());
    for m in &snap.member_li {
      if m.state != MemberState::Down
        && m.endpoint_li.for_plane(PlaneMask::CONTROL).next().is_some()
      {
        active_members.insert(m.id, m);
      }
    }
    self.mp_map.retain(|key, _| match *key {
      SeedTargetKey::Member(nid) => active_members.contains_key(&nid),
      SeedTargetKey::Addr(addr) => {
        let promoted_by_map = self
          .seed_node_map
          .get(&addr)
          .is_some_and(|&(nid, _)| active_members.contains_key(&nid));
        let promoted_by_ep = active_members.values().any(|m| {
          m.endpoint_li.for_plane(PlaneMask::CONTROL).any(|ep| {
            ep.addr == addr
              || (ep.plane.intersects(PlaneMask::DATA | PlaneMask::BULK)
                && offset_peer_addr(ep.addr, 2) == addr)
          })
        });
        !promoted_by_map && !promoted_by_ep
      }
    });
    self.latest_snap = Some(snap.clone());
  }

  /// Aggregates `seed_addr_li` with `PlaneMask::CONTROL` endpoints from the latest topology,
  /// deduplicating per member and ranking by subnet/net-class/locality/weight.
  pub(in crate::server::node_topo_sync) fn resolve_seed_targets(
    &mut self,
    seed_addr_li: &[SocketAddr],
  ) -> Vec<SeedTarget> {
    let mut self_loc: Option<Locality> = None;
    let mut local_ips: Vec<IpAddr> = Vec::new();
    if let Some(ref snap) = self.latest_snap
      && let Some(self_id) = self.self_node
      && let Some(self_member) = snap.member_li.iter().find(|m| m.id == self_id)
    {
      self_loc = Some(self_member.locality);
      for ep in self_member.endpoint_li.for_plane(PlaneMask::CONTROL) {
        if !local_ips.contains(&ep.addr.ip()) {
          local_ips.push(ep.addr.ip());
        }
      }
    }

    let mut targets: Vec<SeedTarget> = Vec::with_capacity(seed_addr_li.len());
    let mut member_seeds: HashMap<NodeId, (usize, bool, Vec<SocketAddr>)> = HashMap::new();
    let mut member_order: Vec<NodeId> = Vec::new();

    for (seed_idx, &seed) in seed_addr_li.iter().enumerate() {
      if let Some(ref snap) = self.latest_snap
        && let Some((member, offset_2)) =
          match_member_for_seed(seed, &snap.member_li, &mut self.seed_node_map)
      {
        let entry = member_seeds.entry(member.id).or_insert_with(|| {
          member_order.push(member.id);
          (seed_idx, offset_2, Vec::new())
        });
        if !entry.2.contains(&seed) {
          entry.2.push(seed);
        }
        continue;
      }
      let key = SeedTargetKey::Addr(seed);
      if !targets.iter().any(|t| t.key == key) {
        targets.push(SeedTarget {
          key,
          locality: None,
          metas: vec![static_seed_meta(seed, self.endpoints.as_ref())],
          first_seed_idx: seed_idx,
        });
      }
    }

    if let Some(ref snap) = self.latest_snap {
      for nid in member_order {
        let Some((first_seed_idx, offset_2, seed_addrs)) = member_seeds.remove(&nid) else {
          continue;
        };
        let Some(member) = snap.member_li.iter().find(|m| m.id == nid) else {
          continue;
        };
        let metas = collect_member_control_metas(member, offset_2, &local_ips, &seed_addrs);
        if !metas.is_empty() {
          targets.push(SeedTarget {
            key: SeedTargetKey::Member(nid),
            locality: Some(member.locality),
            metas,
            first_seed_idx,
          });
        } else {
          for (off, seed) in seed_addrs.into_iter().enumerate() {
            let key = SeedTargetKey::Addr(seed);
            if !targets.iter().any(|t| t.key == key) {
              targets.push(SeedTarget {
                key,
                locality: Some(member.locality),
                metas: vec![static_seed_meta(seed, self.endpoints.as_ref())],
                first_seed_idx: first_seed_idx + off,
              });
            }
          }
        }
      }
    }

    targets.sort_by_key(|t| {
      let best_nc = t
        .metas
        .iter()
        .map(|m| net_class_rank(m.net_class))
        .min()
        .unwrap_or(1);
      let loc_rank = match (self_loc, t.locality) {
        (Some(s), Some(other)) => scope_rank(s.scope_to(&other)),
        _ => 1,
      };
      (
        !self.has_live_target(t),
        best_nc,
        loc_rank,
        t.first_seed_idx,
      )
    });
    self
      .mp_map
      .retain(|key, _| targets.iter().any(|t| t.key == *key));
    targets
  }

  /// Expands `seed_addr_li` into deduplicated `PlaneMask::CONTROL` socket addresses.
  #[cfg(feature = "role-kv")]
  pub(in crate::server::node_topo_sync) fn all_control_addrs(
    &mut self,
    seed_addr_li: &[SocketAddr],
  ) -> Vec<SocketAddr> {
    let targets = self.resolve_seed_targets(seed_addr_li);
    let mut out = Vec::with_capacity(seed_addr_li.len().max(targets.len()));
    for target in targets {
      for meta in target.metas {
        if !out.contains(&meta.addr) {
          out.push(meta.addr);
        }
      }
    }
    out
  }

  /// Returns `true` if `target` has at least one non-circuit-open `CONTROL` slot cached.
  pub(in crate::server::node_topo_sync) fn has_live_target(&self, target: &SeedTarget) -> bool {
    self
      .mp_map
      .get(&target.key)
      .is_some_and(|mp| mp_has_live_control(mp))
  }

  /// Drops cached control connections for closed `DATA` peers while guaranteeing
  /// at least one other open seed member remains live or outside cooldown.
  pub(in crate::server::node_topo_sync) fn deprioritize_closed_data_peers(
    &mut self,
    seed_addr_li: &[SocketAddr],
    self_node: NodeId,
    is_open: impl Fn(NodeId) -> bool,
    now_ns: u64,
  ) {
    let targets = self.resolve_seed_targets(seed_addr_li);
    let has_open_seed = targets.iter().any(|t| {
      matches!(t.key, SeedTargetKey::Member(id) if id != self_node && is_open(id))
        && (self.has_live_target(t) || !self.target_in_cooldown(t, now_ns))
    });
    if !has_open_seed {
      return;
    }
    for t in &targets {
      let SeedTargetKey::Member(id) = t.key else {
        continue;
      };
      if id == self_node || is_open(id) {
        continue;
      }
      let is_active_data = self.latest_snap.as_ref().is_some_and(|snap| {
        snap.member_li.iter().any(|m| {
          m.id == id && m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA)
        })
      });
      if !is_active_data {
        continue;
      }
      if let Some(mp) = self.mp_map.remove(&t.key) {
        for v in mp.slot_views(Plane::Control) {
          self.fail_until.arm(v.meta.addr, FAIL_COOLDOWN, (), now_ns);
        }
      }
      for meta in &t.metas {
        self.fail_until.arm(meta.addr, FAIL_COOLDOWN, (), now_ns);
      }
    }
  }

  /// Returns `true` when every candidate `CONTROL` endpoint of `target` is in failure cooldown.
  pub(in crate::server::node_topo_sync) fn target_in_cooldown(
    &self,
    target: &SeedTarget,
    now_ns: u64,
  ) -> bool {
    !self.has_live_target(target)
      && target
        .metas
        .iter()
        .all(|m| self.fail_until.is_active(&m.addr, now_ns))
  }

  pub(in crate::server::node_topo_sync) fn prepare_target_dial(
    &mut self,
    core_idx: usize,
    target: &SeedTarget,
    now_ns: u64,
  ) -> Result<PreparedSeedDial> {
    let mut existing = self.mp_map.get(&target.key).cloned();
    let mut missing = target.metas.clone();
    if let Some(mp) = existing.as_ref() {
      let views = mp.slot_views(Plane::Control);
      let has_stale = views
        .iter()
        .any(|v| !target.metas.iter().any(|m| control_slot_matches(v, m)));
      for v in &views {
        if !target.metas.iter().any(|m| control_slot_matches(v, m)) {
          if v.state == PathState::CircuitOpen {
            self.fail_until.arm(v.meta.addr, FAIL_COOLDOWN, (), now_ns);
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
    let dial_targets = self.prepare_dialers(core_idx, dial_metas)?;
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
    let fast_urgent = conn_timeout <= Duration::from_millis(250);
    if has_live
      && (dial_targets.is_empty() || fast_urgent)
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
      let res = dial_seed_target(dialer, meta, dial_timeout).await;
      (meta.addr, res)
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
          self.fail_until.arm(addr, FAIL_COOLDOWN, (), fail_ns);
          last_err = msg;
        }
      }
    }
    match build_or_update_mp(existing, &target.metas, &fresh_conns) {
      Some(mp) => {
        self.mp_map.insert(target.key, Rc::clone(&mp));
        Ok(mp)
      }
      None => {
        self.mp_map.remove(&target.key);
        Err(SeedDialErr::Transient(last_err))
      }
    }
  }

  /// Sends a unary `SVC_TOPO` RPC over `Plane::Control` with automatic failover across
  /// healthy and freshly dialed backup `CONTROL` endpoints of `target`.
  pub(in crate::server::node_topo_sync) async fn unary_target<Req, Resp>(
    &mut self,
    target: &SeedTarget,
    call: SeedUnaryReq<'_, Req>,
  ) -> CoreResult<Resp, SeedRpcCallErr>
  where
    Req: icode::Encode,
    Resp: for<'a> icode::Decode<'a>,
  {
    let SeedUnaryReq {
      core_idx,
      method_id,
      req,
      conn_timeout,
      rpc_timeout,
    } = call;
    let mut tried_addrs: Vec<SocketAddr> = Vec::new();
    for attempt in 0..2_u8 {
      let mp = match self
        .ensure_target_mp(core_idx, target, conn_timeout, &tried_addrs)
        .await
      {
        Ok(mp) => mp,
        Err(SeedDialErr::Fatal(err)) => return Err(SeedRpcCallErr::Fatal(err)),
        Err(SeedDialErr::Transient(err)) => return Err(SeedRpcCallErr::Retry(err, true)),
      };
      let views = mp.slot_views(Plane::Control);
      let mut call_addrs: Vec<SocketAddr> = Vec::with_capacity(views.len());
      for v in &views {
        if v.state != PathState::CircuitOpen {
          call_addrs.push(v.meta.addr);
          if !tried_addrs.contains(&v.meta.addr) {
            tried_addrs.push(v.meta.addr);
          }
        }
      }
      let healthy_cnt = call_addrs.len().max(1);
      let budget_timeout = if rpc_timeout <= Duration::from_millis(250) {
        rpc_timeout
      } else {
        rpc_timeout.saturating_mul(healthy_cnt.min(MAX_PATHS) as u32)
      };
      let outer_timeout = budget_timeout.saturating_add(Duration::from_millis(50));
      let plan = CallPlan::new(Plane::Control);
      let opts = CallOpts::default().with_timeout(budget_timeout);
      match timeout(
        outer_timeout,
        mp.unary_with_plan(plan, SVC_TOPO, method_id, req, opts),
      )
      .await
      {
        Ok(Ok(resp)) => {
          for v in mp.slot_views(Plane::Control) {
            if v.state != PathState::CircuitOpen {
              self.fail_until.remove(&v.meta.addr);
            }
          }
          return Ok(resp);
        }
        Ok(Err(err @ (RpcErr::Status { .. } | RpcErr::Codec(_)))) => {
          return Err(SeedRpcCallErr::Retry(err.to_string(), false));
        }
        Ok(Err(err)) => {
          self.retire_failed_slots(target.key, &mp, &call_addrs);
          let now_ns = try_now_ns().unwrap_or_default();
          let has_untried = target
            .metas
            .iter()
            .any(|m| !tried_addrs.contains(&m.addr) && !self.fail_until.is_active(&m.addr, now_ns));
          if attempt == 0 && has_untried {
            continue;
          }
          return Err(SeedRpcCallErr::Retry(err.to_string(), true));
        }
        Err(_) => {
          self.retire_failed_slots(target.key, &mp, &call_addrs);
          let now_ns = try_now_ns().unwrap_or_default();
          let has_untried = target
            .metas
            .iter()
            .any(|m| !tried_addrs.contains(&m.addr) && !self.fail_until.is_active(&m.addr, now_ns));
          if attempt == 0 && has_untried {
            continue;
          }
          return Err(SeedRpcCallErr::Retry(String::from("RPC timed out"), true));
        }
      }
    }
    Err(SeedRpcCallErr::Retry(
      String::from("seed RPC exhausted candidates"),
      true,
    ))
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
        self.fail_until.arm(v.meta.addr, FAIL_COOLDOWN, (), fail_ns);
      }
    }
    for &addr in attempted_addrs {
      let _ = mp.remove_path(addr);
      self.fail_until.arm(addr, FAIL_COOLDOWN, (), fail_ns);
    }
    if !mp_has_live_control(mp) {
      self.mp_map.remove(&key);
    }
  }

  pub(in crate::server::node_topo_sync) fn invalidate_target(&mut self, target: &SeedTarget) {
    let fail_ns = try_now_ns().unwrap_or_default();
    if let Some(mp) = self.mp_map.remove(&target.key) {
      for v in mp.slot_views(Plane::Control) {
        self.fail_until.arm(v.meta.addr, FAIL_COOLDOWN, (), fail_ns);
      }
    } else if let Some(first) = target.metas.first() {
      self.fail_until.arm(first.addr, FAIL_COOLDOWN, (), fail_ns);
    }
  }
}
