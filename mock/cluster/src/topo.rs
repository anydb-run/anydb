//! Deterministic topology view and three-tier key router double.

use core::{cell::OnceCell, num::NonZeroU32};
use std::{collections::BTreeMap, rc::Rc};

use anydb_spi_cluster::{
  ClusterTopo, DriverErr, DriverResult, MemberCmd, MemberInfo, MemberState, NodeRoleMask,
  OverrideLease, OverrideTarget, RouteDecision, RouteOverrideSpi, RoutePriority, RouteSpi,
  TopoMutationSpi, TopoSpi,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer, colocation_shard_slice};
use byte_ancestor::PrefixIndex;
use ihash::{HashMap, HashMapExt};
use memento_hash::{NodeRing, bucket_in};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ShardOverrideEntry {
  owner: NodeId,
  epoch: Epoch,
  expire_ms: Option<DeadlineMs>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PrefixOverrideEntry {
  target_shard: ShardId,
  owner: NodeId,
  epoch: Epoch,
  expire_ms: Option<DeadlineMs>,
}

/// Deterministic in-memory implementation of [`TopoSpi`], [`TopoMutationSpi`], [`RouteSpi`], and [`RouteOverrideSpi`].
///
/// Routing precedence follows `PrefixOverride -> ShardOverride -> DefaultHash`.
pub struct MemTopoRouter {
  self_node: NodeId,
  shard_count: NonZeroU32,
  topo_ver: TopoVer,
  member_map: HashMap<NodeId, MemberInfo>,
  ring: Option<NodeRing>,
  prefix_override_map: BTreeMap<Vec<u8>, PrefixOverrideEntry>,
  prefix_index: OnceCell<PrefixIndex<PrefixOverrideEntry>>,
  prefix_tombstone_epoch: HashMap<Vec<u8>, Epoch>,
  shard_override_map: HashMap<ShardId, ShardOverrideEntry>,
  shard_max_epoch: HashMap<ShardId, Epoch>,
  cached_topo: Rc<ClusterTopo>,
}

impl MemTopoRouter {
  /// Constructs a router for `self_node` over `shard_count` virtual shards.
  pub fn new(self_node: NodeId, shard_count: u32) -> DriverResult<Self> {
    let nz = NonZeroU32::new(shard_count)
      .ok_or_else(|| DriverErr::InvalidInput("shard_count must be greater than zero".into()))?;
    Ok(Self {
      self_node,
      shard_count: nz,
      topo_ver: TopoVer(0),
      member_map: HashMap::new(),
      ring: None,
      prefix_override_map: BTreeMap::new(),
      prefix_index: OnceCell::new(),
      prefix_tombstone_epoch: HashMap::new(),
      shard_override_map: HashMap::new(),
      shard_max_epoch: HashMap::new(),
      cached_topo: Rc::new(ClusterTopo {
        ver: TopoVer(0),
        member_li: Rc::from([]),
      }),
    })
  }

  /// Computes the deterministic virtual shard identifier for `key`, respecting colocation headers.
  pub fn shard_for_key(&self, key: &[u8]) -> DriverResult<ShardId> {
    let route_slice = colocation_shard_slice(key)
      .map_err(|_| DriverErr::InvalidInput("invalid colocation key".into()))?;
    let bucket = bucket_in(route_slice, self.shard_count.get())
      .map_err(|_| DriverErr::InvalidInput("invalid shard_count".into()))?;
    Ok(ShardId(u64::from(bucket)))
  }

  fn sync_ring(&mut self, list: &[MemberInfo]) {
    let desired: Vec<memento_hash::NodeId> = list
      .iter()
      .filter(|member| member.is_role_routable(NodeRoleMask::DATA))
      .map(|member| memento_hash::NodeId(member.id.0))
      .collect();
    if desired.is_empty() {
      self.ring = None;
      return;
    }
    let Some(mut ring) = self.ring.take() else {
      self.ring = NodeRing::new(&desired).ok();
      return;
    };
    let prev_nodes = ring.active_node_li();
    // `NodeRing::remove_node` forbids removing the final node, so rebuild when disjoint.
    let has_overlap = prev_nodes
      .iter()
      .any(|node| desired.binary_search(node).is_ok());
    if !has_overlap {
      self.ring = NodeRing::new(&desired).ok();
      return;
    }
    for node in prev_nodes {
      if desired.binary_search(&node).is_err() {
        let _ = ring.remove_node(node);
      }
    }
    for node in desired {
      if !ring.contains(node) {
        let _ = ring.add_node(node);
      }
    }
    self.ring = Some(ring);
  }

  fn bump_ver(&mut self, member_changed: bool) -> TopoVer {
    self.topo_ver = TopoVer(self.topo_ver.0.saturating_add(1));
    let member_li = if member_changed {
      let mut list: Vec<MemberInfo> = self.member_map.values().cloned().collect();
      list.sort_unstable_by_key(|member| member.id);
      self.sync_ring(&list);
      Rc::from(list)
    } else {
      Rc::clone(&self.cached_topo.member_li)
    };
    self.cached_topo = Rc::new(ClusterTopo {
      ver: self.topo_ver,
      member_li,
    });
    self.topo_ver
  }

  fn is_routable(&self, id: NodeId) -> bool {
    self
      .member_map
      .get(&id)
      .is_some_and(|member| member.is_role_routable(NodeRoleMask::DATA))
  }

  fn check_ver(&self, expected_ver: TopoVer) -> DriverResult<()> {
    if self.topo_ver != expected_ver {
      return Err(DriverErr::StaleVer {
        expected: self.topo_ver,
        actual: expected_ver,
      });
    }
    Ok(())
  }

  fn check_shard_epoch(&self, shard: ShardId, epoch: Epoch) -> DriverResult<()> {
    if let Some(&cur) = self.shard_max_epoch.get(&shard)
      && epoch <= cur
    {
      return Err(DriverErr::StaleEpoch {
        expected: cur,
        actual: epoch,
      });
    }
    Ok(())
  }

  fn prefix_override_watermark(&self, prefix: &[u8], target_shard: ShardId) -> Option<Epoch> {
    let shard_ep = self.shard_max_epoch.get(&target_shard).copied();
    let active_ep = self
      .prefix_override_map
      .get(prefix)
      .map(|entry| entry.epoch);
    let tomb_ep = self.prefix_tombstone_epoch.get(prefix).copied();
    [shard_ep, active_ep, tomb_ep].into_iter().flatten().max()
  }

  fn match_prefix_override(&self, key: &[u8], now_ms: DeadlineMs) -> Option<PrefixOverrideEntry> {
    if self.prefix_override_map.is_empty() {
      return None;
    }
    if self.prefix_override_map.len() == 1 {
      let (prefix, entry) = self.prefix_override_map.first_key_value()?;
      return (entry.expire_ms.is_none_or(|exp| now_ms < exp) && key.starts_with(prefix))
        .then_some(*entry);
    }
    let index = self.prefix_index.get_or_init(|| {
      self
        .prefix_override_map
        .iter()
        .map(|(k, v)| (k, *v))
        .collect()
    });
    index
      .matching(key)
      .filter(|(_, entry)| entry.expire_ms.is_none_or(|exp| now_ms < exp))
      .last()
      .map(|(_, entry)| *entry)
  }

  fn default_owner(&self, shard: ShardId) -> DriverResult<NodeId> {
    let node = self
      .ring
      .as_ref()
      .ok_or_else(|| DriverErr::NotFound("no active data member".into()))?
      .route_shard(memento_hash::ShardId(shard.0));
    Ok(NodeId(node.0))
  }

  fn decision_for(
    &self,
    shard: ShardId,
    owner: NodeId,
    shard_epoch: Option<Epoch>,
  ) -> RouteDecision {
    RouteDecision {
      shard,
      owner,
      route_ver: self.topo_ver,
      shard_epoch,
      is_local: owner == self.self_node,
    }
  }
}

impl TopoSpi for MemTopoRouter {
  #[inline]
  fn snapshot(&self) -> Rc<ClusterTopo> {
    Rc::clone(&self.cached_topo)
  }

  #[inline]
  fn member(&self, id: NodeId) -> Option<&MemberInfo> {
    self.member_map.get(&id)
  }

  #[inline]
  fn topo_ver(&self) -> TopoVer {
    self.topo_ver
  }
}

impl TopoMutationSpi for MemTopoRouter {
  fn apply_member_cmd(&mut self, cmd: MemberCmd) -> DriverResult<TopoVer> {
    match cmd {
      MemberCmd::Join {
        node_id,
        incarnation,
        locality,
        endpoint_li,
        roles,
        now_ms,
      } => {
        endpoint_li
          .validate()
          .map_err(|e| DriverErr::InvalidInput(e.to_string().into()))?;
        if let Some(existing) = self.member_map.get(&node_id) {
          if existing.state != MemberState::Down {
            return Err(DriverErr::InvalidInput(
              format!("cannot join from state {:?}", existing.state).into(),
            ));
          }
          if incarnation <= existing.incarnation {
            return Err(DriverErr::InvalidInput(
              format!(
                "stale incarnation {incarnation}, current is {}",
                existing.incarnation
              )
              .into(),
            ));
          }
        }
        let next_ver = TopoVer(self.topo_ver.0.saturating_add(1));
        self.member_map.insert(
          node_id,
          MemberInfo {
            id: node_id,
            incarnation,
            locality,
            endpoint_li,
            state: MemberState::Joining,
            roles,
            ready_roles: NodeRoleMask::EMPTY,
            ver: next_ver,
            last_seen_ms: now_ms,
          },
        );
        Ok(self.bump_ver(true))
      }
      MemberCmd::UpdateEndpoints {
        node_id,
        incarnation,
        endpoint_li,
        expected_ver,
        now_ms,
      } => {
        endpoint_li
          .validate()
          .map_err(|e| DriverErr::InvalidInput(e.to_string().into()))?;
        let cur_ver = self.topo_ver;
        let info = self
          .member_map
          .get_mut(&node_id)
          .ok_or_else(|| DriverErr::NotFound(format!("member {node_id} not found").into()))?;
        if incarnation != info.incarnation {
          return Err(DriverErr::InvalidInput(
            format!(
              "stale incarnation {incarnation}, current is {}",
              info.incarnation
            )
            .into(),
          ));
        }
        if info.state == MemberState::Down {
          return Err(DriverErr::InvalidInput(
            "cannot update endpoints on a Down member".into(),
          ));
        }
        if cur_ver != expected_ver {
          return Err(DriverErr::StaleVer {
            expected: cur_ver,
            actual: expected_ver,
          });
        }
        if info.endpoint_li == endpoint_li {
          return Ok(cur_ver);
        }
        let next_ver = TopoVer(cur_ver.0.saturating_add(1));
        info.endpoint_li = endpoint_li;
        info.ver = next_ver;
        info.last_seen_ms = now_ms;
        Ok(self.bump_ver(true))
      }
      MemberCmd::Activate {
        node_id,
        incarnation,
        ready_roles,
        now_ms,
      } => {
        let next_ver = TopoVer(self.topo_ver.0.saturating_add(1));
        let info = self
          .member_map
          .get_mut(&node_id)
          .ok_or_else(|| DriverErr::NotFound(format!("member {node_id} not found").into()))?;
        if incarnation != info.incarnation {
          return Err(DriverErr::InvalidInput(
            format!(
              "stale incarnation {incarnation}, current is {}",
              info.incarnation
            )
            .into(),
          ));
        }
        if !matches!(info.state, MemberState::Joining | MemberState::Active) {
          return Err(DriverErr::InvalidInput(
            format!("cannot activate from state {:?}", info.state).into(),
          ));
        }
        if !info.roles.contains(ready_roles) {
          return Err(DriverErr::InvalidInput(
            "ready_roles exceed configured roles".into(),
          ));
        }
        info.state = MemberState::Active;
        info.ready_roles = ready_roles;
        info.ver = next_ver;
        info.last_seen_ms = now_ms;
        Ok(self.bump_ver(true))
      }
      MemberCmd::BeginDrain {
        node_id,
        incarnation,
        now_ms,
      } => {
        let next_ver = TopoVer(self.topo_ver.0.saturating_add(1));
        let info = self
          .member_map
          .get_mut(&node_id)
          .ok_or_else(|| DriverErr::NotFound(format!("member {node_id} not found").into()))?;
        if incarnation != info.incarnation {
          return Err(DriverErr::InvalidInput(
            format!(
              "stale incarnation {incarnation}, current is {}",
              info.incarnation
            )
            .into(),
          ));
        }
        if !info.state.can_transition_to(MemberState::Draining) {
          return Err(DriverErr::InvalidInput(
            format!("cannot drain from state {:?}", info.state).into(),
          ));
        }
        info.state = MemberState::Draining;
        info.ready_roles = NodeRoleMask::EMPTY;
        info.ver = next_ver;
        info.last_seen_ms = now_ms;
        Ok(self.bump_ver(true))
      }
      MemberCmd::MarkDown {
        node_id,
        incarnation,
        now_ms,
      } => {
        let next_ver = TopoVer(self.topo_ver.0.saturating_add(1));
        let info = self
          .member_map
          .get_mut(&node_id)
          .ok_or_else(|| DriverErr::NotFound(format!("member {node_id} not found").into()))?;
        if incarnation != info.incarnation {
          return Err(DriverErr::InvalidInput(
            format!(
              "stale incarnation {incarnation}, current is {}",
              info.incarnation
            )
            .into(),
          ));
        }
        if !info.state.can_transition_to(MemberState::Down) {
          return Err(DriverErr::InvalidInput(
            format!("cannot mark down from state {:?}", info.state).into(),
          ));
        }
        info.state = MemberState::Down;
        info.ready_roles = NodeRoleMask::EMPTY;
        info.ver = next_ver;
        info.last_seen_ms = now_ms;
        Ok(self.bump_ver(true))
      }
    }
  }

  fn heartbeat(
    &mut self,
    node_id: NodeId,
    incarnation: u64,
    now_ms: DeadlineMs,
  ) -> DriverResult<()> {
    let info = self
      .member_map
      .get_mut(&node_id)
      .ok_or_else(|| DriverErr::NotFound(format!("member {node_id} not found").into()))?;
    if incarnation != info.incarnation {
      return Err(DriverErr::InvalidInput(
        format!(
          "stale incarnation {incarnation}, current is {}",
          info.incarnation
        )
        .into(),
      ));
    }
    if info.state == MemberState::Down {
      return Err(DriverErr::InvalidInput(
        "cannot heartbeat a Down member".into(),
      ));
    }
    if now_ms > info.last_seen_ms {
      // Update probe timestamp in-place without invalidating the versioned ClusterTopo snapshot.
      info.last_seen_ms = now_ms;
    }
    Ok(())
  }
}

impl RouteSpi for MemTopoRouter {
  fn route_key(
    &self,
    key: &[u8],
    now_ms: DeadlineMs,
  ) -> DriverResult<(RouteDecision, RoutePriority)> {
    let shard = self.shard_for_key(key)?;
    if let Some(entry) = self.match_prefix_override(key, now_ms) {
      if !self.is_routable(entry.owner) {
        return Err(DriverErr::NotRoutable(entry.owner));
      }
      return Ok((
        self.decision_for(entry.target_shard, entry.owner, Some(entry.epoch)),
        RoutePriority::PrefixOverride,
      ));
    }
    if let Some(entry) = self
      .shard_override_map
      .get(&shard)
      .filter(|e| e.expire_ms.is_none_or(|exp| now_ms < exp))
    {
      if !self.is_routable(entry.owner) {
        return Err(DriverErr::NotRoutable(entry.owner));
      }
      return Ok((
        self.decision_for(shard, entry.owner, Some(entry.epoch)),
        RoutePriority::ShardOverride,
      ));
    }
    let owner = self.default_owner(shard)?;
    Ok((
      self.decision_for(shard, owner, None),
      RoutePriority::DefaultHash,
    ))
  }
}

impl RouteOverrideSpi for MemTopoRouter {
  fn set_prefix_override(
    &mut self,
    prefix: &[u8],
    target_shard: ShardId,
    lease: OverrideLease,
    expected_ver: TopoVer,
  ) -> DriverResult<TopoVer> {
    if prefix.is_empty() {
      return Err(DriverErr::InvalidInput(
        "override prefix cannot be empty".into(),
      ));
    }
    self.check_ver(expected_ver)?;
    if let Some(cur) = self.prefix_override_watermark(prefix, target_shard)
      && lease.epoch <= cur
    {
      return Err(DriverErr::StaleEpoch {
        expected: cur,
        actual: lease.epoch,
      });
    }
    self.prefix_tombstone_epoch.remove(prefix);
    self.shard_max_epoch.insert(target_shard, lease.epoch);
    let entry = PrefixOverrideEntry {
      target_shard,
      owner: lease.owner,
      epoch: lease.epoch,
      expire_ms: lease.expire_ms,
    };
    self.prefix_override_map.insert(prefix.to_vec(), entry);
    self.prefix_index.take();
    Ok(self.bump_ver(false))
  }

  fn set_shard_override(
    &mut self,
    shard: ShardId,
    lease: OverrideLease,
    expected_ver: TopoVer,
  ) -> DriverResult<TopoVer> {
    self.check_ver(expected_ver)?;
    self.check_shard_epoch(shard, lease.epoch)?;
    self.shard_max_epoch.insert(shard, lease.epoch);
    self.shard_override_map.insert(
      shard,
      ShardOverrideEntry {
        owner: lease.owner,
        epoch: lease.epoch,
        expire_ms: lease.expire_ms,
      },
    );
    Ok(self.bump_ver(false))
  }

  fn clear_override(
    &mut self,
    target: OverrideTarget<'_>,
    expected_ver: TopoVer,
  ) -> DriverResult<TopoVer> {
    if let OverrideTarget::Prefix(prefix) = target
      && prefix.is_empty()
    {
      return Err(DriverErr::InvalidInput(
        "override prefix cannot be empty".into(),
      ));
    }
    self.check_ver(expected_ver)?;
    match target {
      OverrideTarget::Prefix(prefix) => {
        let Some(removed) = self.prefix_override_map.remove(prefix) else {
          return Err(DriverErr::NotFound("prefix override not found".into()));
        };
        self.prefix_index.take();
        self
          .prefix_tombstone_epoch
          .insert(prefix.to_vec(), removed.epoch);
        self
          .shard_max_epoch
          .entry(removed.target_shard)
          .and_modify(|ep| *ep = (*ep).max(removed.epoch))
          .or_insert(removed.epoch);
        Ok(self.bump_ver(false))
      }
      OverrideTarget::Shard(shard) => {
        if self.shard_override_map.remove(&shard).is_none() {
          return Err(DriverErr::NotFound("shard override not found".into()));
        }
        Ok(self.bump_ver(false))
      }
    }
  }
}
