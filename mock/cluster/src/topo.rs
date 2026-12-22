//! Deterministic topology view and three-tier key router double.

use anydb_spi_cluster::{
  ClusterTopo, DriverErr, DriverResult, MemberInfo, MemberState, RouteDecision, RoutePriority,
  RouteSpi, TopoSpi,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use ihash::{HashMap, HashMapExt, hash64};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OverrideTarget {
  leader: NodeId,
  epoch: Epoch,
}

/// Deterministic in-memory implementation of [`TopoSpi`] and [`RouteSpi`].
///
/// Routing precedence follows `PrefixOverride -> ShardOverride -> DefaultHash`.
pub struct MemTopoRouter {
  self_node: NodeId,
  shard_count: u64,
  topo_ver: u64,
  epoch: Epoch,
  member_map: HashMap<NodeId, MemberInfo>,
  prefix_override_li: Vec<(Vec<u8>, OverrideTarget)>,
  shard_override_map: HashMap<ShardId, OverrideTarget>,
}

impl MemTopoRouter {
  /// Constructs a router for `self_node` over `shard_count` virtual shards.
  pub fn new(self_node: NodeId, shard_count: u64) -> Self {
    Self {
      self_node,
      shard_count: shard_count.max(1),
      topo_ver: 0,
      epoch: Epoch(0),
      member_map: HashMap::new(),
      prefix_override_li: Vec::new(),
      shard_override_map: HashMap::new(),
    }
  }

  /// Inserts or replaces a cluster member record and bumps the topology version.
  pub fn upsert_member(&mut self, info: MemberInfo) {
    if info.epoch > self.epoch {
      self.epoch = info.epoch;
    }
    self.member_map.insert(info.id, info);
    self.topo_ver = self.topo_ver.saturating_add(1);
  }

  /// Updates an existing member's lifecycle state, epoch, and heartbeat timestamp.
  pub fn set_member_state(
    &mut self,
    id: NodeId,
    state: MemberState,
    epoch: Epoch,
    now_ms: DeadlineMs,
  ) -> DriverResult<()> {
    let info = self
      .member_map
      .get_mut(&id)
      .ok_or_else(|| DriverErr::NotFound("cluster member not found".into()))?;
    if epoch < info.epoch {
      return Err(DriverErr::StaleEpoch {
        expected: info.epoch,
        actual: epoch,
      });
    }
    info.state = state;
    info.epoch = epoch;
    info.last_seen_ms = now_ms;
    if epoch > self.epoch {
      self.epoch = epoch;
    }
    self.topo_ver = self.topo_ver.saturating_add(1);
    Ok(())
  }

  /// Computes the deterministic virtual shard identifier for `key`.
  pub fn shard_for_key(&self, key: &[u8]) -> ShardId {
    ShardId(hash64(key) % self.shard_count)
  }

  fn is_routable(&self, id: NodeId) -> bool {
    self
      .member_map
      .get(&id)
      .is_none_or(|member| member.state != MemberState::Down)
  }

  fn match_prefix_override(&self, key: &[u8]) -> Option<OverrideTarget> {
    let mut best: Option<(usize, OverrideTarget)> = None;
    for (prefix, target) in &self.prefix_override_li {
      if key.starts_with(prefix) && self.is_routable(target.leader) {
        let len = prefix.len();
        if best.is_none_or(|(best_len, _)| len > best_len) {
          best = Some((len, *target));
        }
      }
    }
    best.map(|(_, target)| target)
  }

  fn default_owner(&self, shard: ShardId) -> DriverResult<NodeId> {
    let mut active_li: Vec<NodeId> = self
      .member_map
      .values()
      .filter(|member| member.state == MemberState::Active)
      .map(|member| member.id)
      .collect();
    active_li.sort_unstable();
    let Some(first_len) = usize::try_from(shard.0 % (active_li.len().max(1) as u64)).ok() else {
      return Err(DriverErr::Internal("shard index overflow".into()));
    };
    active_li
      .get(first_len)
      .copied()
      .ok_or_else(|| DriverErr::NotFound("no active cluster member".into()))
  }

  fn decision_for(&self, shard: ShardId, leader: NodeId, epoch: Epoch) -> RouteDecision {
    if leader == self.self_node {
      RouteDecision::Local(shard)
    } else {
      RouteDecision::Remote {
        shard,
        leader,
        epoch,
      }
    }
  }
}

impl TopoSpi for MemTopoRouter {
  async fn get_topo(&self) -> DriverResult<ClusterTopo> {
    let mut member_li: Vec<MemberInfo> = self.member_map.values().cloned().collect();
    member_li.sort_unstable_by_key(|member| member.id);
    Ok(ClusterTopo {
      ver: self.topo_ver,
      epoch: self.epoch,
      member_li,
    })
  }

  async fn member(&self, id: NodeId) -> DriverResult<Option<MemberInfo>> {
    Ok(self.member_map.get(&id).cloned())
  }

  fn topo_ver(&self) -> u64 {
    self.topo_ver
  }
}

impl RouteSpi for MemTopoRouter {
  async fn route_key(&self, key: &[u8]) -> DriverResult<(RouteDecision, RoutePriority)> {
    let shard = self.shard_for_key(key);
    if let Some(target) = self.match_prefix_override(key) {
      return Ok((
        self.decision_for(shard, target.leader, target.epoch),
        RoutePriority::PrefixOverride,
      ));
    }
    if let Some(target) = self.shard_override_map.get(&shard)
      && self.is_routable(target.leader)
    {
      return Ok((
        self.decision_for(shard, target.leader, target.epoch),
        RoutePriority::ShardOverride,
      ));
    }
    let leader = self.default_owner(shard)?;
    Ok((
      self.decision_for(shard, leader, self.epoch),
      RoutePriority::DefaultHash,
    ))
  }

  async fn set_prefix_override(
    &mut self,
    prefix: &[u8],
    leader: NodeId,
    epoch: Epoch,
  ) -> DriverResult<()> {
    let target = OverrideTarget { leader, epoch };
    if let Some((_, existing)) = self
      .prefix_override_li
      .iter_mut()
      .find(|(existing_prefix, _)| existing_prefix.as_slice() == prefix)
    {
      *existing = target;
    } else {
      self.prefix_override_li.push((prefix.to_vec(), target));
    }
    self.topo_ver = self.topo_ver.saturating_add(1);
    Ok(())
  }

  async fn set_shard_override(
    &mut self,
    shard: ShardId,
    leader: NodeId,
    epoch: Epoch,
  ) -> DriverResult<()> {
    self
      .shard_override_map
      .insert(shard, OverrideTarget { leader, epoch });
    self.topo_ver = self.topo_ver.saturating_add(1);
    Ok(())
  }

  async fn clear_override(
    &mut self,
    prefix: Option<&[u8]>,
    shard: Option<ShardId>,
  ) -> DriverResult<()> {
    let mut changed = false;
    if let Some(raw_prefix) = prefix {
      let before = self.prefix_override_li.len();
      self
        .prefix_override_li
        .retain(|(existing_prefix, _)| existing_prefix.as_slice() != raw_prefix);
      changed |= self.prefix_override_li.len() != before;
    }
    if let Some(target_shard) = shard {
      changed |= self.shard_override_map.remove(&target_shard).is_some();
    }
    if changed {
      self.topo_ver = self.topo_ver.saturating_add(1);
    }
    Ok(())
  }
}
