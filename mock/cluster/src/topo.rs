//! Deterministic topology view and three-tier key router double.

use core::num::NonZeroU32;
use std::{collections::VecDeque, rc::Rc};

use anydb_spi_cluster::{
  ClusterTopo, DriverErr, DriverResult, MemberCmd, MemberInfo, MemberState, NodeRoleMask,
  OverrideTarget, RouteDecision, RouteOverrideSpi, RoutePriority, RouteSpi, TopoMutationSpi,
  TopoSpi, TopoWatch,
};
use anydb_spi_type::{
  DeadlineMs, Epoch, NodeId, ShardId, TopoVer, colocation_shard_slice,
};
use ihash::{HashMap, HashMapExt, hash64};

const DEFAULT_MAX_DELTA_LOG: usize = 1024;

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
  prefix_override_li: Vec<(Vec<u8>, PrefixOverrideEntry)>,
  prefix_tombstone_li: Vec<(Vec<u8>, Epoch)>,
  shard_override_map: HashMap<ShardId, ShardOverrideEntry>,
  shard_tombstone_map: HashMap<ShardId, Epoch>,
  delta_log: VecDeque<TopoVer>,
  max_delta_log: usize,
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
      prefix_override_li: Vec::new(),
      prefix_tombstone_li: Vec::new(),
      shard_override_map: HashMap::new(),
      shard_tombstone_map: HashMap::new(),
      delta_log: VecDeque::new(),
      max_delta_log: DEFAULT_MAX_DELTA_LOG,
      cached_topo: Rc::new(ClusterTopo {
        ver: TopoVer(0),
        member_li: Vec::new(),
      }),
    })
  }

  /// Overrides the retained delta window size for `watch` fallback testing.
  pub fn with_max_delta_log(mut self, max_delta_log: usize) -> Self {
    self.max_delta_log = max_delta_log.max(1);
    while self.delta_log.len() > self.max_delta_log {
      self.delta_log.pop_front();
    }
    self
  }

  /// Computes the deterministic virtual shard identifier for `key`, respecting colocation headers.
  pub fn shard_for_key(&self, key: &[u8]) -> DriverResult<ShardId> {
    let route_slice = colocation_shard_slice(key)
      .map_err(|_| DriverErr::InvalidInput("invalid colocation key".into()))?;
    let bucket = hash64(route_slice) % u64::from(self.shard_count.get());
    Ok(ShardId(bucket))
  }

  fn rebuild_cached_topo(&mut self) {
    let mut member_li: Vec<MemberInfo> = self.member_map.values().cloned().collect();
    member_li.sort_unstable_by_key(|member| member.id);
    self.cached_topo = Rc::new(ClusterTopo {
      ver: self.topo_ver,
      member_li,
    });
  }

  fn bump_ver(&mut self) -> TopoVer {
    self.topo_ver = TopoVer(self.topo_ver.0.saturating_add(1));
    if self.delta_log.len() == self.max_delta_log {
      self.delta_log.pop_front();
    }
    self.delta_log.push_back(self.topo_ver);
    self.rebuild_cached_topo();
    self.topo_ver
  }

  fn is_routable(&self, id: NodeId) -> bool {
    self
      .member_map
      .get(&id)
      .is_some_and(|member| member.is_role_routable(NodeRoleMask::DATA))
  }

  fn shard_current_epoch(&self, shard: ShardId) -> Option<Epoch> {
    let ov = self.shard_override_map.get(&shard).map(|e| e.epoch);
    let tb = self.shard_tombstone_map.get(&shard).copied();
    match (ov, tb) {
      (Some(a), Some(b)) => Some(a.max(b)),
      (Some(a), None) | (None, Some(a)) => Some(a),
      (None, None) => None,
    }
  }

  fn prefix_current_epoch(&self, prefix: &[u8]) -> Option<Epoch> {
    let ov = self
      .prefix_override_li
      .iter()
      .find(|(p, _)| p.as_slice() == prefix)
      .map(|(_, e)| e.epoch);
    let tb = self
      .prefix_tombstone_li
      .iter()
      .find(|(p, _)| p.as_slice() == prefix)
      .map(|(_, e)| *e);
    match (ov, tb) {
      (Some(a), Some(b)) => Some(a.max(b)),
      (Some(a), None) | (None, Some(a)) => Some(a),
      (None, None) => None,
    }
  }

  fn match_prefix_override(
    &self,
    key: &[u8],
    now_ms: DeadlineMs,
  ) -> Option<PrefixOverrideEntry> {
    let mut best: Option<(usize, PrefixOverrideEntry)> = None;
    for (prefix, entry) in &self.prefix_override_li {
      if entry.expire_ms.is_some_and(|exp| now_ms >= exp) {
        continue;
      }
      if key.starts_with(prefix) {
        let len = prefix.len();
        if best.is_none_or(|(best_len, _)| len > best_len) {
          best = Some((len, *entry));
        }
      }
    }
    best.map(|(_, entry)| entry)
  }

  fn default_owner(&self, shard: ShardId) -> DriverResult<NodeId> {
    let mut data_li: Vec<NodeId> = self
      .member_map
      .values()
      .filter(|member| member.is_role_routable(NodeRoleMask::DATA))
      .map(|member| member.id)
      .collect();
    data_li.sort_unstable();
    let len = data_li.len();
    if len == 0 {
      return Err(DriverErr::NotFound("no active data member".into()));
    }
    let idx = usize::try_from(shard.0 % (len as u64))
      .map_err(|_| DriverErr::Internal("shard index overflow".into()))?;
    data_li
      .get(idx)
      .copied()
      .ok_or_else(|| DriverErr::NotFound("no active data member".into()))
  }

  fn decision_for(&self, shard: ShardId, owner: NodeId, shard_epoch: Option<Epoch>) -> RouteDecision {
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
  fn member(&self, id: NodeId) -> Option<MemberInfo> {
    self.member_map.get(&id).cloned()
  }

  #[inline]
  fn topo_ver(&self) -> TopoVer {
    self.topo_ver
  }

  fn watch(&self, after: TopoVer) -> DriverResult<TopoWatch> {
    if after == self.topo_ver {
      return Ok(TopoWatch::UpToDate(self.topo_ver));
    }
    if after > self.topo_ver {
      return Ok(TopoWatch::SnapshotRequired {
        ver: self.topo_ver,
        snapshot: Vec::new(),
      });
    }
    let Some(&first) = self.delta_log.front() else {
      return Ok(TopoWatch::SnapshotRequired {
        ver: self.topo_ver,
        snapshot: Vec::new(),
      });
    };
    if first.0 > after.0.saturating_add(1) {
      return Ok(TopoWatch::SnapshotRequired {
        ver: self.topo_ver,
        snapshot: Vec::new(),
      });
    }
    let start = self.delta_log.partition_point(|ver| *ver <= after);
    let delta_li = self
      .delta_log
      .range(start..)
      .map(|ver| ver.0.to_le_bytes().to_vec())
      .collect();
    Ok(TopoWatch::Delta {
      latest: self.topo_ver,
      delta_li,
    })
  }
}

impl TopoMutationSpi for MemTopoRouter {
  async fn apply_member_cmd(&mut self, cmd: MemberCmd) -> DriverResult<TopoVer> {
    match cmd {
      MemberCmd::Join {
        node_id,
        incarnation,
        addr,
        roles,
        now_ms,
      } => {
        if addr.is_empty() {
          return Err(DriverErr::InvalidInput("member addr cannot be empty".into()));
        }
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
            addr,
            state: MemberState::Joining,
            roles,
            ready_roles: NodeRoleMask::EMPTY,
            ver: next_ver,
            last_seen_ms: now_ms,
          },
        );
        Ok(self.bump_ver())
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
        Ok(self.bump_ver())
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
        Ok(self.bump_ver())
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
        Ok(self.bump_ver())
      }
    }
  }

  async fn heartbeat(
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
      info.last_seen_ms = now_ms;
      self.rebuild_cached_topo();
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
  async fn set_prefix_override(
    &mut self,
    prefix: &[u8],
    target_shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    expire_ms: Option<DeadlineMs>,
  ) -> DriverResult<TopoVer> {
    if prefix.is_empty() {
      return Err(DriverErr::InvalidInput(
        "override prefix cannot be empty".into(),
      ));
    }
    if let Some(cur) = self.prefix_current_epoch(prefix)
      && epoch <= cur
    {
      return Err(DriverErr::StaleEpoch {
        expected: cur,
        actual: epoch,
      });
    }
    self
      .prefix_tombstone_li
      .retain(|(existing, _)| existing.as_slice() != prefix);
    let entry = PrefixOverrideEntry {
      target_shard,
      owner,
      epoch,
      expire_ms,
    };
    if let Some((_, existing)) = self
      .prefix_override_li
      .iter_mut()
      .find(|(existing_prefix, _)| existing_prefix.as_slice() == prefix)
    {
      *existing = entry;
    } else {
      self.prefix_override_li.push((prefix.to_vec(), entry));
    }
    Ok(self.bump_ver())
  }

  async fn set_shard_override(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    expire_ms: Option<DeadlineMs>,
  ) -> DriverResult<TopoVer> {
    if let Some(cur) = self.shard_current_epoch(shard)
      && epoch <= cur
    {
      return Err(DriverErr::StaleEpoch {
        expected: cur,
        actual: epoch,
      });
    }
    self.shard_tombstone_map.remove(&shard);
    self.shard_override_map.insert(
      shard,
      ShardOverrideEntry {
        owner,
        epoch,
        expire_ms,
      },
    );
    Ok(self.bump_ver())
  }

  async fn clear_override(
    &mut self,
    target: OverrideTarget<'_>,
    expected_epoch: Epoch,
  ) -> DriverResult<TopoVer> {
    match target {
      OverrideTarget::Prefix(prefix) => {
        if prefix.is_empty() {
          return Err(DriverErr::InvalidInput(
            "override prefix cannot be empty".into(),
          ));
        }
        let pos = self
          .prefix_override_li
          .iter()
          .position(|(p, _)| p.as_slice() == prefix);
        match pos {
          Some(idx) => {
            let cur = self.prefix_override_li[idx].1.epoch;
            if cur != expected_epoch {
              return Err(DriverErr::StaleEpoch {
                expected: cur,
                actual: expected_epoch,
              });
            }
            self.prefix_override_li.remove(idx);
            self
              .prefix_tombstone_li
              .retain(|(p, _)| p.as_slice() != prefix);
            self
              .prefix_tombstone_li
              .push((prefix.to_vec(), expected_epoch));
            Ok(self.bump_ver())
          }
          None => {
            if let Some((_, tb_epoch)) = self
              .prefix_tombstone_li
              .iter()
              .find(|(p, _)| p.as_slice() == prefix)
            {
              return Err(DriverErr::StaleEpoch {
                expected: *tb_epoch,
                actual: expected_epoch,
              });
            }
            Err(DriverErr::NotFound("prefix override not found".into()))
          }
        }
      }
      OverrideTarget::Shard(shard) => match self.shard_override_map.get(&shard).copied() {
        Some(entry) => {
          if entry.epoch != expected_epoch {
            return Err(DriverErr::StaleEpoch {
              expected: entry.epoch,
              actual: expected_epoch,
            });
          }
          self.shard_override_map.remove(&shard);
          self.shard_tombstone_map.insert(shard, expected_epoch);
          Ok(self.bump_ver())
        }
        None => {
          if let Some(&tb_epoch) = self.shard_tombstone_map.get(&shard) {
            return Err(DriverErr::StaleEpoch {
              expected: tb_epoch,
              actual: expected_epoch,
            });
          }
          Err(DriverErr::NotFound("shard override not found".into()))
        }
      },
    }
  }
}
