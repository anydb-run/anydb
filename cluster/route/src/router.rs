//! Local routing lookup and override precedence.

use core::{
  cell::OnceCell,
  fmt::{self, Display, Formatter},
};
use std::error::Error as StdError;

use anydb_cluster_topo::{
  ApplyOutcome, OverrideReason, OwnerOverride, TopoDelta, TopoSnapshot, TopoView, VirtualBucketMap,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer, colocation_shard_slice};
use memento_hash::{NodeRing, ShardId as RingShardId, bucket_in};

use crate::{
  error::{RouteErr, RouteResult},
  placement::{
    BucketTable, FaultDomainPlacer, MAX_BUCKET_TABLE_LEN, PlacementPolicy, PlacementReport,
    WeightedPlacementCfg,
  },
};

/// Outcome error for typed retry loops separating routing [`RouteErr`] from caller errors `E`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteRetryErr<E> {
  /// Routing resolution, refresh, or retry budget error.
  Route(RouteErr),
  /// Caller operation error not originating from routing.
  App(E),
}

impl<E> From<RouteErr> for RouteRetryErr<E> {
  fn from(err: RouteErr) -> Self {
    Self::Route(err)
  }
}

impl<E: Display> Display for RouteRetryErr<E> {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    match self {
      Self::Route(err) => err.fmt(f),
      Self::App(err) => err.fmt(f),
    }
  }
}

impl<E: StdError + 'static> StdError for RouteRetryErr<E> {
  fn source(&self) -> Option<&(dyn StdError + 'static)> {
    match self {
      Self::Route(err) => Some(err),
      Self::App(err) => Some(err),
    }
  }
}

/// Resolution tier that produced a [`RouteTarget`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteSource {
  /// Matched a hot tenant/table prefix override.
  PrefixOverride,
  /// Matched an authoritative shard-level failover or drain override.
  ShardOverride,
  /// Matched an unverified ephemeral failover or retry hint.
  ShardHint,
  /// Fell back to MementoHash default ring ownership.
  DefaultHash,
}

/// Resolved destination owner and authorization metadata for a single request key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteTarget {
  /// Virtual shard bucket computed for the key (or isolated target shard for a prefix split).
  pub shard: ShardId,
  /// Authoritative owning node for this request.
  pub owner: NodeId,
  /// Topology commit version from which this route was resolved.
  pub route_ver: TopoVer,
  /// Shard lease fencing epoch when carried by an authoritative override; `None` on default hash.
  pub shard_epoch: Option<Epoch>,
  /// `true` when `owner` is the local node (zero network forwarding).
  pub is_local: bool,
  /// Resolution source tier.
  pub source: RouteSource,
}

impl RouteTarget {
  /// Returns the effective fencing epoch (`Epoch(0)` when routed via default table without override).
  #[inline]
  pub const fn effective_epoch(&self) -> Epoch {
    match self.shard_epoch {
      Some(epoch) => epoch,
      None => Epoch(0),
    }
  }
}

/// Unified non-optional route target for direct-lookup `bucket_table` hot paths (`FD2_33`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirectRouteTarget {
  /// Virtual shard bucket computed for the key (or isolated target shard for a prefix split).
  pub shard: ShardId,
  /// Authoritative owning node for this request.
  pub owner: NodeId,
  /// Topology commit version from which this route was resolved.
  pub route_ver: TopoVer,
  /// Shard fencing epoch (`Epoch(0)` when unpinned on default placement).
  pub shard_epoch: Epoch,
  /// `true` when `owner` is the local node (zero network forwarding).
  pub is_local: bool,
  /// Resolution source tier.
  pub source: RouteSource,
}

impl DirectRouteTarget {
  /// Converts into legacy [`RouteTarget`] for existing `Option<Epoch>` callers.
  #[inline]
  pub const fn into_route_target(self) -> RouteTarget {
    let shard_epoch = match self.source {
      RouteSource::DefaultHash => None,
      RouteSource::PrefixOverride | RouteSource::ShardOverride | RouteSource::ShardHint => {
        Some(self.shard_epoch)
      }
    };
    RouteTarget {
      shard: self.shard,
      owner: self.owner,
      route_ver: self.route_ver,
      shard_epoch,
      is_local: self.is_local,
      source: self.source,
    }
  }
}

impl From<DirectRouteTarget> for RouteTarget {
  #[inline]
  fn from(value: DirectRouteTarget) -> Self {
    value.into_route_target()
  }
}

/// Any-node local router combining [`TopoView`], O(1) precomputed [`BucketTable`], and overrides.
#[derive(Debug, Clone)]
pub struct ClusterRouter {
  self_node: NodeId,
  shard_count: u32,
  pub(crate) topo: TopoView,
  placement: PlacementPolicy,
  bucket_map: Option<VirtualBucketMap>,
  bucket_table: OnceCell<BucketTable>,
  prev_bucket_table: Option<BucketTable>,
}

impl ClusterRouter {
  /// Constructs a router for `self_node` over `shard_count` virtual shards.
  pub fn new(self_node: NodeId, shard_count: u32, topo: TopoView) -> RouteResult<Self> {
    Self::with_placement(
      self_node,
      shard_count,
      topo,
      PlacementPolicy::DefaultMemento,
    )
  }

  /// Constructs a router with an explicit [`PlacementPolicy`] (`DefaultMemento` or `FaultDomainWeighted`).
  pub fn with_placement(
    self_node: NodeId,
    shard_count: u32,
    topo: TopoView,
    placement: PlacementPolicy,
  ) -> RouteResult<Self> {
    if shard_count == 0 {
      return Err(RouteErr::InvalidShardCount);
    }
    Ok(Self {
      self_node,
      shard_count,
      topo,
      placement,
      bucket_map: None,
      bucket_table: OnceCell::new(),
      prev_bucket_table: None,
    })
  }

  /// Constructs a router driven by an ADSF v2 [`VirtualBucketMap`] and [`PlacementPolicy`].
  pub fn with_adsf_v2(
    self_node: NodeId,
    bucket_map: VirtualBucketMap,
    topo: TopoView,
    placement: PlacementPolicy,
  ) -> RouteResult<Self> {
    let shard_count = bucket_map.shard_count();
    if shard_count == 0 {
      return Err(RouteErr::InvalidShardCount);
    }
    Ok(Self {
      self_node,
      shard_count,
      topo,
      placement,
      bucket_map: Some(bucket_map),
      bucket_table: OnceCell::new(),
      prev_bucket_table: None,
    })
  }

  /// Constructs a pure ADSF v2 + [`FaultDomainPlacer`] router without `memento_hash` on the hot path.
  pub fn with_adsf_v2_weighted(
    self_node: NodeId,
    bucket_map: VirtualBucketMap,
    topo: TopoView,
    cfg: WeightedPlacementCfg,
  ) -> RouteResult<Self> {
    Self::with_adsf_v2(
      self_node,
      bucket_map,
      topo,
      PlacementPolicy::FaultDomainWeighted(cfg),
    )
  }

  #[inline]
  pub(crate) fn invalidate_bucket_table(&mut self) {
    if let Some(prev) = self.bucket_table.take()
      && !prev.is_empty()
    {
      self.prev_bucket_table = Some(prev);
    }
  }

  fn build_bucket_table(&self) -> BucketTable {
    let table_len = if let Ok(n) = usize::try_from(self.shard_count) {
      n.min(MAX_BUCKET_TABLE_LEN)
    } else {
      MAX_BUCKET_TABLE_LEN
    };
    match &self.placement {
      PlacementPolicy::DefaultMemento => match self.topo.ring() {
        Some(ring) => BucketTable::from_ring(ring, table_len),
        None => BucketTable::empty(),
      },
      PlacementPolicy::FaultDomainWeighted(cfg) => {
        FaultDomainPlacer::build(&self.topo, table_len, cfg, self.prev_bucket_table.as_ref())
      }
    }
  }

  /// Borrows the O(1) precomputed [`BucketTable`] for default shard ownership lookups.
  #[inline]
  pub fn bucket_table(&self) -> &BucketTable {
    self.bucket_table.get_or_init(|| self.build_bucket_table())
  }

  /// Borrows the optional ADSF v2 two-level [`VirtualBucketMap`], if configured.
  #[inline]
  pub const fn bucket_map(&self) -> Option<&VirtualBucketMap> {
    self.bucket_map.as_ref()
  }

  /// Splits `from_shard` 1-to-2 onto `new_shard` in the ADSF v2 [`VirtualBucketMap`] and
  /// invalidates the cached [`BucketTable`], returning the number of migrated virtual buckets.
  pub fn split_shard(&mut self, from_shard: ShardId, new_shard: ShardId) -> RouteResult<usize> {
    let Some(map) = self.bucket_map.as_mut() else {
      return Err(RouteErr::InvalidShardCount);
    };
    let moved = map.split_shard(from_shard, new_shard)?;
    self.shard_count = map.shard_count();
    self.invalidate_bucket_table();
    Ok(moved)
  }

  /// Computes a [`PlacementReport`] summarizing bucket distribution and churn vs prior table.
  pub fn placement_report(&self) -> PlacementReport {
    let table = self.bucket_table();
    FaultDomainPlacer::report(&self.topo, table, self.prev_bucket_table.as_ref())
  }

  /// Returns the local node identifier.
  #[inline]
  pub const fn self_node(&self) -> NodeId {
    self.self_node
  }

  /// Returns the configured virtual shard count.
  #[inline]
  pub const fn shard_count(&self) -> u32 {
    self.shard_count
  }

  /// Borrows the underlying topology view.
  #[inline]
  pub const fn topo(&self) -> &TopoView {
    &self.topo
  }

  /// Mutably borrows the underlying topology view and invalidates the cached `bucket_table`.
  #[inline]
  pub fn topo_mut(&mut self) -> &mut TopoView {
    self.invalidate_bucket_table();
    &mut self.topo
  }

  /// Borrows the incrementally maintained [`NodeRing`], if any `DATA`-ready member is active.
  #[inline]
  pub const fn ring(&self) -> Option<&NodeRing> {
    self.topo.ring()
  }

  /// Exports a full topology snapshot including explicit slot table and replacement chain.
  pub fn snapshot(&self) -> TopoSnapshot {
    self.topo.snapshot()
  }

  /// Computes the virtual shard id for `key`.
  #[inline]
  pub fn shard_for_key(&self, key: &[u8]) -> RouteResult<ShardId> {
    if let Some(map) = self.bucket_map.as_ref() {
      return map
        .shard_for_key(key)
        .map_err(|_| RouteErr::InvalidColocationKey);
    }
    let route_key = colocation_shard_slice(key).map_err(|_| RouteErr::InvalidColocationKey)?;
    let bucket = bucket_in(route_key, self.shard_count)?;
    Ok(ShardId(u64::from(bucket)))
  }

  #[inline]
  pub(crate) fn is_routable(&self, node: NodeId) -> bool {
    self
      .topo
      .member(node)
      .is_some_and(|m| m.is_role_routable(NodeRoleMask::DATA))
  }

  #[inline]
  fn default_owner_for_shard(&self, shard: ShardId) -> RouteResult<NodeId> {
    let table = self.bucket_table();
    if let Some(owner) = table.owner_of(shard) {
      return Ok(owner);
    }
    if table.is_empty() {
      return Err(RouteErr::NoActiveNode);
    }
    match &self.placement {
      PlacementPolicy::DefaultMemento => {
        let ring = self.topo.ring().ok_or(RouteErr::NoActiveNode)?;
        Ok(NodeId(ring.route_shard(RingShardId(shard.0)).0))
      }
      PlacementPolicy::FaultDomainWeighted(cfg) => {
        FaultDomainPlacer::route_overflow(&self.topo, shard, cfg).ok_or(RouteErr::NoActiveNode)
      }
    }
  }

  #[inline]
  fn route_shard_inner(
    &self,
    shard: ShardId,
    now_ms: DeadlineMs,
  ) -> RouteResult<DirectRouteTarget> {
    let route_ver = self.topo.ver();
    if let Some((hint_owner, hint_epoch)) = self.topo.match_shard_hint(shard, now_ms)
      && self.is_valid_override_hint(shard, None, hint_owner, hint_epoch)
    {
      return Ok(DirectRouteTarget {
        shard,
        owner: hint_owner,
        route_ver,
        shard_epoch: hint_epoch,
        is_local: hint_owner == self.self_node,
        source: RouteSource::ShardHint,
      });
    }

    if let Some((owner, epoch)) = self.topo.match_shard_override(shard, now_ms) {
      if !self.is_routable(owner) {
        return Err(RouteErr::NotRoutable(owner));
      }
      return Ok(DirectRouteTarget {
        shard,
        owner,
        route_ver,
        shard_epoch: epoch,
        is_local: owner == self.self_node,
        source: RouteSource::ShardOverride,
      });
    }

    let owner = self.default_owner_for_shard(shard)?;
    Ok(DirectRouteTarget {
      shard,
      owner,
      route_ver,
      shard_epoch: Epoch(0),
      is_local: owner == self.self_node,
      source: RouteSource::DefaultHash,
    })
  }

  #[inline]
  fn route_inner(&self, key: &[u8], now_ms: DeadlineMs) -> RouteResult<DirectRouteTarget> {
    if let Some((target_shard, owner, epoch)) = self.topo.match_prefix_override(key, now_ms) {
      if !self.is_routable(owner) {
        return Err(RouteErr::NotRoutable(owner));
      }
      return Ok(DirectRouteTarget {
        shard: target_shard,
        owner,
        route_ver: self.topo.ver(),
        shard_epoch: epoch,
        is_local: owner == self.self_node,
        source: RouteSource::PrefixOverride,
      });
    }
    let default_shard = self.shard_for_key(key)?;
    self.route_shard_inner(default_shard, now_ms)
  }

  /// Resolves the owner for `shard` using precedence: hint -> shard override -> `bucket_table`,
  /// returning a unified non-optional [`DirectRouteTarget`] (`Epoch(0)` when unpinned).
  #[inline]
  pub fn route_shard_direct(
    &self,
    shard: ShardId,
    now_ms: DeadlineMs,
  ) -> RouteResult<DirectRouteTarget> {
    self.route_shard_inner(shard, now_ms)
  }

  /// Resolves the owner for `key` using precedence: prefix override -> shard override -> `bucket_table`,
  /// returning a unified non-optional [`DirectRouteTarget`] (`Epoch(0)` when unpinned).
  #[inline]
  pub fn route_direct(&self, key: &[u8], now_ms: DeadlineMs) -> RouteResult<DirectRouteTarget> {
    self.route_inner(key, now_ms)
  }

  /// Resolves the owner for `shard` using precedence: hint -> shard override -> `bucket_table`.
  ///
  /// Authoritative overrides pointing to non-active or unready nodes return [`RouteErr::NotRoutable`]
  /// without falling back to the default table.
  pub fn route_shard(&self, shard: ShardId, now_ms: DeadlineMs) -> RouteResult<RouteTarget> {
    self
      .route_shard_inner(shard, now_ms)
      .map(DirectRouteTarget::into_route_target)
  }

  /// Resolves the owner for `key` using precedence: prefix override -> shard override -> `bucket_table`.
  ///
  /// Authoritative overrides pointing to non-active or unready nodes return [`RouteErr::NotRoutable`]
  /// without falling back to the default table.
  pub fn route(&self, key: &[u8], now_ms: DeadlineMs) -> RouteResult<RouteTarget> {
    self
      .route_inner(key, now_ms)
      .map(DirectRouteTarget::into_route_target)
  }

  /// Applies a topology delta strictly in contiguous commit order, buffering gaps.
  pub fn apply_ordered(&mut self, delta: TopoDelta) -> RouteResult<ApplyOutcome> {
    let out = self.topo.apply_ordered(delta)?;
    if matches!(out, ApplyOutcome::Applied(ref li) if !li.is_empty()) {
      self.invalidate_bucket_table();
    }
    Ok(out)
  }

  /// Atomically validates and installs a full [`TopoSnapshot`].
  pub fn install_snapshot(&mut self, snap: &TopoSnapshot) -> RouteResult<bool> {
    let installed = self.topo.install_snapshot(snap)?;
    if installed {
      self.invalidate_bucket_table();
    }
    Ok(installed)
  }

  /// Advances `tombstone_gc_ver` up to `up_to.min(ver)` and prunes covered tombstones.
  pub fn compact_tombstones(&mut self, up_to: TopoVer) -> usize {
    self.topo.compact_tombstones(up_to)
  }

  /// Applies an owned topology delta only when contiguous; returns `true` when state advanced.
  pub fn apply_delta_owned(&mut self, delta: TopoDelta) -> RouteResult<bool> {
    let outcome = self.apply_ordered(delta)?;
    Ok(matches!(outcome, ApplyOutcome::Applied(li) if !li.is_empty()))
  }

  /// Applies a topology delta only when contiguous; returns `true` when state advanced.
  pub fn apply_delta(&mut self, delta: &TopoDelta) -> RouteResult<bool> {
    self.apply_delta_owned(delta.clone())
  }

  /// Clears any cached ephemeral failover hint for `shard`, returning `true` if present.
  pub fn clear_shard_hint(&mut self, shard: ShardId) -> bool {
    self.topo.clear_shard_hint(shard)
  }

  /// Clears a cached failover hint for `shard` only when it matches `(owner, epoch)`.
  pub fn clear_shard_hint_if_match(&self, shard: ShardId, owner: NodeId, epoch: Epoch) -> bool {
    self.topo.clear_shard_hint_if_match(shard, owner, epoch)
  }

  /// Stores an unverified failover shard override hint in ephemeral cache without advancing `ver`.
  pub fn apply_stale_hint(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    expire_ms: Option<DeadlineMs>,
  ) -> RouteResult<()> {
    let entry = OwnerOverride {
      owner,
      epoch,
      expire_ms,
      reason: OverrideReason::Failover,
    };
    self.topo.apply_override_hint(shard, entry);
    Ok(())
  }

  /// Validates whether `(hint_owner, hint_epoch)` monotonically advances past both
  /// `cur_epoch` and `topo.shard_max_epoch(shard)` and points to a routable node.
  #[inline]
  pub(crate) fn is_valid_override_hint(
    &self,
    shard: ShardId,
    cur_epoch: Option<Epoch>,
    hint_owner: NodeId,
    hint_epoch: Epoch,
  ) -> bool {
    cur_epoch.is_none_or(|cur| hint_epoch > cur)
      && self
        .topo
        .shard_max_epoch(shard)
        .is_none_or(|max_ep| hint_epoch > max_ep)
      && self.is_routable(hint_owner)
  }

  pub(crate) fn apply_round_hint(
    &self,
    base: RouteTarget,
    round_hint: Option<(ShardId, NodeId, Epoch)>,
  ) -> RouteTarget {
    if base.source == RouteSource::PrefixOverride {
      return base;
    }
    if let Some((hint_shard, hint_owner, hint_epoch)) = round_hint
      && hint_shard == base.shard
      && self.is_valid_override_hint(hint_shard, base.shard_epoch, hint_owner, hint_epoch)
    {
      return RouteTarget {
        shard: hint_shard,
        owner: hint_owner,
        route_ver: base.route_ver,
        shard_epoch: Some(hint_epoch),
        is_local: hint_owner == self.self_node,
        source: RouteSource::ShardHint,
      };
    }
    base
  }
}
