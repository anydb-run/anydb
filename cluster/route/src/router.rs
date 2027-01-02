//! Local routing lookup and override precedence.

use core::{
  fmt::{self, Display, Formatter},
  future::{Future, ready},
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::error::Error as StdError;

use anydb_cluster_topo::{
  ApplyOutcome, OverrideReason, OwnerOverride, TopoDelta, TopoSnapshot, TopoView,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer, colocation_shard_slice};
use memento_hash::{NodeRing, bucket_in};

use crate::{
  error::{RouteErr, RouteResult, TransportKind},
  retry::retry_loop,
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

/// Any-node local router combining [`TopoView`]'s incremental MementoHash ring with overrides.
#[derive(Debug, Clone)]
pub struct ClusterRouter {
  self_node: NodeId,
  shard_count: u32,
  pub(crate) topo: TopoView,
}

impl ClusterRouter {
  /// Constructs a router for `self_node` over `shard_count` virtual shards.
  pub fn new(self_node: NodeId, shard_count: u32, topo: TopoView) -> RouteResult<Self> {
    if shard_count == 0 {
      return Err(RouteErr::InvalidShardCount);
    }
    Ok(Self {
      self_node,
      shard_count,
      topo,
    })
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

  /// Mutably borrows the underlying topology view.
  #[inline]
  pub fn topo_mut(&mut self) -> &mut TopoView {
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

  /// Resolves the owner for `shard` using precedence: hint -> shard override -> MementoHash.
  ///
  /// Authoritative overrides pointing to non-active or unready nodes return [`RouteErr::NotRoutable`]
  /// without falling back to the default hash ring.
  pub fn route_shard(&self, shard: ShardId, now_ms: DeadlineMs) -> RouteResult<RouteTarget> {
    let route_ver = self.topo.ver();
    if let Some((hint_owner, hint_epoch)) = self.topo.match_shard_hint(shard, now_ms)
      && self.is_valid_override_hint(shard, None, hint_owner, hint_epoch)
    {
      return Ok(RouteTarget {
        shard,
        owner: hint_owner,
        route_ver,
        shard_epoch: Some(hint_epoch),
        is_local: hint_owner == self.self_node,
        source: RouteSource::ShardHint,
      });
    }

    if let Some((owner, epoch)) = self.topo.match_shard_override(shard, now_ms) {
      if !self.is_routable(owner) {
        return Err(RouteErr::NotRoutable(owner));
      }
      return Ok(RouteTarget {
        shard,
        owner,
        route_ver,
        shard_epoch: Some(epoch),
        is_local: owner == self.self_node,
        source: RouteSource::ShardOverride,
      });
    }

    let ring = self.topo.ring().ok_or(RouteErr::NoActiveNode)?;
    let owner = NodeId(ring.route_shard(memento_hash::ShardId(shard.0)).0);
    if !self.is_routable(owner) {
      return Err(RouteErr::NotRoutable(owner));
    }
    Ok(RouteTarget {
      shard,
      owner,
      route_ver,
      shard_epoch: None,
      is_local: owner == self.self_node,
      source: RouteSource::DefaultHash,
    })
  }

  /// Resolves the owner for `key` using precedence: prefix override -> shard override -> MementoHash.
  ///
  /// Authoritative overrides pointing to non-active or unready nodes return [`RouteErr::NotRoutable`]
  /// without falling back to the default hash ring.
  pub fn route(&self, key: &[u8], now_ms: DeadlineMs) -> RouteResult<RouteTarget> {
    if let Some((target_shard, owner, epoch)) = self.topo.match_prefix_override(key, now_ms) {
      if !self.is_routable(owner) {
        return Err(RouteErr::NotRoutable(owner));
      }
      return Ok(RouteTarget {
        shard: target_shard,
        owner,
        route_ver: self.topo.ver(),
        shard_epoch: Some(epoch),
        is_local: owner == self.self_node,
        source: RouteSource::PrefixOverride,
      });
    }
    let default_shard = self.shard_for_key(key)?;
    self.route_shard(default_shard, now_ms)
  }

  /// Applies a topology delta strictly in contiguous commit order, buffering gaps.
  pub fn apply_ordered(&mut self, delta: TopoDelta) -> RouteResult<ApplyOutcome> {
    Ok(self.topo.apply_ordered(delta)?)
  }

  /// Atomically validates and installs a full [`TopoSnapshot`].
  pub fn install_snapshot(&mut self, snap: &TopoSnapshot) -> RouteResult<bool> {
    Ok(self.topo.install_snapshot(snap)?)
  }

  /// Advances `tombstone_gc_ver` up to `up_to.min(ver)` and prunes covered tombstones.
  pub fn compact_tombstones(&mut self, up_to: TopoVer) -> usize {
    self.topo.compact_tombstones(up_to)
  }

  /// Applies an owned topology delta only when contiguous; returns `true` when state advanced.
  pub fn apply_delta_owned(&mut self, delta: TopoDelta) -> RouteResult<bool> {
    let outcome = self.topo.apply_ordered(delta)?;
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

  /// Routes `key` and invokes `exec`; on [`RouteErr::StaleEpoch`], updates routing via round-local
  /// hints or authoritative topology refresh and stops if routing makes no progress.
  pub fn route_with_retry<T, F, R>(
    &mut self,
    key: &[u8],
    now_ms: DeadlineMs,
    max_retry: u32,
    mut exec: F,
    mut refresh: R,
  ) -> RouteResult<T>
  where
    F: FnMut(RouteTarget) -> RouteResult<T>,
    R: FnMut(ShardId) -> Option<TopoDelta>,
  {
    let mut fut = pin!(retry_loop(
      self,
      key,
      now_ms,
      max_retry,
      |target| ready(exec(target)),
      |shard| ready(refresh(shard)),
    ));
    let mut cx = Context::from_waker(Waker::noop());
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(res) => res,
      Poll::Pending => Err(RouteErr::Transport {
        kind: TransportKind::Other,
        detail: "sync route_with_retry future unexpectedly suspended".into(),
      }),
    }
  }

  /// Asynchronous `!Send` variant of [`Self::route_with_retry`] for `hio` reactors.
  pub async fn route_with_retry_async<T, F, Fut, R, RFut>(
    &mut self,
    key: &[u8],
    now_ms: DeadlineMs,
    max_retry: u32,
    exec: F,
    refresh: R,
  ) -> RouteResult<T>
  where
    F: FnMut(RouteTarget) -> Fut,
    Fut: Future<Output = RouteResult<T>>,
    R: FnMut(ShardId) -> RFut,
    RFut: Future<Output = Option<TopoDelta>>,
  {
    retry_loop(self, key, now_ms, max_retry, exec, refresh).await
  }
}
