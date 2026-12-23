//! Local routing lookup, override precedence and `StaleEpoch` retry helpers.

use core::future::Future;

use anydb_cluster_topo::{
  ApplyOutcome, CatchUpOutcome, NodeRoleMask, OverrideReason, OwnerOverride, TopoDelta,
  TopoSnapshot, TopoView,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer, colocation_shard_slice};
use memento_hash::{NodeRing, bucket_in};

use crate::error::{RouteErr, RouteResult};

/// Resolution tier that produced a [`RouteTarget`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteSource {
  /// Matched a hot tenant/table prefix override.
  PrefixOverride,
  /// Matched a shard-level failover or drain override.
  ShardOverride,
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
  fn is_routable(&self, node: NodeId) -> bool {
    self
      .topo
      .member(node)
      .is_some_and(|m| m.is_role_routable(NodeRoleMask::DATA))
  }

  /// Resolves the owner for `key` using precedence: prefix override -> shard override -> MementoHash.
  ///
  /// Authoritative overrides pointing to non-active or unready nodes return [`RouteErr::NotRoutable`]
  /// without falling back to the default hash ring.
  pub fn route(&self, key: &[u8], now_ms: DeadlineMs) -> RouteResult<RouteTarget> {
    let default_shard = self.shard_for_key(key)?;
    let route_ver = self.topo.ver();

    if let Some((target_shard, owner, epoch)) = self.topo.match_prefix_override(key, now_ms) {
      if !self.is_routable(owner) {
        return Err(RouteErr::NotRoutable(owner));
      }
      return Ok(RouteTarget {
        shard: target_shard,
        owner,
        route_ver,
        shard_epoch: Some(epoch),
        is_local: owner == self.self_node,
        source: RouteSource::PrefixOverride,
      });
    }

    if let Some((hint_owner, hint_epoch)) = self.topo.match_shard_hint(default_shard, now_ms)
      && self.is_routable(hint_owner)
    {
      return Ok(RouteTarget {
        shard: default_shard,
        owner: hint_owner,
        route_ver,
        shard_epoch: Some(hint_epoch),
        is_local: hint_owner == self.self_node,
        source: RouteSource::ShardOverride,
      });
    }

    if let Some((owner, epoch)) = self.topo.match_shard_override(default_shard, now_ms) {
      if !self.is_routable(owner) {
        return Err(RouteErr::NotRoutable(owner));
      }
      return Ok(RouteTarget {
        shard: default_shard,
        owner,
        route_ver,
        shard_epoch: Some(epoch),
        is_local: owner == self.self_node,
        source: RouteSource::ShardOverride,
      });
    }

    let ring = self.topo.ring().ok_or(RouteErr::NoActiveNode)?;
    let owner = NodeId(ring.route_shard(memento_hash::ShardId(default_shard.0)).0);
    if !self.is_routable(owner) {
      return Err(RouteErr::NotRoutable(owner));
    }
    Ok(RouteTarget {
      shard: default_shard,
      owner,
      route_ver,
      shard_epoch: None,
      is_local: owner == self.self_node,
      source: RouteSource::DefaultHash,
    })
  }

  /// Applies a topology delta strictly in contiguous commit order, buffering gaps.
  pub fn apply_ordered(&mut self, delta: TopoDelta) -> RouteResult<ApplyOutcome> {
    Ok(self.topo.apply_ordered(delta)?)
  }

  /// Feeds a sequence of deltas through [`Self::apply_ordered`].
  pub fn apply_ordered_batch(
    &mut self,
    deltas: impl IntoIterator<Item = TopoDelta>,
  ) -> RouteResult<Vec<TopoDelta>> {
    Ok(self.topo.apply_ordered_batch(deltas)?)
  }

  /// Atomically validates and installs a full [`TopoSnapshot`].
  pub fn install_snapshot(&mut self, snap: &TopoSnapshot) -> RouteResult<bool> {
    Ok(self.topo.install_snapshot(snap)?)
  }

  /// Synchronizes routing state from `peer` via contiguous deltas or snapshot fallback.
  pub fn catch_up_from(&mut self, peer: &TopoView) -> RouteResult<CatchUpOutcome> {
    Ok(self.topo.catch_up_from(peer)?)
  }

  /// Applies a topology delta only when contiguous; returns `true` when state advanced.
  pub fn apply_delta(&mut self, delta: &TopoDelta) -> RouteResult<bool> {
    let outcome = self.topo.apply_ordered(delta.clone())?;
    Ok(matches!(outcome, ApplyOutcome::Applied(li) if !li.is_empty()))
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

  /// Routes `key` and invokes `exec`; on [`RouteErr::StaleEpoch`], updates routing via hint/refresh and retries.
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
    let mut attempt = 0u32;
    loop {
      let target = self.route(key, now_ms)?;
      match exec(target) {
        Ok(val) => return Ok(val),
        Err(RouteErr::StaleEpoch {
          shard: err_shard,
          expected,
          hint_owner,
        }) => {
          attempt = attempt.saturating_add(1);
          if attempt > max_retry {
            return Err(RouteErr::RetryExhausted {
              shard: err_shard,
              attempt,
            });
          }
          if let Some(new_owner) = hint_owner {
            self.apply_stale_hint(err_shard, new_owner, expected, None)?;
          } else if let Some(delta) = refresh(err_shard)
            && matches!(
              self.apply_ordered(delta.clone())?,
              ApplyOutcome::BufferedGap { .. }
            )
          {
            self.topo.apply_delta_override_hints(&delta);
          }
        }
        Err(err) => return Err(err),
      }
    }
  }

  /// Asynchronous `!Send` variant of [`Self::route_with_retry`] for `hio` reactors.
  pub async fn route_with_retry_async<T, F, Fut, R, RFut>(
    &mut self,
    key: &[u8],
    now_ms: DeadlineMs,
    max_retry: u32,
    mut exec: F,
    mut refresh: R,
  ) -> RouteResult<T>
  where
    F: FnMut(RouteTarget) -> Fut,
    Fut: Future<Output = RouteResult<T>>,
    R: FnMut(ShardId) -> RFut,
    RFut: Future<Output = Option<TopoDelta>>,
  {
    let mut attempt = 0u32;
    loop {
      let target = self.route(key, now_ms)?;
      match exec(target).await {
        Ok(val) => return Ok(val),
        Err(RouteErr::StaleEpoch {
          shard: err_shard,
          expected,
          hint_owner,
        }) => {
          attempt = attempt.saturating_add(1);
          if attempt > max_retry {
            return Err(RouteErr::RetryExhausted {
              shard: err_shard,
              attempt,
            });
          }
          if let Some(new_owner) = hint_owner {
            self.apply_stale_hint(err_shard, new_owner, expected, None)?;
          } else if let Some(delta) = refresh(err_shard).await
            && matches!(
              self.apply_ordered(delta.clone())?,
              ApplyOutcome::BufferedGap { .. }
            )
          {
            self.topo.apply_delta_override_hints(&delta);
          }
        }
        Err(err) => return Err(err),
      }
    }
  }
}
