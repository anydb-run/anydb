//! Local routing lookup, override precedence and `StaleEpoch` retry helpers.

use core::future::Future;

use anydb_cluster_topo::{
  ApplyOutcome, CatchUpOutcome, MemberState, OverrideReason, OwnerOverride, TopoDelta,
  TopoSnapshot, TopoView,
};
use anydb_spi_obj::Epoch;
use memento_hash::{NodeId, NodeRing, ShardId, bucket_in};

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

/// Resolved destination owner for a single request key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteTarget {
  /// Virtual shard bucket computed for the key.
  pub shard: ShardId,
  /// Authoritative owning node for this request.
  pub owner: NodeId,
  /// Effective epoch associated with the route.
  pub epoch: Epoch,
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

  /// Borrows the incrementally maintained [`NodeRing`], if any member is active.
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
    let bucket = bucket_in(key, self.shard_count)?;
    Ok(ShardId(u64::from(bucket)))
  }

  #[inline]
  fn is_routable(&self, node: NodeId) -> bool {
    self
      .topo
      .member(node)
      .is_none_or(|m| m.state != MemberState::Down)
  }

  /// Resolves the owner for `key` using precedence: prefix override -> shard override -> MementoHash.
  pub fn route(&self, key: &[u8], now_ms: u64) -> RouteResult<RouteTarget> {
    let shard = self.shard_for_key(key)?;
    if let Some((owner, epoch)) = self.topo.match_prefix_override(key, now_ms)
      && self.is_routable(owner)
    {
      return Ok(RouteTarget {
        shard,
        owner,
        epoch,
        is_local: owner == self.self_node,
        source: RouteSource::PrefixOverride,
      });
    }
    if let Some((owner, epoch)) = self.topo.match_shard_override(shard, now_ms)
      && self.is_routable(owner)
    {
      return Ok(RouteTarget {
        shard,
        owner,
        epoch,
        is_local: owner == self.self_node,
        source: RouteSource::ShardOverride,
      });
    }
    let ring = self.topo.ring().ok_or(RouteErr::NoActiveNode)?;
    let owner = ring.route_shard(shard);
    Ok(RouteTarget {
      shard,
      owner,
      epoch: self.topo.epoch(),
      is_local: owner == self.self_node,
      source: RouteSource::DefaultHash,
    })
  }

  /// Applies a topology delta strictly in contiguous commit order, buffering gaps.
  pub fn apply_ordered(&mut self, delta: TopoDelta, now_ms: u64) -> RouteResult<ApplyOutcome> {
    Ok(self.topo.apply_ordered(delta, now_ms)?)
  }

  /// Feeds a sequence of deltas through [`Self::apply_ordered`].
  pub fn apply_ordered_batch(
    &mut self,
    deltas: impl IntoIterator<Item = TopoDelta>,
    now_ms: u64,
  ) -> RouteResult<Vec<TopoDelta>> {
    Ok(self.topo.apply_ordered_batch(deltas, now_ms)?)
  }

  /// Atomically validates and installs a full [`TopoSnapshot`].
  pub fn install_snapshot(&mut self, snap: &TopoSnapshot, now_ms: u64) -> RouteResult<bool> {
    Ok(self.topo.install_snapshot(snap, now_ms)?)
  }

  /// Synchronizes routing state from `peer` via contiguous deltas or snapshot fallback.
  pub fn catch_up_from(&mut self, peer: &TopoView, now_ms: u64) -> RouteResult<CatchUpOutcome> {
    Ok(self.topo.catch_up_from(peer, now_ms)?)
  }

  /// Applies a topology delta only when contiguous; returns `true` when state advanced.
  pub fn apply_delta(&mut self, delta: &TopoDelta, now_ms: u64) -> RouteResult<bool> {
    let outcome = self.topo.apply_ordered(delta.clone(), now_ms)?;
    Ok(matches!(outcome, ApplyOutcome::Applied(li) if !li.is_empty()))
  }

  /// Installs a failover shard override hint without advancing the contiguous topology epoch.
  pub fn apply_stale_hint(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    expire_ms: Option<u64>,
    _now_ms: u64,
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
    now_ms: u64,
    max_retry: u32,
    mut exec: F,
    mut refresh: R,
  ) -> RouteResult<T>
  where
    F: FnMut(RouteTarget) -> RouteResult<T>,
    R: FnMut(ShardId) -> Option<TopoDelta>,
  {
    let shard = self.shard_for_key(key)?;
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
            self.apply_stale_hint(err_shard, new_owner, expected, None, now_ms)?;
          } else if let Some(delta) = refresh(err_shard)
            && matches!(
              self.apply_ordered(delta.clone(), now_ms)?,
              ApplyOutcome::BufferedGap { .. }
            )
          {
            self.topo.apply_delta_override_hints(&delta);
          }
        }
        Err(err) => return Err(err),
      }
      if attempt > max_retry {
        return Err(RouteErr::RetryExhausted { shard, attempt });
      }
    }
  }

  /// Asynchronous `!Send` variant of [`Self::route_with_retry`] for `hio` reactors.
  pub async fn route_with_retry_async<T, F, Fut, R, RFut>(
    &mut self,
    key: &[u8],
    now_ms: u64,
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
    let shard = self.shard_for_key(key)?;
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
            self.apply_stale_hint(err_shard, new_owner, expected, None, now_ms)?;
          } else if let Some(delta) = refresh(err_shard).await
            && matches!(
              self.apply_ordered(delta.clone(), now_ms)?,
              ApplyOutcome::BufferedGap { .. }
            )
          {
            self.topo.apply_delta_override_hints(&delta);
          }
        }
        Err(err) => return Err(err),
      }
      if attempt > max_retry {
        return Err(RouteErr::RetryExhausted { shard, attempt });
      }
    }
  }
}
