//! Local routing lookup, override precedence and `StaleEpoch` retry helpers.

use core::future::Future;

use anydb_cluster_hash::{NodeId, NodeRing, ShardId, bucket_in};
use anydb_cluster_topo::{MemberState, OverrideReason, OwnerOverride, TopoDelta, TopoOp, TopoView};
use anydb_obj_api::Epoch;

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

/// Any-node local router combining MementoHash defaults with topology overrides.
#[derive(Debug, Clone)]
pub struct ClusterRouter {
  self_node: NodeId,
  shard_count: u32,
  topo: TopoView,
  ring: Option<NodeRing>,
}

impl ClusterRouter {
  /// Constructs a router for `self_node` over `shard_count` virtual shards.
  pub fn new(self_node: NodeId, shard_count: u32, topo: TopoView) -> RouteResult<Self> {
    if shard_count == 0 {
      return Err(RouteErr::InvalidShardCount);
    }
    let active_li = topo.active_member_li();
    let ring = if active_li.is_empty() {
      None
    } else {
      Some(NodeRing::new(&active_li)?)
    };
    Ok(Self {
      self_node,
      shard_count,
      topo,
      ring,
    })
  }

  /// Borrows the underlying topology view.
  #[inline]
  pub const fn topo(&self) -> &TopoView {
    &self.topo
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
    let ring = self.ring.as_ref().ok_or(RouteErr::NoActiveNode)?;
    let owner = ring.route_shard(shard);
    Ok(RouteTarget {
      shard,
      owner,
      epoch: self.topo.epoch(),
      is_local: owner == self.self_node,
      source: RouteSource::DefaultHash,
    })
  }

  /// Applies a topology delta and incrementally reconciles the MementoHash ring.
  pub fn apply_delta(&mut self, delta: &TopoDelta, now_ms: u64) -> RouteResult<bool> {
    let changed = self.topo.merge_delta(delta, now_ms);
    if !changed {
      return Ok(false);
    }
    self.sync_ring()?;
    Ok(true)
  }

  fn sync_ring(&mut self) -> RouteResult<()> {
    let active_li = self.topo.active_member_li();
    if active_li.is_empty() {
      self.ring = None;
      return Ok(());
    }
    let Some(ring) = self.ring.as_mut() else {
      self.ring = Some(NodeRing::new(&active_li)?);
      return Ok(());
    };
    // Add newly active nodes before removing departed ones so ring never empties mid-sync.
    for &node in &active_li {
      if !ring.contains(node) {
        ring.add_node(node)?;
      }
    }
    let existing_li = ring.active_node_li();
    for node in existing_li {
      if active_li.binary_search(&node).is_err() {
        ring.remove_node(node)?;
      }
    }
    Ok(())
  }

  /// Installs a failover shard override received inside a `StaleEpoch` response hint.
  pub fn apply_stale_hint(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    expire_ms: Option<u64>,
    now_ms: u64,
  ) -> RouteResult<()> {
    let delta = TopoDelta {
      epoch: self.topo.epoch().max(epoch),
      op_li: vec![TopoOp::SetShardOverride {
        shard,
        entry: OwnerOverride {
          owner,
          epoch,
          expire_ms,
          reason: OverrideReason::Failover,
        },
      }],
    };
    self.apply_delta(&delta, now_ms)?;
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
          } else if let Some(delta) = refresh(err_shard) {
            self.apply_delta(&delta, now_ms)?;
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
          } else if let Some(delta) = refresh(err_shard).await {
            self.apply_delta(&delta, now_ms)?;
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
