//! Local routing lookup, override precedence and `StaleEpoch` retry helpers.

use core::{
  convert::Infallible,
  fmt::{self, Display, Formatter},
  future::{Future, ready},
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::error::Error as StdError;

use anydb_cluster_topo::{
  ApplyOutcome, CatchUpOutcome, OverrideReason, OwnerOverride, TopoDelta, TopoOp, TopoSnapshot,
  TopoView,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer, colocation_shard_slice};
use memento_hash::{NodeRing, bucket_in};

use crate::error::{RouteErr, RouteResult, TransportKind};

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
  fn is_routable(&self, node: NodeId) -> bool {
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
    let default_shard = self.shard_for_key(key)?;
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
    self.route_shard(default_shard, now_ms)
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
  fn is_valid_override_hint(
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

  fn apply_round_hint(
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
    let mut fut = pin!(self.route_with_retry_err_clock_async(
      key,
      || now_ms,
      max_retry,
      |target| ready(exec(target).map_err(RouteRetryErr::<Infallible>::Route)),
      |shard| ready(refresh(shard)),
    ));
    let mut cx = Context::from_waker(Waker::noop());
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(Ok(val)) => Ok(val),
      Poll::Ready(Err(RouteRetryErr::Route(err))) => Err(err),
      Poll::Ready(Err(RouteRetryErr::App(impossible))) => match impossible {},
      Poll::Pending => Err(RouteErr::Transport {
        kind: TransportKind::Other,
        detail: "sync route_with_retry future unexpectedly suspended".into(),
      }),
    }
  }

  /// Asynchronous `!Send` variant of [`Self::route_with_retry`] sampling `now_fn` across `.await` points.
  pub async fn route_with_retry_err_clock_async<T, E, F, Fut, R, RFut, N>(
    &mut self,
    key: &[u8],
    mut now_fn: N,
    max_retry: u32,
    mut exec: F,
    mut refresh: R,
  ) -> Result<T, RouteRetryErr<E>>
  where
    N: FnMut() -> DeadlineMs,
    F: FnMut(RouteTarget) -> Fut,
    Fut: Future<Output = Result<T, RouteRetryErr<E>>>,
    R: FnMut(ShardId) -> RFut,
    RFut: Future<Output = Option<TopoDelta>>,
  {
    let mut state = RetryState::new();
    let mut sel = RetrySelector::Key(key);
    loop {
      let now_ms = now_fn();
      let target = state
        .resolve(self, &mut sel, now_ms)
        .map_err(RouteRetryErr::Route)?;
      match exec(target).await {
        Ok(val) => return Ok(val),
        Err(RouteRetryErr::Route(RouteErr::StaleEpoch {
          shard,
          expected,
          hint_owner,
        })) => {
          let stale = StaleInfo {
            target,
            shard,
            expected,
            hint_owner,
          };
          let step = state
            .prepare_stale(self, &mut sel, stale, now_ms, max_retry)
            .map_err(RouteRetryErr::Route)?;
          if step == StaleStep::NeedRefresh {
            let delta = refresh(shard).await;
            let after_now = now_fn();
            state
              .finish_stale_refresh(self, &mut sel, stale, after_now, delta)
              .map_err(RouteRetryErr::Route)?;
          }
        }
        Err(err) => return Err(err),
      }
    }
  }

  /// Asynchronous `!Send` variant of [`Self::route_with_retry`] carrying typed caller errors `E`.
  pub async fn route_with_retry_err_async<T, E, F, Fut, R, RFut>(
    &mut self,
    key: &[u8],
    now_ms: DeadlineMs,
    max_retry: u32,
    exec: F,
    refresh: R,
  ) -> Result<T, RouteRetryErr<E>>
  where
    F: FnMut(RouteTarget) -> Fut,
    Fut: Future<Output = Result<T, RouteRetryErr<E>>>,
    R: FnMut(ShardId) -> RFut,
    RFut: Future<Output = Option<TopoDelta>>,
  {
    self
      .route_with_retry_err_clock_async(key, || now_ms, max_retry, exec, refresh)
      .await
  }

  /// Asynchronous `!Send` variant of [`Self::route_with_retry`] for `hio` reactors.
  pub async fn route_with_retry_async<T, F, Fut, R, RFut>(
    &mut self,
    key: &[u8],
    now_ms: DeadlineMs,
    max_retry: u32,
    mut exec: F,
    refresh: R,
  ) -> RouteResult<T>
  where
    F: FnMut(RouteTarget) -> Fut,
    Fut: Future<Output = RouteResult<T>>,
    R: FnMut(ShardId) -> RFut,
    RFut: Future<Output = Option<TopoDelta>>,
  {
    self
      .route_with_retry_err_async(
        key,
        now_ms,
        max_retry,
        |target| {
          let fut = exec(target);
          async move { fut.await.map_err(RouteRetryErr::<Infallible>::Route) }
        },
        refresh,
      )
      .await
      .map_err(|err| match err {
        RouteRetryErr::Route(r) => r,
        RouteRetryErr::App(impossible) => match impossible {},
      })
  }
}

/// Request selector for unified key-routed or explicit-shard retry loops.
#[derive(Debug, Clone, Copy)]
pub enum RetrySelector<'a> {
  /// Route dynamically by user key.
  Key(&'a [u8]),
  /// Route by explicit virtual shard id, using `initial` on attempt 0 if provided.
  Shard {
    /// Pre-resolved initial target used once on attempt 0.
    initial: Option<RouteTarget>,
    /// Target virtual shard identifier.
    shard: ShardId,
  },
}

/// Context of a `StaleEpoch` failure passed to [`RetryState::prepare_stale`] and [`RetryState::finish_stale`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StaleInfo {
  /// Target route that produced `StaleEpoch`.
  pub target: RouteTarget,
  /// Shard identifier reported in the error.
  pub shard: ShardId,
  /// Authoritative epoch expected by the server.
  pub expected: Epoch,
  /// Optional replacement owner hint from the server.
  pub hint_owner: Option<NodeId>,
}

/// Pre-refresh action emitted by [`RetryState::prepare_stale`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StaleStep {
  /// Route already progressed via a validated hint; retry immediately without refresh.
  RetryNow,
  /// Caller must invoke authoritative topology refresh, then call [`RetryState::finish_stale`].
  NeedRefresh,
}

/// Shared per-request retry state managing attempt limits, `round_hint`, and delta gaps.
#[derive(Debug, Default, Clone, Copy)]
pub struct RetryState {
  attempt: u32,
  round_hint: Option<(ShardId, NodeId, Epoch)>,
}

impl RetryState {
  /// Creates a fresh retry state.
  #[must_use]
  pub const fn new() -> Self {
    Self {
      attempt: 0,
      round_hint: None,
    }
  }

  /// Current retry attempt count (`0` before any retry).
  #[must_use]
  pub const fn attempt(&self) -> u32 {
    self.attempt
  }

  /// Returns `true` when routing changed between `prev` and `next`.
  #[must_use]
  pub fn progressed(prev: RouteTarget, next: RouteTarget) -> bool {
    next.shard != prev.shard || next.owner != prev.owner || next.shard_epoch != prev.shard_epoch
  }

  /// Clears any per-request ephemeral `round_hint` targeting `shard`.
  pub fn clear_round_hint(&mut self, shard: ShardId) {
    if self.round_hint.is_some_and(|(s, ..)| s == shard) {
      self.round_hint = None;
    }
  }

  /// Increments attempt counter for non-`StaleEpoch` retries (`NotHeld`, `Unavailable`, `Transport`).
  pub fn bump_attempt(&mut self, err_shard: ShardId, max_retry: u32) -> RouteResult<u32> {
    self.attempt = self.attempt.saturating_add(1);
    if self.attempt > max_retry {
      return Err(RouteErr::RetryExhausted {
        shard: err_shard,
        attempt: self.attempt,
      });
    }
    Ok(self.attempt)
  }

  /// Resolves the next attempt target, consuming `Shard::initial` on attempt 0 when present.
  pub fn resolve(
    &mut self,
    router: &ClusterRouter,
    selector: &mut RetrySelector<'_>,
    now_ms: DeadlineMs,
  ) -> RouteResult<RouteTarget> {
    if let RetrySelector::Shard { initial, .. } = selector
      && let Some(first) = initial.take()
    {
      return Ok(first);
    }
    let base = match selector {
      RetrySelector::Key(key) => router.route(key, now_ms)?,
      RetrySelector::Shard { shard, .. } => router.route_shard(*shard, now_ms)?,
    };
    Ok(router.apply_round_hint(base, self.round_hint))
  }

  /// Records a `StaleEpoch` failure and reports whether an authoritative topology refresh is needed.
  pub fn on_stale(
    &mut self,
    router: &ClusterRouter,
    target: RouteTarget,
    err_shard: ShardId,
    hint_owner: Option<NodeId>,
    max_retry: u32,
  ) -> RouteResult<bool> {
    let _ = self.bump_attempt(err_shard, max_retry)?;
    Ok(
      target.source == RouteSource::PrefixOverride
        || hint_owner.is_none_or(|owner| !router.is_routable(owner)),
    )
  }

  /// Evaluates a `StaleEpoch` failure before refresh, returning [`StaleStep::RetryNow`]
  /// when a validated hint already progressed routing or [`StaleStep::NeedRefresh`] otherwise.
  pub fn prepare_stale(
    &mut self,
    router: &ClusterRouter,
    selector: &mut RetrySelector<'_>,
    stale: StaleInfo,
    now_ms: DeadlineMs,
    max_retry: u32,
  ) -> RouteResult<StaleStep> {
    let need_refresh = self.on_stale(
      router,
      stale.target,
      stale.shard,
      stale.hint_owner,
      max_retry,
    )?;
    if !need_refresh {
      self.adopt_hint_if_needed(
        router,
        stale.target,
        stale.shard,
        stale.expected,
        stale.hint_owner,
      );
      let next = self.resolve(router, selector, now_ms)?;
      if Self::progressed(stale.target, next) {
        return Ok(StaleStep::RetryNow);
      }
    }
    Ok(StaleStep::NeedRefresh)
  }

  /// Finalizes a `StaleEpoch` step after authoritative refresh; clears `round_hint` if it still
  /// matches the rejected `ShardHint`, resolves against the latest view first, falls back once to
  /// adopting a now-routable `hint_owner` if routing has not yet progressed, and otherwise fails
  /// closed with [`RouteErr::StaleEpoch`].
  pub fn finish_stale(
    &mut self,
    router: &ClusterRouter,
    selector: &mut RetrySelector<'_>,
    stale: StaleInfo,
    now_ms: DeadlineMs,
    applied_refresh: bool,
  ) -> RouteResult<()> {
    if stale.target.source == RouteSource::ShardHint
      && let Some(epoch) = stale.target.shard_epoch
      && self.round_hint == Some((stale.target.shard, stale.target.owner, epoch))
    {
      self.round_hint = None;
    }
    if applied_refresh {
      let next = self.resolve(router, selector, now_ms)?;
      if Self::progressed(stale.target, next) {
        return Ok(());
      }
    }
    self.adopt_hint_if_needed(
      router,
      stale.target,
      stale.shard,
      stale.expected,
      stale.hint_owner,
    );
    let next_with_hint = self.resolve(router, selector, now_ms)?;
    if Self::progressed(stale.target, next_with_hint) {
      Ok(())
    } else {
      Err(RouteErr::StaleEpoch {
        shard: stale.shard,
        expected: stale.expected,
        hint_owner: stale.hint_owner,
      })
    }
  }

  fn finish_stale_refresh(
    &mut self,
    router: &mut ClusterRouter,
    selector: &mut RetrySelector<'_>,
    stale: StaleInfo,
    now_ms: DeadlineMs,
    delta: Option<TopoDelta>,
  ) -> RouteResult<()> {
    let applied = match delta {
      Some(d) => self.apply_delta(router, stale.shard, now_ms, d)?,
      None => false,
    };
    self.finish_stale(router, selector, stale, now_ms, applied)
  }

  fn set_round_hint(&mut self, err_shard: ShardId, owner: NodeId, epoch: Epoch) {
    let monotonic = self
      .round_hint
      .is_none_or(|(prev_shard, _, prev_ep)| prev_shard != err_shard || epoch > prev_ep);
    if monotonic {
      self.round_hint = Some((err_shard, owner, epoch));
    }
  }

  fn extract_gap_hint(
    router: &ClusterRouter,
    err_shard: ShardId,
    now_ms: DeadlineMs,
    op_li: &[TopoOp],
  ) -> Option<(ShardId, NodeId, Epoch)> {
    // Prefix overrides are key-scoped and cannot safely populate shard-wide `round_hint`.
    let mut best: Option<(ShardId, NodeId, Epoch)> = None;
    for op in op_li {
      if let TopoOp::SetShardOverride { shard, entry } = op
        && *shard == err_shard
        && !entry.is_expired(now_ms)
        && router.is_valid_override_hint(
          *shard,
          best.map(|(_, _, prev_ep)| prev_ep),
          entry.owner,
          entry.epoch,
        )
      {
        best = Some((*shard, entry.owner, entry.epoch));
      }
    }
    best
  }

  /// Applies an ordered delta update or captures buffered override hints for `err_shard`.
  pub fn apply_delta(
    &mut self,
    router: &mut ClusterRouter,
    err_shard: ShardId,
    now_ms: DeadlineMs,
    delta: TopoDelta,
  ) -> RouteResult<bool> {
    let is_gap = delta.ver.0 > router.topo.ver().0.saturating_add(1);
    let candidate = if is_gap {
      Self::extract_gap_hint(router, err_shard, now_ms, &delta.op_li)
    } else {
      None
    };
    match router.apply_ordered(delta)? {
      ApplyOutcome::Applied(li) if !li.is_empty() => Ok(true),
      ApplyOutcome::BufferedGap { .. } => {
        if let Some((shard, owner, epoch)) = candidate {
          self.set_round_hint(shard, owner, epoch);
        }
        Ok(false)
      }
      _ => Ok(false),
    }
  }

  /// Captures an ephemeral `round_hint` from a valid `StaleEpoch` owner hint when refresh skipped.
  pub fn adopt_hint_if_needed(
    &mut self,
    router: &ClusterRouter,
    target: RouteTarget,
    err_shard: ShardId,
    expected: Epoch,
    hint_owner: Option<NodeId>,
  ) {
    if target.source != RouteSource::PrefixOverride
      && let Some(new_owner) = hint_owner
      && router.is_valid_override_hint(err_shard, target.shard_epoch, new_owner, expected)
    {
      self.set_round_hint(err_shard, new_owner, expected);
    }
  }
}
