//! Shared per-request retry state managing attempt limits, `round_hint`, and delta gaps.

use core::future::Future;

use anydb_cluster_topo::{ApplyOutcome, TopoDelta, TopoOp};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};

use crate::{
  error::{RouteErr, RouteResult},
  router::{ClusterRouter, RouteSource, RouteTarget},
};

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

  /// Finalizes a `StaleEpoch` step after authoritative refresh; clears both `round_hint` and any
  /// matching persistent `ShardHint` if rejected, resolves against the latest view first, falls
  /// back once to adopting a now-routable `hint_owner` if routing has not yet progressed, and
  /// otherwise fails closed with [`RouteErr::StaleEpoch`].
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
    {
      if self.round_hint == Some((stale.target.shard, stale.target.owner, epoch)) {
        self.round_hint = None;
      }
      let _ = router.clear_shard_hint_if_match(stale.target.shard, stale.target.owner, epoch);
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

pub(crate) async fn retry_loop<T, F, Fut, R, RFut>(
  router: &mut ClusterRouter,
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
  let mut state = RetryState::new();
  let mut sel = RetrySelector::Key(key);
  loop {
    let target = state.resolve(router, &mut sel, now_ms)?;
    match exec(target).await {
      Ok(val) => return Ok(val),
      Err(RouteErr::StaleEpoch {
        shard,
        expected,
        hint_owner,
      }) => {
        let stale = StaleInfo {
          target,
          shard,
          expected,
          hint_owner,
        };
        let step = state.prepare_stale(router, &mut sel, stale, now_ms, max_retry)?;
        if step == StaleStep::NeedRefresh {
          let applied = match refresh(shard).await {
            Some(d) => state.apply_delta(router, stale.shard, now_ms, d)?,
            None => false,
          };
          state.finish_stale(router, &mut sel, stale, now_ms, applied)?;
        }
      }
      Err(err) => return Err(err),
    }
  }
}
