//! Region-error retry for one coprocessor call.

use std::{
  cell::{Cell, RefCell},
  time::Instant,
};

use anydb_base::TimeoutBudget;
use anydb_grpc::GrpcError;
use anydb_kv_proto::{coprocessor, kvrpcpb, path};

use super::{TiKvClient, copr_wire_range_li, retry_mode::map_retry_error, route::ReadRoute};
use crate::{
  error::{KvError, KvResult},
  lock::ResolvedLockCache,
  region::RegionMeta,
  retry::{RetryClass, RetryFailure, run_with_retry},
  transport::is_conn_gone,
};

/// Deadline and per-request lock hints of one coprocessor call.
pub(super) struct CoprCallCtx<'a> {
  pub(super) budget: TimeoutBudget,
  pub(super) lock_cache: &'a RefCell<ResolvedLockCache>,
}

/// One attempt failure together with the class the shared retry loop applies.
struct CoprFail {
  class: RetryClass,
  error: KvError,
}

impl From<KvError> for CoprFail {
  #[inline]
  fn from(error: KvError) -> Self {
    Self {
      class: RetryClass::Fatal,
      error,
    }
  }
}

/// Request shape and routing inputs of one coprocessor retry.
#[derive(Clone, Copy)]
struct CoprAttempt<'a> {
  call: &'a coprocessor::Request,
  route: ReadRoute,
  desc: bool,
}

/// Progress shared by the attempts of one coprocessor retry.
struct CoprRetryState {
  current: RefCell<RegionMeta>,
  attempt: Cell<u32>,
  skipped_bucket: Cell<bool>,
  request_start: Vec<u8>,
  request_end: Vec<u8>,
}

impl TiKvClient {
  /// Retries one coprocessor call across transient region errors.
  ///
  /// `NotLeader` and `EpochNotMatch` update the cache inline, and the retry is
  /// re-routed to the new store without a PD round trip. `desc` selects the
  /// boundary used to resolve a split: an ascending scan follows the requested
  /// lower bound, a descending index scan follows the requested upper bound.
  /// Every attempt and every backoff runs under the shared retry loop, so the
  /// deadline and the cooperative abort token cancel both the RPC and the sleep.
  pub(super) async fn retry_copr(
    &self,
    meta: &RegionMeta,
    call: &coprocessor::Request,
    route: ReadRoute,
    desc: bool,
    spec: CoprCallCtx<'_>,
  ) -> KvResult<(coprocessor::Response, RegionMeta)> {
    let (request_start, request_end) = match call.range_li.first() {
      Some(range) => (range.start.clone(), range.end.clone()),
      None => (Vec::new(), Vec::new()),
    };
    let state = CoprRetryState {
      current: RefCell::new(meta.clone()),
      attempt: Cell::new(0),
      skipped_bucket: Cell::new(false),
      request_start,
      request_end,
    };
    let attempt_cfg = CoprAttempt { call, route, desc };
    let state_ref = &state;
    let spec_ref = &spec;
    let outcome = run_with_retry(
      self.retry_cfg,
      spec.budget,
      Some(self.abort()),
      Instant::now,
      || {
        let this = self;
        let state = state_ref;
        let spec = spec_ref;
        async move {
          match this.copr_attempt(attempt_cfg, spec, state).await {
            Ok(outcome) => Ok(outcome),
            Err(fail) => Err(RetryFailure::new(fail.class, fail.error)),
          }
        }
      },
    )
    .await;
    outcome.map_err(map_retry_error)
  }

  /// Executes one coprocessor attempt against the current region metadata.
  async fn copr_attempt(
    &self,
    attempt_cfg: CoprAttempt<'_>,
    spec: &CoprCallCtx<'_>,
    state: &CoprRetryState,
  ) -> Result<(coprocessor::Response, RegionMeta), CoprFail> {
    let CoprAttempt { call, route, desc } = attempt_cfg;
    let current = state.current.borrow().clone();
    let request_start = state.request_start.as_slice();
    let request_end = state.request_end.as_slice();
    // A split may have moved the requested boundary out of the region we were
    // routed to. Report the updated metadata so the caller re-routes instead
    // of silently dropping part of the range.
    if desc {
      if !request_end.is_empty()
        && (current.start_key.as_slice() >= request_end
          || (!current.end_key.is_empty() && current.end_key.as_slice() < request_end))
      {
        // The region does not reach the requested upper bound; the caller
        // must route from the upper bound before descending into it.
        return Ok((coprocessor::Response::default(), current));
      }
    } else if !current.contains(request_start) {
      return Ok((coprocessor::Response::default(), current));
    }
    let at = Instant::now();
    let mode = route.mode;
    let attempt = state.attempt.get();
    // Rebuild the routing context from the current metadata so an inline
    // recovery (leader, epoch or bucket change) reaches the retried call.
    let mut request = call.clone();
    if let Some(range) = request.range_li.first_mut() {
      // A split between attempts can move the region start rightward; a
      // descending request still anchored on the old sibling would scan the
      // wrong interval.
      if desc && range.start.as_slice() < current.start_key.as_slice() {
        range.start = current.start_key.clone();
      }
      // Clamp the range to the current region: a split between attempts can
      // shrink it, and an over-wide range would be rejected by the sibling.
      if !current.end_key.is_empty()
        && (range.end.is_empty() || current.end_key.as_slice() < range.end.as_slice())
      {
        range.end = current.end_key.clone();
      }
    }
    let mut wire_range_li = Vec::with_capacity(request.range_li.len().saturating_add(1));
    for range in request.range_li {
      wire_range_li.extend(copr_wire_range_li(range.start, range.end));
    }
    request.range_li = wire_range_li;
    let mut route_cfg = ReadRoute::read(mode, route.read_ts);
    route_cfg.is_retry_request = attempt != 0 || state.skipped_bucket.get();
    let mut ctx = self.context(&current, spec.budget, at, route_cfg, spec.lock_cache)?;
    let target_store_id = ctx.peer.map_or(current.store_id, |peer| peer.store_id);
    let conn = self
      .transport
      .store_conn_within(target_store_id, spec.budget)
      .await?;
    // The rebuilt context must keep the caller's metrics label and routing
    // hints; otherwise every retry would fall back to "external" and lose
    // the follower-read / cache hints set by the coprocessor caller.
    carry_copr_route(&mut ctx, call.context.as_ref());
    request.context = Some(ctx);
    let resp: coprocessor::Response = match conn
      .channel
      .unary(path::tikv::COPROCESSOR, &request, spec.budget, at)
      .await
    {
      Ok(resp) => resp,
      Err(error) => {
        if is_conn_gone(&error) {
          self.transport.evict_store(target_store_id);
        }
        let retryable = matches!(
          error,
          GrpcError::Closed | GrpcError::Unavailable | GrpcError::Io(_)
        );
        let class = if retryable {
          RetryClass::TransientIo
        } else {
          RetryClass::Fatal
        };
        return Err(CoprFail {
          class,
          error: error.into(),
        });
      }
    };
    if let Some(error) = resp.region_error.as_ref() {
      let class = TiKvClient::classify_region_error(error);
      let mapped = self.region_error(&current, error.clone());
      state.attempt.set(attempt.saturating_add(1));
      // An unready replica keeps the caller's routing mode. Downgrading to a
      // leader read here would silently weaken the consistency level, so the
      // failure surfaces as-is instead of being retried on another peer.
      if !class.is_retryable() {
        return Err(CoprFail {
          class: RetryClass::Fatal,
          error: mapped,
        });
      }
      let next = if desc {
        self
          .region_before_retry(current.id, request_end, request_start, spec.budget)
          .await?
      } else {
        self
          .region_at_retry(current.id, request_start, spec.budget)
          .await?
      };
      *state.current.borrow_mut() = next;
      return Err(CoprFail {
        class,
        error: mapped,
      });
    }
    if resp.other_error.contains("Request range exceeds bound") {
      // The bucket boundaries are stale; drop them and retry bucket-less
      // exactly once so a persistent server error cannot spin forever.
      if !state.skipped_bucket.replace(true) {
        self.transport.cache().borrow_mut().clear_bucket(current.id);
        state.current.borrow_mut().bucket = None;
        state.attempt.set(attempt.saturating_add(1));
        return Err(CoprFail {
          class: RetryClass::RegionStale,
          error: KvError::Coprocessor("tikv bucket boundaries are stale"),
        });
      }
      return Err(CoprFail {
        class: RetryClass::Fatal,
        error: KvError::Coprocessor("tikv rejected the request range"),
      });
    }
    Ok((resp, current))
  }

  /// Resolves the retry region of an ascending request by its lower bound.
  async fn region_at_retry(
    &self,
    region_id: u64,
    key: &[u8],
    budget: TimeoutBudget,
  ) -> KvResult<RegionMeta> {
    let cached = {
      let cache = self.transport.cache().borrow();
      cache
        .by_id(region_id)
        .filter(|meta| meta.contains(key) && meta.has_leader())
        .or_else(|| {
          cache
            .find(key)
            .filter(|meta| meta.contains(key) && meta.has_leader())
        })
    };
    match cached {
      Some(next) => Ok((*next).clone()),
      None => Ok((*self.region_for_async_with(key, budget).await?).clone()),
    }
  }

  /// Resolves the retry region of a descending request by its upper bound.
  ///
  /// The resident copy is preferred only while it still covers `request_end`;
  /// otherwise the cache is probed downward and finally refreshed from PD.
  async fn region_before_retry(
    &self,
    region_id: u64,
    request_end: &[u8],
    request_start: &[u8],
    budget: TimeoutBudget,
  ) -> KvResult<RegionMeta> {
    let cached = {
      let cache = self.transport.cache().borrow();
      cache
        .by_id(region_id)
        .filter(|meta| covers_upper(meta, request_end) && meta.has_leader())
        .or_else(|| {
          cache
            .find_before(request_end)
            .filter(|meta| meta.has_leader())
        })
    };
    if let Some(next) = cached {
      return Ok((*next).clone());
    }
    match self
      .region_before_async_with(request_end, request_start, budget)
      .await?
    {
      Some(next) => Ok((*next).clone()),
      None => Err(KvError::RegionError("region before upper bound not found")),
    }
  }
}

/// Whether `meta` covers `upper` as an exclusive boundary.
pub(super) fn covers_upper(meta: &RegionMeta, upper: &[u8]) -> bool {
  if upper.is_empty() {
    return true;
  }
  meta.start_key.as_slice() < upper && (meta.end_key.is_empty() || meta.end_key.as_slice() >= upper)
}

/// Carries the caller's label and routing hints onto a rebuilt context.
fn carry_copr_route(target: &mut kvrpcpb::Context, base: Option<&kvrpcpb::Context>) {
  let Some(base) = base else {
    return;
  };
  target.request_source.clone_from(&base.request_source);
  target.busy_threshold_ms = base.busy_threshold_ms;
  target.not_fill_cache = base.not_fill_cache;
}
