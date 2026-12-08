//! Region-error retry for one coprocessor call.

use std::{cell::RefCell, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_flow::{RetryBackoff, RetryCfg, RetryClass};
use anydb_grpc::GrpcError;
use anydb_kv_proto::{coprocessor, kvrpcpb, path};
use hio::time::sleep;

use super::{TiKvClient, route::ReadRoute};
use crate::{
  error::{KvError, KvResult},
  lock::ResolvedLockCache,
  region::RegionMeta,
  transport::is_conn_gone,
  txn::ReadMode,
};

/// Deadline and per-request lock hints of one coprocessor call.
pub(super) struct CoprCallCtx<'a> {
  pub(super) budget: TimeoutBudget,
  pub(super) lock_cache: &'a RefCell<ResolvedLockCache>,
}

impl TiKvClient {
  /// Retries one coprocessor call across transient region errors.
  ///
  /// `NotLeader` and `EpochNotMatch` update the cache inline, and the retry is
  /// re-routed to the new store without a PD round trip. `desc` selects the
  /// boundary used to resolve a split: an ascending scan follows the requested
  /// lower bound, a descending index scan follows the requested upper bound.
  pub(super) async fn retry_copr(
    &self,
    meta: &RegionMeta,
    call: &coprocessor::Request,
    route: ReadRoute,
    desc: bool,
    spec: CoprCallCtx<'_>,
  ) -> KvResult<(coprocessor::Response, RegionMeta)> {
    let cfg = RetryCfg::default();
    let backoff = RetryBackoff::new(cfg);
    let (request_start, request_end) = match call.range_li.first() {
      Some(range) => (range.start.clone(), range.end.clone()),
      None => (Vec::new(), Vec::new()),
    };
    let mut current = meta.clone();
    let mut attempt = 0u32;
    let mut skipped_bucket = false;
    let mut mode = route.mode;
    loop {
      // A split may have moved the requested boundary out of the region we
      // were routed to. Report the updated metadata so the caller re-routes
      // instead of silently dropping part of the range.
      if desc {
        if !request_end.is_empty()
          && (current.start_key.as_slice() >= request_end.as_slice()
            || (!current.end_key.is_empty() && current.end_key.as_slice() < request_end.as_slice()))
        {
          // The region does not reach the requested upper bound; the caller
          // must route from the upper bound before descending into it. Never
          // execute the left sibling first, or the rows would interleave.
          return Ok((coprocessor::Response::default(), current));
        }
      } else if !current.contains(&request_start) {
        return Ok((coprocessor::Response::default(), current));
      }
      let at = Instant::now();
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
      let mut route_cfg = ReadRoute::read(mode, route.read_ts);
      route_cfg.is_retry_request = attempt != 0 || skipped_bucket;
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
          if retryable && attempt + 1 < cfg.max_attempt {
            attempt = attempt.saturating_add(1);
            if let Some(delay) = backoff.delay(
              RetryClass::TransientIo,
              attempt,
              spec.budget.remaining_dur(Instant::now()),
            ) {
              sleep(delay).await;
              continue;
            }
          }
          return Err(error.into());
        }
      };
      if let Some(error) = resp.region_error.as_ref() {
        let class = Self::classify_region_error(error);
        let mapped = self.region_error(&current, error.clone());
        if class == RetryClass::DataIsNotReady && mode != ReadMode::Leader {
          // A follower that has not applied the read timestamp is retried on
          // the leader instead of backing off.
          mode = ReadMode::Leader;
          continue;
        }
        if !class.is_retryable() {
          return Err(mapped);
        }
        attempt = attempt.saturating_add(1);
        if attempt >= cfg.max_attempt {
          return Err(mapped);
        }
        let Some(delay) = backoff.delay(class, attempt, spec.budget.remaining_dur(Instant::now()))
        else {
          return Err(mapped);
        };
        sleep(delay).await;
        current = if desc {
          self
            .region_before_retry(current.id, &request_end, &request_start)
            .await?
        } else {
          self.region_at_retry(current.id, &request_start).await?
        };
        continue;
      }
      if resp.other_error.contains("Request range exceeds bound") {
        // The bucket boundaries are stale; drop them and retry bucket-less
        // exactly once so a persistent server error cannot spin forever.
        if !skipped_bucket {
          skipped_bucket = true;
          self.transport.cache().borrow_mut().clear_bucket(current.id);
          current.bucket = None;
          continue;
        }
        return Err(KvError::Coprocessor("tikv rejected the request range"));
      }
      return Ok((resp, current));
    }
  }

  /// Resolves the retry region of an ascending request by its lower bound.
  async fn region_at_retry(&self, region_id: u64, key: &[u8]) -> KvResult<RegionMeta> {
    let cached = {
      let cache = self.transport.cache().borrow();
      cache
        .by_id(region_id)
        .filter(|meta| meta.contains(key))
        .or_else(|| cache.find(key))
    };
    match cached {
      Some(next) => Ok((*next).clone()),
      None => Ok((*self.region_for_async(key).await?).clone()),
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
  ) -> KvResult<RegionMeta> {
    let cached = {
      let cache = self.transport.cache().borrow();
      cache
        .by_id(region_id)
        .filter(|meta| covers_upper(meta, request_end))
        .or_else(|| cache.find_before(request_end))
    };
    if let Some(next) = cached {
      return Ok((*next).clone());
    }
    match self.region_before_async(request_end, request_start).await? {
      Some(next) => Ok((*next).clone()),
      None => Err(KvError::RegionError("region before upper bound not found")),
    }
  }
}

/// Whether `meta` covers `upper` as an exclusive boundary.
fn covers_upper(meta: &RegionMeta, upper: &[u8]) -> bool {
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
