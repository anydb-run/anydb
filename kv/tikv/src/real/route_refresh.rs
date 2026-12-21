//! Single-flight region refresh, stale-snapshot verification, and sanitized diagnostics.

use std::{
  cell::Cell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{FlowError, TimeoutBudget, precheck, with_budget, xxh3_64};
use anydb_kv_proto::pdpb;
use anydb_tuple::encode_memcmp;
use hio::{sync::AbortToken, time::sleep};

use super::{
  TiKvClient,
  batch_route::{DecodedRoute, decode_route, pd_region},
  retry_mode::map_retry_error,
};
use crate::{
  error::{KvError, KvResult},
  region::{RegionMeta, RouteInsert},
  retry::{RetryCfg, RetryClass, RetryFailure, retry_delay, run_with_retry},
};

/// Sanitized route-refresh or gap-retry diagnostic event.
///
/// Raw user key and value bytes are never formatted; keys are represented solely
/// by their `xxh3_64` digest and byte length.
pub(super) struct RouteDiagEvent<'a> {
  pub(super) event: &'static str,
  pub(super) key: Option<&'a [u8]>,
  pub(super) region_id: u64,
  pub(super) version: u64,
  pub(super) has_leader: bool,
  pub(super) attempt: u32,
}

/// Outcome of a single PD region refresh attempt.
pub(super) enum RefreshOutcome {
  /// Cache now holds a routable region (`has_leader() == true`) covering the key.
  Ready(Rc<RegionMeta>),
  /// PD reported a covering or overlapping region without an elected leader.
  Leaderless {
    /// Region identifier reported by PD.
    region_id: u64,
    /// Epoch version reported by PD.
    version: u64,
  },
  /// PD response and secondary cache lookup did not cover the key.
  Uncovered,
}

/// Maps a [`FlowError`] onto the client error vocabulary.
#[inline]
pub(super) fn map_flow_error(err: FlowError) -> KvError {
  match err {
    FlowError::Timeout(kind) => KvError::Timeout(kind),
    other => KvError::Flow(other),
  }
}

/// Classifies a PD refresh error into retryable vs fatal.
#[inline]
pub(super) fn classify_refresh_error(error: &KvError) -> RetryClass {
  match error {
    KvError::RegionError(_) => RetryClass::RegionStale,
    KvError::Grpc(inner) if !inner.is_timeout() && inner.is_retryable() => RetryClass::TransientIo,
    KvError::Flow(FlowError::Closed) => RetryClass::TransientIo,
    _ => RetryClass::Fatal,
  }
}

/// Sleeps `delay` while racing against `budget` and cooperative `abort`.
pub(super) async fn sleep_with_budget(
  delay: Duration,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> KvResult<()> {
  with_budget(sleep(delay), budget, Instant::now(), Some(abort))
    .await
    .map_err(map_flow_error)
}

/// Sleeps one bounded retry step, or surfaces `last_err` when attempts or budget run out.
pub(super) async fn wait_retry_step(
  cfg: RetryCfg,
  class: RetryClass,
  attempt: u32,
  budget: TimeoutBudget,
  abort: &AbortToken,
  last_err: KvError,
) -> KvResult<()> {
  if !class.is_retryable() || attempt >= cfg.max_attempt {
    return Err(last_err);
  }
  let at = Instant::now();
  if let Some(kind) = budget.expired_kind(at) {
    return Err(KvError::Timeout(kind));
  }
  let rem = budget.remaining_dur(at);
  let Some(delay) = retry_delay(cfg, class, attempt, rem) else {
    return Err(last_err);
  };
  if let Some(rem) = rem
    && delay >= rem
  {
    return Err(last_err);
  }
  sleep_with_budget(delay, budget, abort).await
}

impl TiKvClient {
  /// Records one sanitized route diagnostic line when a sink is attached.
  pub(super) fn emit_route_diag(&self, ev: RouteDiagEvent<'_>) {
    let Some(sink) = self.route_diag.as_ref() else {
      return;
    };
    let (key_hash, key_len) = ev.key.map_or((0_u64, 0_usize), |k| (xxh3_64(k), k.len()));
    sink.borrow_mut().push(format!(
      "event={} ks={} key_hash={key_hash:016x} key_len={key_len} region_id={} version={} has_leader={} attempt={}",
      ev.event,
      self.keyspace.id().get(),
      ev.region_id,
      ev.version,
      ev.has_leader,
      ev.attempt
    ));
  }

  /// Looks up a cached region that covers `key` and carries a routable leader.
  pub(super) fn find_ready_cached(&self, key: &[u8]) -> Option<Rc<RegionMeta>> {
    let cache = self.transport.cache().borrow();
    let meta = cache.find(key)?;
    if meta.contains(key) && meta.has_leader() {
      Some(meta)
    } else {
      None
    }
  }

  /// Applies a PD `BatchScanRegions` response to the cache and performs a
  /// secondary cache check after any stale snapshot interception.
  pub(super) fn apply_refresh_entries(
    &self,
    key: &[u8],
    entry_li: Vec<pdpb::PdRegion>,
    attempt: u32,
  ) -> KvResult<RefreshOutcome> {
    let mut cache = self.cache().borrow_mut();
    let mut covering: Option<Rc<RegionMeta>> = None;
    let mut leaderless_info: Option<(u64, u64)> = None;
    let mut saw_stale = false;
    // Keep the requested region resident for single-flight waiters even
    // when the cache is smaller than the adjacent-region prefetch.
    for entry in entry_li.into_iter().rev() {
      match decode_route(entry)? {
        DecodedRoute::Ready(meta) => {
          let region_id = meta.id;
          let version = meta.epoch.version;
          match cache.insert_route(meta) {
            RouteInsert::Inserted(cached) => {
              if cached.contains(key) && cached.has_leader() {
                covering = Some(cached);
              }
            }
            RouteInsert::RejectedStale(cached_old) => {
              saw_stale = true;
              self.emit_route_diag(RouteDiagEvent {
                event: "refresh_stale_snapshot",
                key: Some(key),
                region_id,
                version,
                has_leader: true,
                attempt,
              });
              if cached_old.contains(key) && cached_old.has_leader() {
                covering = Some(cached_old);
              }
            }
          }
        }
        DecodedRoute::Leaderless(meta) => {
          if meta.contains(key) || leaderless_info.is_none() {
            leaderless_info = Some((meta.id, meta.epoch.version));
          }
          self.emit_route_diag(RouteDiagEvent {
            event: "decode_leaderless",
            key: Some(key),
            region_id: meta.id,
            version: meta.epoch.version,
            has_leader: false,
            attempt,
          });
        }
      }
    }
    if covering.is_none()
      && let Some(found) = cache
        .find(key)
        .filter(|meta| meta.contains(key) && meta.has_leader())
    {
      if saw_stale {
        self.emit_route_diag(RouteDiagEvent {
          event: "stale_snapshot_cache_covered",
          key: Some(key),
          region_id: found.id,
          version: found.epoch.version,
          has_leader: true,
          attempt,
        });
      }
      covering = Some(found);
    }
    if let Some(meta) = covering {
      return Ok(RefreshOutcome::Ready(meta));
    }
    if let Some((region_id, version)) = leaderless_info {
      return Ok(RefreshOutcome::Leaderless { region_id, version });
    }
    Ok(RefreshOutcome::Uncovered)
  }

  /// Fetches one region covering `key` through a `QueryRegion` frame.
  pub(super) async fn refresh_region_once(
    &self,
    key: &[u8],
    attempt: u32,
    budget: TimeoutBudget,
  ) -> KvResult<RefreshOutcome> {
    let pd = self.transport.pd();
    let (mce_start, mce_end) = self.keyspace.mce_bound();
    let mut key_bound = Vec::with_capacity(key.len() + 16);
    encode_memcmp(key, &mut key_bound);
    let mut scan_start = if key_bound.as_slice() < mce_start.as_slice() {
      mce_start.clone()
    } else {
      key_bound
    };
    if scan_start.as_slice() >= mce_end.as_slice() {
      scan_start = mce_start.clone();
    }
    let req = pdpb::QueryRegionRequest {
      header: None,
      need_bucket: true,
      id_li: Vec::new(),
      key_li: vec![scan_start],
      prev_key_li: Vec::new(),
    };
    let resp = pd.query_region_with(req, budget).await?;
    let mut region_li = Vec::new();
    if let Some(&id) = resp.key_id_map.first()
      && id != 0
      && let Some(entry) = resp.regions_by_id.get(&id)
    {
      region_li.push(pd_region(entry.clone()));
    }
    self.apply_refresh_entries(key, region_li, attempt)
  }

  /// Runs one single-flight-coalesced PD refresh attempt for `retry_mode`.
  ///
  /// When a concurrent leader is cancelled before populating the cache, the
  /// woken waiter checks the cache and takes over the flight once.
  pub(super) async fn single_flight_refresh_once(
    &self,
    key: &[u8],
    attempt: u32,
    budget: TimeoutBudget,
  ) -> KvResult<RefreshOutcome> {
    if let Some(meta) = self.find_ready_cached(key) {
      return Ok(RefreshOutcome::Ready(meta));
    }
    let flight_key = key.to_vec();
    let Some(_lead) = self.transport.flight().enter(flight_key.clone()) else {
      with_budget(
        self.transport.flight().wait(&flight_key),
        budget,
        Instant::now(),
        Some(&self.abort),
      )
      .await
      .map_err(map_flow_error)?;
      if let Some(meta) = self.find_ready_cached(key) {
        return Ok(RefreshOutcome::Ready(meta));
      }
      self.emit_route_diag(RouteDiagEvent {
        event: "single_flight_takeover",
        key: Some(key),
        region_id: 0,
        version: 0,
        has_leader: false,
        attempt,
      });
      let Some(_lead) = self.transport.flight().enter(flight_key) else {
        return Ok(RefreshOutcome::Uncovered);
      };
      return self.refresh_region_once(key, attempt, budget).await;
    };
    self.refresh_region_once(key, attempt, budget).await
  }

  /// Resolves the region serving `key` under `budget` and `max_attempt`,
  /// coalescing misses via `SingleFlight` and retrying transient gaps.
  pub(super) async fn region_for_async_bounded(
    &self,
    key: &[u8],
    budget: TimeoutBudget,
    max_attempt: u32,
  ) -> KvResult<Rc<RegionMeta>> {
    if let Some(meta) = self.find_ready_cached(key) {
      return Ok(meta);
    }
    if max_attempt == 0 {
      return Err(KvError::Flow(FlowError::RetryExhausted));
    }
    let max_takeover = max_attempt.max(2);
    let mut takeover = 0_u32;
    loop {
      if let Some(meta) = self.find_ready_cached(key) {
        return Ok(meta);
      }
      precheck(budget, Instant::now(), Some(&self.abort)).map_err(map_flow_error)?;
      let flight_key = key.to_vec();
      let Some(_lead) = self.transport.flight().enter(flight_key.clone()) else {
        with_budget(
          self.transport.flight().wait(&flight_key),
          budget,
          Instant::now(),
          Some(&self.abort),
        )
        .await
        .map_err(map_flow_error)?;
        if let Some(meta) = self.find_ready_cached(key) {
          return Ok(meta);
        }
        takeover = takeover.saturating_add(1);
        self.emit_route_diag(RouteDiagEvent {
          event: "single_flight_takeover",
          key: Some(key),
          region_id: 0,
          version: 0,
          has_leader: false,
          attempt: takeover,
        });
        if takeover >= max_takeover {
          return Err(KvError::RegionError("region refresh failed"));
        }
        continue;
      };
      let mut cfg = self.retry_cfg;
      cfg.max_attempt = max_attempt.saturating_sub(takeover).max(1);
      let attempt = Cell::new(0_u32);
      let outcome = run_with_retry(cfg, budget, Some(&self.abort), Instant::now, || {
        let round = attempt.get().saturating_add(1);
        attempt.set(round);
        async move {
          if let Some(meta) = self.find_ready_cached(key) {
            return Ok(meta);
          }
          match self.refresh_region_once(key, round, budget).await {
            Ok(RefreshOutcome::Ready(meta)) => Ok(meta),
            Ok(RefreshOutcome::Leaderless { region_id, version }) => {
              self.emit_route_diag(RouteDiagEvent {
                event: "refresh_leaderless_retry",
                key: Some(key),
                region_id,
                version,
                has_leader: false,
                attempt: round,
              });
              Err(RetryFailure::new(
                RetryClass::LeaderChanged,
                KvError::RegionError("region has no leader"),
              ))
            }
            Ok(RefreshOutcome::Uncovered) => {
              self.emit_route_diag(RouteDiagEvent {
                event: "refresh_uncovered_retry",
                key: Some(key),
                region_id: 0,
                version: 0,
                has_leader: false,
                attempt: round,
              });
              Err(RetryFailure::new(
                RetryClass::RegionStale,
                KvError::RegionError("region refresh did not cover the key"),
              ))
            }
            Err(error) => {
              let class = classify_refresh_error(&error);
              if class.is_retryable() {
                self.emit_route_diag(RouteDiagEvent {
                  event: "refresh_error_retry",
                  key: Some(key),
                  region_id: 0,
                  version: 0,
                  has_leader: false,
                  attempt: round,
                });
              }
              Err(RetryFailure::new(class, error))
            }
          }
        }
      })
      .await;
      return outcome.map_err(map_retry_error);
    }
  }
}
