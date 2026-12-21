//! Shared region retry loop: response classification and attempt accounting.

use core::{cell::Cell, future::Future};
use std::{cell::RefCell, rc::Rc, time::Instant};

use anydb_base::{AbortableBackoff, Error, ExpBackoff, FlowError, TimeoutBudget};
use anydb_grpc::GrpcError;
use anydb_kv_proto::{errorpb, kvrpcpb};
use hio::sync::AbortToken;

use super::{
  route::classify_region_error,
  route_refresh::{RefreshOutcome, classify_refresh_error},
};
use crate::{
  error::{KvError, KvResult},
  region::{LocalRegionCache, RegionMeta, RegionRecovery, recover_region_error},
  retry::{RetryCfg, RetryClass, RetryFailure, run_with_retry},
};

/// Largest number of blocking-lock or stale-coverage rounds one request runs.
///
/// A lock resolver that never converges or a cache that keeps reporting an
/// uncovered range must surface a failure instead of spinning under an
/// unbounded budget.
pub(super) const MAX_REQUEST_ROUND: u32 = 16;

/// Delay ceiling of round zero in microseconds.
const PAUSE_BASE_US: u64 = 1_000;
/// Largest pause between two rounds in microseconds.
const PAUSE_CAP_US: u64 = 32_000;
/// Largest shift applied to the pause ceiling.
const PAUSE_MAX_SHIFT: u32 = 5;

/// Bounds repeated lock-resolution and stale-coverage rounds of one request.
///
/// Each reissue is separated by a small exponential pause that is raced against
/// the statement deadline and the cooperative abort token, so a hot lock or a
/// stale region cache can neither busy-spin nor outlive the caller's budget.
pub(super) struct RequestRound<'a> {
  count: u32,
  backoff: AbortableBackoff<'a>,
}

impl<'a> RequestRound<'a> {
  /// Starts the round counter of one request under its budget and abort token.
  pub(super) const fn new(budget: TimeoutBudget, abort: &'a AbortToken) -> Self {
    Self {
      count: 0,
      backoff: AbortableBackoff::new(
        ExpBackoff::new(PAUSE_BASE_US, PAUSE_CAP_US, PAUSE_MAX_SHIFT),
        budget,
        abort,
      ),
    }
  }

  /// Counts one round and returns whether another attempt is still allowed.
  pub(super) fn advance(&mut self) -> bool {
    self.count = self.count.saturating_add(1);
    self.count <= MAX_REQUEST_ROUND
  }

  /// Bounded backoff before the next reissue.
  pub(super) async fn pause(&mut self) -> KvResult<()> {
    self
      .backoff
      .wait()
      .await
      .map(|_| ())
      .map_err(|err| match err {
        Error::Timeout(kind) => KvError::Timeout(kind),
        other => KvError::Base(other),
      })
  }
}

/// Shared or borrowed route metadata carried across retry attempts.
#[derive(Clone)]
pub(super) enum RegionRouteMeta<'a> {
  /// Caller already held only a borrowed reference.
  Borrowed(&'a RegionMeta),
  /// Caller supplied the cache's shared region handle.
  Shared(Rc<RegionMeta>),
}

impl<'a> From<&'a RegionMeta> for RegionRouteMeta<'a> {
  fn from(meta: &'a RegionMeta) -> Self {
    Self::Borrowed(meta)
  }
}

impl<'a> From<&'a Rc<RegionMeta>> for RegionRouteMeta<'a> {
  fn from(meta: &'a Rc<RegionMeta>) -> Self {
    Self::Shared(Rc::clone(meta))
  }
}

impl<'a> From<Rc<RegionMeta>> for RegionRouteMeta<'a> {
  fn from(meta: Rc<RegionMeta>) -> Self {
    Self::Shared(meta)
  }
}

/// Inputs defining how `run_region_retry_mode` bounds and routes retries.
pub(super) struct RetryTarget<'a> {
  pub(super) meta: RegionRouteMeta<'a>,
  pub(super) budget: TimeoutBudget,
  pub(super) regroup_on_split: bool,
  /// Key actually requested; a split retry must resolve by this key rather than
  /// by the stale region start key.
  pub(super) retry_key: Option<&'a [u8]>,
  /// Retry policy inherited from the client configuration.
  pub(super) cfg: RetryCfg,
}

/// Failure of one region-retried attempt.
pub(super) enum RegionAttemptError {
  /// TiKV reported a region error that may be recovered and retried.
  Region(Box<errorpb::Error>),
  /// An idempotent request failed on a transient transport error.
  Transient(KvError),
  /// A client-side failure that must surface immediately.
  Fatal(KvError),
}

/// Error surfaced once a route-preserving region rejection stops retrying.
///
/// It must not be a [`KvError::RegionError`]: outer regroup loops infer a stale
/// region topology from that variant and would replay an overloaded request
/// up to `REGION_REGROUP_MAX` more rounds.
pub(super) fn terminal_region_error(class: RetryClass) -> KvError {
  match class {
    RetryClass::DataIsNotReady => KvError::DataNotReady,
    RetryClass::ServerIsBusy { .. }
    | RetryClass::MaxTimestampNotSynced
    | RetryClass::ReadIndexNotReady
    | RetryClass::DiskFull { .. } => KvError::Flow(FlowError::RetryExhausted),
    _ => KvError::RegionError("tikv region error"),
  }
}

/// Maps a transport failure onto Fatal or Transient.
///
/// Only idempotent reads may be replayed after the connection disappeared;
/// a write may already have reached the server.
pub(super) fn region_attempt_error(idempotent: bool, error: KvError) -> RegionAttemptError {
  let transient = idempotent
    && matches!(
      error,
      KvError::Grpc(GrpcError::Closed | GrpcError::Unavailable | GrpcError::Io(_))
    );
  if transient {
    RegionAttemptError::Transient(error)
  } else {
    RegionAttemptError::Fatal(error)
  }
}

/// Extracts the region error carried by one TiKV response.
pub(super) trait RegionErrorView {
  /// Region error of this response, when any.
  fn region_error_ref(&self) -> Option<&errorpb::Error>;
}

macro_rules! impl_region_error_view {
  ($($resp:ty),* $(,)?) => {
    $(impl RegionErrorView for $resp {
      fn region_error_ref(&self) -> Option<&errorpb::Error> {
        self.region_error.as_deref()
      }
    })*
  };
}

impl_region_error_view!(
  kvrpcpb::GetResponse,
  kvrpcpb::BatchGetResponse,
  kvrpcpb::ScanResponse,
  kvrpcpb::ScanLockResponse,
  kvrpcpb::PrewriteResponse,
  kvrpcpb::CommitResponse,
  kvrpcpb::BatchRollbackResponse,
  kvrpcpb::PessimisticLockResponse,
  kvrpcpb::PessimisticRollbackResponse,
  kvrpcpb::CheckSecondaryLocksResponse,
  kvrpcpb::CheckTxnStatusResponse,
  kvrpcpb::ResolveLockResponse,
  kvrpcpb::TxnHeartBeatResponse,
  kvrpcpb::FlushResponse,
  kvrpcpb::BufferBatchGetResponse,
);

/// Outcome of resolving the next route after a region error or deferred refresh.
enum NextRoute {
  /// Cache or PD supplied a routable region covering the target key.
  Ready(Rc<RegionMeta>),
  /// Refresh hit a transient gap or leaderless region; back off and retry.
  RetryLater { class: RetryClass, error: KvError },
  /// Refresh hit a non-retryable error; abort immediately.
  Fatal(KvError),
}

/// Looks up a cached routable route or invokes `refresh` via cold stack.
async fn resolve_next_route<Refresh, RFut>(
  cache: &RefCell<LocalRegionCache>,
  meta_id: u64,
  lookup_key: &[u8],
  round: u32,
  refresh: &Refresh,
) -> NextRoute
where
  Refresh: Fn(Vec<u8>, u32) -> RFut,
  RFut: Future<Output = KvResult<RefreshOutcome>>,
{
  let cached = {
    let guard = cache.borrow();
    guard
      .by_id(meta_id)
      .filter(|meta| meta.contains(lookup_key) && meta.has_leader())
      .or_else(|| {
        guard
          .find(lookup_key)
          .filter(|meta| meta.contains(lookup_key) && meta.has_leader())
      })
  };
  if let Some(next) = cached {
    return NextRoute::Ready(next);
  }
  // Move the cold PD refresh off the hot poll stack so every retry
  // does not carry `RFut` there.
  match anydb_base::cold_stack(refresh(lookup_key.to_vec(), round)).await {
    Ok(RefreshOutcome::Ready(meta)) => NextRoute::Ready(meta),
    Ok(RefreshOutcome::Leaderless { .. }) => NextRoute::RetryLater {
      class: RetryClass::LeaderChanged,
      error: KvError::RegionError("region has no leader"),
    },
    Ok(RefreshOutcome::Uncovered) => NextRoute::RetryLater {
      class: RetryClass::RegionStale,
      error: KvError::RegionError("region refresh did not cover the key"),
    },
    Err(error) => {
      let class = classify_refresh_error(&error);
      if class.is_retryable() {
        NextRoute::RetryLater { class, error }
      } else {
        NextRoute::Fatal(error)
      }
    }
  }
}

/// Inner retry loop optionally surfacing split/epoch errors to regroup callers.
pub(super) async fn run_region_retry_mode<T, F, Fut, Refresh, RFut>(
  cache: &RefCell<LocalRegionCache>,
  target: RetryTarget<'_>,
  abort: Option<&AbortToken>,
  attempt: F,
  refresh: Refresh,
) -> KvResult<T>
where
  F: FnMut(Rc<RegionMeta>) -> Fut,
  Fut: Future<Output = Result<T, RegionAttemptError>>,
  Refresh: Fn(Vec<u8>, u32) -> RFut,
  RFut: Future<Output = KvResult<RefreshOutcome>>,
{
  let RetryTarget {
    meta,
    budget,
    regroup_on_split,
    retry_key,
    cfg,
  } = target;
  let current = RefCell::new(match meta {
    RegionRouteMeta::Borrowed(meta) => Rc::new(meta.clone()),
    RegionRouteMeta::Shared(meta) => meta,
  });
  let attempt_cell = RefCell::new(attempt);
  let needs_refresh = Cell::new(false);
  let pending_regroup = Cell::new(false);
  let round_cell = Cell::new(0_u32);
  let outcome = run_with_retry(cfg, budget, abort, Instant::now, || {
    let round = round_cell.get().saturating_add(1);
    round_cell.set(round);
    let current_ref = &current;
    let attempt_ref = &attempt_cell;
    let refresh_ref = &refresh;
    let needs_refresh_ref = &needs_refresh;
    let pending_regroup_ref = &pending_regroup;
    async move {
      if needs_refresh_ref.get() {
        let meta_now = current_ref.borrow().clone();
        let lookup_key = retry_key.unwrap_or(meta_now.start_key.as_slice());
        match resolve_next_route(cache, meta_now.id, lookup_key, round, refresh_ref).await {
          NextRoute::Ready(next) => {
            if regroup_on_split
              && (pending_regroup_ref.replace(false) || region_changed(&meta_now, &next))
            {
              needs_refresh_ref.set(false);
              return Err(RetryFailure::new(
                RetryClass::Fatal,
                KvError::RegionError("region split needs regroup"),
              ));
            }
            *current_ref.borrow_mut() = next;
            needs_refresh_ref.set(false);
          }
          NextRoute::RetryLater { class, error } => {
            return Err(RetryFailure::new(class, error));
          }
          NextRoute::Fatal(error) => {
            return Err(RetryFailure::new(RetryClass::Fatal, error));
          }
        }
      }
      let meta_now = current_ref.borrow().clone();
      let fut = {
        let mut build = attempt_ref.borrow_mut();
        build(Rc::clone(&meta_now))
      };
      match fut.await {
        Ok(value) => Ok(value),
        Err(RegionAttemptError::Fatal(error)) => Err(RetryFailure::new(RetryClass::Fatal, error)),
        Err(RegionAttemptError::Transient(error)) => {
          Err(RetryFailure::new(RetryClass::TransientIo, error))
        }
        Err(RegionAttemptError::Region(error)) => {
          if let Some(incompatible) = error.incompatible_request.as_ref() {
            return Err(RetryFailure::new(
              RetryClass::Fatal,
              KvError::incompatible(incompatible),
            ));
          }
          let class = classify_region_error(&error);
          if class == RetryClass::UndeterminedResult {
            return Err(RetryFailure::new(RetryClass::Fatal, KvError::Undetermined));
          }
          if !class.is_retryable() {
            return Err(RetryFailure::new(
              RetryClass::Fatal,
              terminal_region_error(class),
            ));
          }
          let is_split = error.epoch_not_match.is_some() || error.key_not_in_region.is_some();
          let meta_ref = meta_now.as_ref();
          let recovery = match recover_region_error(&mut cache.borrow_mut(), meta_ref, &error) {
            Ok(recovery) => recovery,
            Err(error) => return Err(RetryFailure::new(RetryClass::Fatal, error)),
          };
          if recovery == RegionRecovery::Overloaded {
            // The cached route is still valid: retry the same region without
            // evicting it or paying a PD refresh.
            return Err(RetryFailure::new(class, terminal_region_error(class)));
          }
          if recovery == RegionRecovery::Unrecovered {
            // The server supplied no inline recovery data, so the stale route
            // cannot be trusted: evict it and resolve the region from PD.
            cache.borrow_mut().invalidate(meta_ref.id);
          }
          let lookup_key = retry_key.unwrap_or(meta_ref.start_key.as_slice());
          match resolve_next_route(cache, meta_ref.id, lookup_key, round, refresh_ref).await {
            NextRoute::Ready(next) => {
              if regroup_on_split && (is_split || region_changed(meta_ref, &next)) {
                return Err(RetryFailure::new(
                  RetryClass::Fatal,
                  KvError::RegionError("region split needs regroup"),
                ));
              }
              *current_ref.borrow_mut() = next;
              needs_refresh_ref.set(false);
              Err(RetryFailure::new(class, terminal_region_error(class)))
            }
            NextRoute::RetryLater {
              class: refresh_class,
              error: refresh_err,
            } => {
              needs_refresh_ref.set(true);
              pending_regroup_ref.set(regroup_on_split && is_split);
              Err(RetryFailure::new(refresh_class, refresh_err))
            }
            NextRoute::Fatal(refresh_err) => Err(RetryFailure::new(RetryClass::Fatal, refresh_err)),
          }
        }
      }
    }
  })
  .await;
  match outcome {
    Ok(value) => Ok(value),
    Err(error) => Err(map_retry_error(error)),
  }
}

/// Whether a refreshed route changed identity, bounds or split version.
///
/// TiKV silently truncates a forward scan to the region end, so any topology
/// change must force the caller to regroup instead of resuming past rows the
/// new region does not cover.
fn region_changed(old: &RegionMeta, new: &RegionMeta) -> bool {
  old.id != new.id
    || old.start_key != new.start_key
    || old.end_key != new.end_key
    || old.epoch.version != new.epoch.version
}

/// Unwraps an expired budget reported by the shared retry loop.
pub(super) fn map_retry_error(error: KvError) -> KvError {
  match error {
    KvError::Flow(FlowError::Timeout(kind)) => KvError::Timeout(kind),
    other => other,
  }
}
