//! Shared region retry loop: response classification and attempt accounting.

use core::future::Future;
use std::{cell::RefCell, rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_flow::{FlowError, RetryCfg, RetryClass, RetryFailure, run_with_retry};
use anydb_grpc::GrpcError;
use anydb_kv_proto::{errorpb, kvrpcpb};
use hio::sync::AbortToken;

use super::route::classify_region_error;
use crate::{
  error::{KvError, KvResult},
  region::{LocalRegionCache, RegionMeta, recover_region_error},
};

/// Inputs defining how `run_region_retry_mode` bounds and routes retries.
pub(super) struct RetryTarget<'a> {
  pub(super) meta: &'a RegionMeta,
  pub(super) budget: TimeoutBudget,
  pub(super) regroup_on_split: bool,
  /// Key actually requested; a split retry must resolve by this key rather than
  /// by the stale region start key.
  pub(super) retry_key: Option<&'a [u8]>,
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

/// Inner retry loop optionally surfacing split/epoch errors to regroup callers.
pub(super) async fn run_region_retry_mode<T, F, Fut, Refresh, RFut>(
  cache: &RefCell<LocalRegionCache>,
  target: RetryTarget<'_>,
  abort: Option<&AbortToken>,
  attempt: F,
  refresh: Refresh,
) -> KvResult<T>
where
  F: FnMut(RegionMeta) -> Fut,
  Fut: Future<Output = Result<T, RegionAttemptError>>,
  Refresh: Fn(Vec<u8>) -> RFut,
  RFut: Future<Output = KvResult<RegionMeta>>,
{
  let RetryTarget {
    meta,
    budget,
    regroup_on_split,
    retry_key,
  } = target;
  let cfg = RetryCfg::default();
  let current = RefCell::new(meta.clone());
  let attempt_cell = RefCell::new(attempt);
  let outcome = run_with_retry(cfg, budget, abort, Instant::now, || {
    let meta_now = current.borrow().clone();
    let current_ref = &current;
    let attempt_ref = &attempt_cell;
    let refresh_ref = &refresh;
    async move {
      let fut = {
        let mut build = attempt_ref.borrow_mut();
        build(meta_now.clone())
      };
      match fut.await {
        Ok(value) => Ok(value),
        Err(RegionAttemptError::Fatal(error)) => Err(RetryFailure::new(RetryClass::Fatal, error)),
        Err(RegionAttemptError::Transient(error)) => {
          Err(RetryFailure::new(RetryClass::TransientIo, error))
        }
        Err(RegionAttemptError::Region(error)) => {
          let is_split = error.epoch_not_match.is_some() || error.key_not_in_region.is_some();
          let class = classify_region_error(&error);
          let _ = recover_region_error(&mut cache.borrow_mut(), &meta_now, &error);
          let lookup_key = retry_key.unwrap_or(meta_now.start_key.as_slice());
          let cached = {
            let guard = cache.borrow();
            guard
              .by_id(meta_now.id)
              .filter(|meta| meta.contains(lookup_key))
              .or_else(|| guard.find(lookup_key))
          };
          let next = match cached {
            Some(next) => Some(next),
            // Isolate the cold PD refresh future behind `Box::pin` so every
            // hot-path retry does not carry `RFut` on the coroutine stack.
            None => match Box::pin(refresh_ref(
              retry_key.map_or_else(|| meta_now.start_key.clone(), <[u8]>::to_vec),
            ))
            .await
            {
              Ok(meta) => Some(Rc::new(meta)),
              Err(error) => {
                return Err(RetryFailure::new(RetryClass::Fatal, error));
              }
            },
          };
          if let Some(next) = next {
            *current_ref.borrow_mut() = (*next).clone();
          }
          if regroup_on_split && is_split {
            return Err(RetryFailure::new(
              RetryClass::Fatal,
              KvError::RegionError("region split needs regroup"),
            ));
          }
          if !class.is_retryable() {
            return Err(RetryFailure::new(
              RetryClass::Fatal,
              KvError::RegionError("region error"),
            ));
          }
          Err(RetryFailure::new(
            class,
            KvError::RegionError("tikv region error"),
          ))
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

/// Unwraps an expired budget reported by the shared retry loop.
pub(super) fn map_retry_error(error: KvError) -> KvError {
  match error {
    KvError::Flow(FlowError::Timeout(kind)) => KvError::Timeout(kind),
    other => other,
  }
}
