//! Ordered catalog CDC feed wiring for the embedded PostgreSQL instance.
//!
//! The feed body, batch projection and invalidation coalescing live in the
//! protocol-neutral [`anydb_runtime`] module. This file only binds the feed to
//! the mock cluster or the core's real TiKV client and restarts it after a
//! terminal poll failure.

use core::result::Result as CoreResult;

use anydb_base::Tso;
use anydb_catalog::CatalogInvalidation;
use anydb_cdc::{CdcChange, CdcChangeBatch, DEFAULT_PENDING_CAP, InvalidationKey, WatchRouter};
use anydb_kv::{GcPd, KvClient};
use anydb_runtime::{
  Error, Result, RuntimeCdcFeed,
  runtime::{CdcFeedSpi, CdcOpen, sys_meta_cfg},
};
use hio::{
  Either,
  chan::{MAsyncRx, mpmc},
  rt::PlatWake,
  select, yield_now,
};

use super::AnyDbInstance;
use crate::engine::{EngineCtx, RuntimeInvalidation};

/// Builds the Infra core's mandatory catalog feed.
///
/// The feed starts at `start_ts`, which a real cluster captures before its
/// catalog reload so no committed event is skipped. `filter_loop` stays off:
/// metadata written by inbound replication (`txn_source` 1..=15) still has to
/// invalidate worker caches, and the replication sink suppresses its own echo.
///
/// # Errors
///
/// Returns the pipeline construction failure; a node that cannot observe the
/// catalog stream must stop instead of running blind.
pub(crate) fn build_feed<B: KvClient, S: CdcFeedSpi + CdcOpen<B>>(
  engine: &EngineCtx<B>,
  start_ts: Tso,
) -> Result<RuntimeCdcFeed<S>> {
  S::open(
    &engine.backend,
    &engine.store.keyspace,
    sys_meta_cfg(start_ts),
  )
}

impl<B: KvClient, S: CdcFeedSpi + CdcOpen<B>, G: GcPd> AnyDbInstance<B, S, G> {
  /// Marks every catalog cache dirty and restarts the feed after a poll failure.
  pub(crate) fn recover_cdc(&mut self, err: anydb_cdc::Error) -> Error {
    let ts = Tso::new(self.cdc_checkpoint);
    log::warn!(
      "anydb: catalog CDC feed failed, rebuilding from checkpoint {}: {err}",
      ts.get()
    );
    self
      .engine
      .apply_invalidation(RuntimeInvalidation::from_key(InvalidationKey::All, ts));
    self.publish_key(InvalidationKey::All, ts);
    match build_feed(&self.engine, ts) {
      Ok(feed) => self.cdc = feed,
      Err(rebuild) => {
        // The checkpoint restart failed as well: report the rebuild failure so
        // the Infra loop stops instead of continuing without a feed.
        log::error!("anydb: catalog CDC feed rebuild failed: {rebuild}");
        return rebuild;
      }
    }
    Error::Cdc(Box::new(err))
  }
}

/// Initial reconnect delay after a catalog CDC poll failure, in milliseconds.
pub(crate) const RETRY_BASE_MS: u64 = 100;
/// Upper bound of the exponential catalog CDC reconnect delay, in milliseconds.
pub(crate) const RETRY_MAX_MS: u64 = 2_000;

/// Doubles one reconnect delay up to [`RETRY_MAX_MS`].
pub(crate) fn next_backoff(current: u64) -> u64 {
  if current == 0 {
    RETRY_BASE_MS
  } else {
    current.saturating_mul(2).min(RETRY_MAX_MS)
  }
}

/// Rebuilds the catalog feed from a fresh PD timestamp.
///
/// A failed feed may have missed commits of the old checkpoint, and its caches
/// are invalidated anyway, so the restart timestamp is the latest allocated TSO.
///
/// # Errors
///
/// Returns the timestamp or pipeline construction failure.
pub(crate) async fn reconnect<B: KvClient, S: CdcFeedSpi + CdcOpen<B>>(
  engine: &EngineCtx<B>,
  checkpoint: u64,
) -> CoreResult<(RuntimeCdcFeed<S>, u64), String> {
  let latest = engine
    .store
    .tso
    .tso()
    .await
    .map_err(|err| err.to_string())?;
  let ts = checkpoint.max(latest);
  let feed = build_feed::<B, S>(engine, Tso::new(ts)).map_err(|err| err.to_string())?;
  Ok((feed, ts))
}

/// Publishes one invalidation onto the worker mesh.
///
/// A publish or wake failure means a worker core can keep serving a stale
/// descriptor, so the Infra core stops instead of swallowing it.
pub(crate) fn publish_invalidation(
  watch: &mut WatchRouter<PlatWake>,
  key: InvalidationKey,
  resolved_ts: Tso,
) -> CoreResult<(), String> {
  watch
    .publish_invalidation(key, resolved_ts)
    .map(|_| ())
    .map_err(|err| format!("invalidation publish failed: {err}"))
}

/// Drains every locally submitted invalidation into the engine and the watcher.
///
/// A local DDL wakes the Infra core through `source`, so draining it before
/// every wait publishes the change to the workers without the periodic RPC
/// delay.
pub(crate) fn drain_source_invalidation<B: KvClient>(
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  engine: &EngineCtx<B>,
  watch: &mut WatchRouter<PlatWake>,
) -> CoreResult<(), String> {
  while let Ok(msg) = source.try_recv() {
    let invalidation = RuntimeInvalidation::from(msg);
    engine.apply_invalidation(invalidation);
    publish_invalidation(watch, invalidation.key, invalidation.commit_ts)?;
  }
  if watch.has_pending() {
    watch
      .pump(DEFAULT_PENDING_CAP)
      .map_err(|err| format!("invalidation pump failed: {err}"))?;
  }
  Ok(())
}

/// Feeds committed node-lease rows to the DDL convergence watchers.
pub(crate) fn apply_node_lease_change_li<B: KvClient>(
  engine: &EngineCtx<B>,
  change_li: &[CdcChange],
) {
  let Ok(executor) = engine.ddl_executor() else {
    return;
  };
  for change in change_li {
    if let Err(err) = executor.apply_node_lease_change(change) {
      log::warn!("anydb: node lease event apply failed: {err}");
    }
  }
}

/// Bounded cooperative yields one infra tick spends draining a ready feed.
const CDC_READY_YIELD_CNT: u32 = 64;

/// Polls the feed without a fixed timer, yielding while a ready batch settles.
pub(crate) async fn next_ready<S: CdcFeedSpi>(
  feed: &mut RuntimeCdcFeed<S>,
) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
  let mut yields = 0_u32;
  loop {
    // `select` is left-biased, so the feed must be the left future: a ready
    // batch is observed before the yield future can satisfy the select.
    match select(feed.next(), yield_now()).await {
      Either::Left(batch) => return batch,
      Either::Right(()) => {
        yields = yields.saturating_add(1);
        if yields >= CDC_READY_YIELD_CNT {
          return Ok(None);
        }
      }
    }
  }
}
