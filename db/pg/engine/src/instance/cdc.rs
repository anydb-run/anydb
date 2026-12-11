//! Ordered catalog CDC feed wiring for the embedded PostgreSQL instance.
//!
//! The feed body, batch projection and invalidation coalescing live in the
//! protocol-neutral [`anydb_runtime`] module. This file only binds the feed to
//! the mock cluster or the core's real TiKV client and restarts it after a
//! terminal poll failure.

use anydb_base::Tso;
use anydb_cdc::InvalidationKey;
use anydb_kv::{GcPd, KvClient};
use anydb_runtime::{
  Error, Result, RuntimeCdcFeed,
  runtime::{CdcFeedSpi, CdcOpen, sys_meta_cfg},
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
  S::open(&engine.backend, &engine.keyspace, sys_meta_cfg(start_ts))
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
    Error::Cdc(err)
  }
}
