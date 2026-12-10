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
  AnyDbConfig, Error, RuntimeCdcFeed,
  runtime::{CdcFactory, CdcFeedSpi, sys_meta_cfg},
};

use super::AnyDbInstance;
use crate::engine::{EngineCtx, RuntimeInvalidation};

/// Builds the Infra core's catalog feed when CDC is enabled.
///
/// The feed starts at `start_ts`, which a real cluster captures before its
/// catalog reload so no committed event is skipped. `filter_loop` stays off:
/// metadata written by inbound replication (`txn_source` 1..=15) still has to
/// invalidate worker caches, and the replication sink suppresses its own echo.
pub(crate) fn build_feed<B: KvClient, S: CdcFeedSpi>(
  cfg: &AnyDbConfig,
  engine: &EngineCtx<B>,
  start_ts: Tso,
  factory: Option<CdcFactory<B, S>>,
) -> Option<RuntimeCdcFeed<S>> {
  if !cfg.cdc_enabled {
    return None;
  }
  let factory = factory?;
  let pipeline_cfg = sys_meta_cfg(start_ts);
  match factory(&engine.backend, &engine.keyspace, pipeline_cfg) {
    Ok(feed) => Some(feed),
    Err(err) => {
      log::warn!("anydb: catalog CDC feed is unavailable: {err}");
      None
    }
  }
}

impl<B: KvClient, S: CdcFeedSpi, G: GcPd> AnyDbInstance<B, S, G> {
  /// Marks every catalog cache dirty and restarts the feed after a poll failure.
  pub(crate) fn recover_cdc(&mut self, err: anydb_cdc::Error) -> Error {
    let ts = Tso::new(self.cdc_checkpoint);
    log::warn!(
      "anydb: catalog CDC feed failed, rebuilding from checkpoint {}: {err}",
      ts.get()
    );
    let _ = self
      .engine
      .apply_invalidation(RuntimeInvalidation::from_key(InvalidationKey::All, ts));
    let _ = self.publish_key(InvalidationKey::All, ts);
    self.cdc = build_feed(&self.cfg, &self.engine, ts, self.cdc_factory);
    Error::Cdc(err)
  }
}
