//! Ordered catalog CDC feed wiring for the embedded PostgreSQL instance.
//!
//! The feed body, batch projection and invalidation coalescing live in the
//! protocol-neutral [`crate::runtime`] module. This file only binds the feed to
//! the mock cluster or the core's real TiKV client and restarts it after a
//! terminal poll failure.

use anydb_base::Tso;
use anydb_cdc::InvalidationKey;

use super::AnyDbInstance;
use crate::{
  config::AnyDbConfig,
  engine::{EngineCtx, RuntimeInvalidation},
  error::Error,
  runtime::{RuntimeCdcFeed, cdc::sys_meta_cfg},
};

/// Builds the Infra core's catalog feed when CDC is enabled.
///
/// The feed starts at `start_ts`, which a real cluster captures before its
/// catalog reload so no committed event is skipped. `filter_loop` stays off:
/// metadata written by inbound replication (`txn_source` 1..=15) still has to
/// invalidate worker caches, and the replication sink suppresses its own echo.
pub(crate) fn build_feed(
  cfg: &AnyDbConfig,
  engine: &EngineCtx,
  start_ts: Tso,
) -> Option<RuntimeCdcFeed> {
  if !cfg.cdc_enabled {
    return None;
  }
  let pipeline_cfg = sys_meta_cfg(start_ts);
  if let Some(client) = engine.tikv_client() {
    return Some(RuntimeCdcFeed::from_client(client, pipeline_cfg));
  }
  // The mock accessor is compiled only with this crate's `mock` feature,
  // while `KvBackend::Mock` can appear earlier through feature unification.
  #[cfg(feature = "mock")]
  if let Some(cluster) = engine.mock_cluster() {
    return Some(RuntimeCdcFeed::from_mock(
      cluster.clone(),
      engine.keyspace.clone(),
      pipeline_cfg,
    ));
  }
  None
}

impl AnyDbInstance {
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
    self.cdc = build_feed(&self.cfg, &self.engine, ts);
    Error::Cdc(err)
  }
}
