//! Ordered catalog CDC feeds and their projection onto worker invalidations.
//!
//! Feed polling and idle backoff live in [`anydb_cdc`], while shared
//! control-plane range definitions and invalidation projection live in
//! [`anydb_ddl`]. This module retains only the runtime's [`CdcOpen`] trait,
//! [`reopen_feed`], and [`CoreClusterRuntime`] feed constructors.

use std::rc::Rc;

use anydb_base::Tso;
pub use anydb_cdc::{BackgroundCdcFeed, CdcFeedSpi, RuntimeCdcFeed};
use anydb_cdc::{CdcChange, CdcPipeline, InvalidationKey, PipelineCfg};
pub use anydb_ddl::{coalesce_batch_invalidation_li, sys_meta_cfg};
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_type::{KeyspaceCodec, KeyspaceSlot};
use hio_sync::Notify;

use super::cluster::CoreClusterRuntime;
use crate::error::{Error, Result};

/// Static constructor of one CDC feed body over a concrete storage backend.
pub trait CdcOpen<B: KvStore>: CdcFeedSpi + Sized {
  /// Opens the feed over one resolved keyspace view.
  ///
  /// # Errors
  ///
  /// Returns a runtime error when the feed cannot be constructed.
  fn open(store: &B, keyspace: &KeyspaceCodec, cfg: PipelineCfg) -> Result<RuntimeCdcFeed<Self>>;

  /// Opens the feed with a caller-owned readiness notification.
  ///
  /// # Errors
  ///
  /// Returns a runtime error when the feed cannot be constructed.
  fn open_with_wake(
    store: &B,
    keyspace: &KeyspaceCodec,
    cfg: PipelineCfg,
    wake: Rc<Notify>,
  ) -> Result<RuntimeCdcFeed<Self>> {
    let _ = wake;
    Self::open(store, keyspace, cfg)
  }
}

impl<B: KvStore + CdcSource + Clone + 'static> CdcOpen<B> for BackgroundCdcFeed {
  fn open(store: &B, keyspace: &KeyspaceCodec, cfg: PipelineCfg) -> Result<RuntimeCdcFeed<Self>> {
    Ok(RuntimeCdcFeed::new(Self::from_source(
      store.clone(),
      keyspace.clone(),
      cfg,
    )))
  }

  fn open_with_wake(
    store: &B,
    keyspace: &KeyspaceCodec,
    cfg: PipelineCfg,
    wake: Rc<Notify>,
  ) -> Result<RuntimeCdcFeed<Self>> {
    let pipeline = CdcPipeline::new(store.clone(), keyspace.clone(), cfg);
    Ok(RuntimeCdcFeed::new(Self::from_pipeline_ready_only(
      pipeline, wake,
    )))
  }
}

/// Reopens one terminal ordered feed from its last consumed checkpoint.
///
/// # Errors
///
/// Returns the feed construction failure of the selected static body.
pub fn reopen_feed<B: KvStore, S: CdcOpen<B>>(
  label: &str,
  store: &B,
  keyspace: &KeyspaceCodec,
  cfg: PipelineCfg,
) -> Result<RuntimeCdcFeed<S>> {
  log::warn!(
    "anydb: {label} CDC feed rebuilding from checkpoint {}",
    cfg.start_ts.get()
  );
  S::open(store, keyspace, cfg)
}

impl<B: KvStore, S: CdcFeedSpi> CoreClusterRuntime<B, S> {
  /// Projects one committed catalog batch onto deduplicated invalidations.
  #[must_use]
  pub fn project_invalidation_li(change_li: &[CdcChange]) -> Vec<(InvalidationKey, Tso)> {
    let mut out = Vec::new();
    coalesce_batch_invalidation_li(change_li, &mut out);
    out
  }
}

impl<B: KvStore, S: CdcOpen<B>> CoreClusterRuntime<B, S> {
  /// Opens one CDC feed over `slot` on the active storage.
  pub(crate) fn open_cdc(&self, slot: KeyspaceSlot, cfg: PipelineCfg) -> Result<RuntimeCdcFeed<S>> {
    let backend = match slot {
      KeyspaceSlot::Sys => self.keyspace.sys(),
      KeyspaceSlot::Engine(engine) => self
        .keyspace
        .engine(engine)
        .ok_or_else(|| Error::config("CDC keyspace slot is not resolved"))?,
    };
    let keyspace = self
      .keyspace
      .codec(slot)
      .ok_or_else(|| Error::config("CDC keyspace slot is not resolved"))?;
    S::open(backend, keyspace, cfg)
  }
}
