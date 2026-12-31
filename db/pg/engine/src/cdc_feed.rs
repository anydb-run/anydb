//! Engine-local ordered CDC feed, invalidation projection, and GC advancement.
//!
//! Delegates the feed poller to [`anydb_cdc`] and control-plane range/GC logic
//! to [`anydb_ddl`], keeping only the thin [`CdcOpen`] constructor.

use std::rc::Rc;

pub use anydb_cdc::{BackgroundCdcFeed, CdcFeedSpi, RuntimeCdcFeed};
use anydb_cdc::{CdcPipeline, PipelineCfg};
pub use anydb_ddl::{
  advance_gc, append_global_name_route_ranges, coalesce_batch_invalidation_li, sys_control_cfg,
  sys_meta_cfg, sys_meta_range,
};
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_type::KeyspaceCodec;
use hio_sync::Notify;

use crate::error::Result;

/// Static constructor of one CDC feed body over a concrete storage backend.
pub trait CdcOpen<B: KvStore>: CdcFeedSpi + Sized {
  /// Opens the feed over one resolved keyspace view.
  fn open(store: &B, keyspace: &KeyspaceCodec, cfg: PipelineCfg) -> Result<RuntimeCdcFeed<Self>>;

  /// Opens a listener that requests one current source batch per poll.
  fn open_on_demand(
    store: &B,
    keyspace: &KeyspaceCodec,
    cfg: PipelineCfg,
  ) -> Result<RuntimeCdcFeed<Self>> {
    Self::open(store, keyspace, cfg)
  }

  /// Opens the feed with a caller-owned readiness notification.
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

  fn open_on_demand(
    store: &B,
    keyspace: &KeyspaceCodec,
    cfg: PipelineCfg,
  ) -> Result<RuntimeCdcFeed<Self>> {
    let pipeline = CdcPipeline::new(store.clone(), keyspace.clone(), cfg);
    Ok(RuntimeCdcFeed::new(Self::on_demand(pipeline)))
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
