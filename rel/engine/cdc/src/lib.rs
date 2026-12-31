//! Shared ordered CDC pipeline for every AnyDB engine keyspace.
//!
//! `anydb_cdc` turns an [`anydb_spi_kv::CdcSource`] feed into ordered
//! [`LogicalBatch`] watermark views with strict watermark ordering,
//! transaction-aligned spill buffering, `HlcTs` GC safe-point barriers, and
//! cross-core `hio_chan` change watch routing.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod error;
mod feed;
mod heap;
mod pipeline;
mod safepoint;
mod watch;

pub use anydb_base::{hlc_to_tso, tso_to_hlc};
pub use error::{Error, Result};
pub use feed::{BackgroundCdcFeed, CdcFeedSpi, RuntimeCdcFeed};
pub use heap::{HeapEntry, ResolvedHeap};
pub use pipeline::{
  CdcChange, CdcChangeBatch, CdcOrigin, CdcPipeline, DEFAULT_BATCH_MAX, DEFAULT_SPILL_CAP,
  LogicalBatch, LogicalMutation, MutationChange, OwnedMutation, PipelineCfg, ReplSinkSpi,
  ReplicaTag,
};
pub use safepoint::{
  GcBarrier, GcSafePoint, SAFE_POINT_TTL_S, SafePointRegistration, validate_keyspace_range,
};
pub use watch::{
  ChangeWatcher, DEFAULT_PENDING_BYTE_CAP, DEFAULT_PENDING_CAP, InvalidationKey, WatchEvent,
  WatchId, WatchKind, WatchPayload, WatchProducer, WatchReport, WatchRouter, WatchScope,
  WatchSourceEvent, WatchSplit, WatchWorker,
};
