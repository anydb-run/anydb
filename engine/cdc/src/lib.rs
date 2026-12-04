//! Shared ordered CDC pipeline for every AnyDB engine keyspace.
//!
//! `anydb_cdc` turns a TiKV 9 `EventFeedV2` subscription into the
//! protocol-agnostic `anydb_engine_spi::LogicalBatch` contract. One
//! [`CdcPipeline`] multiplexes the feed over the shared
//! [`anydb_kv::TiKvTransport`] of a [`anydb_kv::KeyspaceHandle`], so `_sys`,
//! `_pg`, `_mariadb`, `_oracle` and `_valkey` reuse one HTTP/2 channel and one
//! PD client.
//!
//! Three concerns stay in this crate:
//! - strict `ResolvedTs` ordering with a bounded spill buffer and the
//!   `OldValueCache` point-lookup fallback owned by the TiKV client;
//! - PD `ServiceSafePointV2` registration under the stable
//!   `anydb_ks{id}_{engine}_slot_{slot}` identifier;
//! - `txn_source` anti-loop filtering (`1..=15`) plus cross-core key/prefix
//!   change hooks built from `hio_mesh` primitives.
//!
//! ```ignore
//! use anydb_base::{EngineKind, Tso};
//! use anydb_cdc::{CdcPipeline, PipelineCfg};
//!
//! let mut pipeline = CdcPipeline::from_handle(
//!   &handle,
//!   PipelineCfg::new(EngineKind::Pg, Tso::ZERO),
//! );
//! let batch = pipeline.poll().await?;
//! batch.logical(|logical| sink.encode_batch(&logical, &abort));
//! ```

#![cfg_attr(docsrs, feature(doc_cfg))]

mod error;
mod heap;
mod pipeline;
mod safepoint;
mod watch;

/// TiCDC protocol version negotiated by the shared `EventFeedV2` stream.
pub const TICDC_VERSION: &str = anydb_kv::TICDC_VERSION;

pub use anydb_kv::OldValueCache;
pub use error::{Error, Result};
pub use heap::{HeapEntry, ResolvedHeap};
pub use pipeline::{
  CdcChange, CdcChangeBatch, CdcPipeline, DEFAULT_BATCH_MAX, DEFAULT_SPILL_CAP, PipelineCfg,
  origin_of,
};
pub use safepoint::{SAFE_POINT_TTL_S, SafePointRegistration, service_id, service_id_wide};
pub use watch::{
  ChangeWatcher, WatchEvent, WatchId, WatchKind, WatchReport, WatchScope, WatchSourceEvent,
};
