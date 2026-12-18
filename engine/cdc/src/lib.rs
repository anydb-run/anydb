//! Shared ordered CDC pipeline for every AnyDB engine keyspace.
//!
//! `anydb_cdc` turns a TiKV 9 `EventFeedV2` subscription into the
//! protocol-agnostic `anydb_engine_spi::LogicalBatch` contract. One
//! [`CdcPipeline`] multiplexes the feed over the shared
//! [`anydb_kv::TiKvTransport`] of a [`anydb_kv::TiKvClient`], so `_sys`,
//! `_pg`, `_mariadb`, `_oracle` and `_valkey` reuse one HTTP/2 channel and one
//! PD client.
//!
//! Three concerns stay in this crate:
//! - strict `ResolvedTs` ordering with a transaction-aligned spill buffer and
//!   the `OldValueCache` point-lookup fallback owned by the TiKV client;
//! - PD 9 GC barrier registration under a keyspace, slot and node-namespaced
//!   `anydb_ks{id}_{slot}_node_{nonce}_slot_{slot}` identifier, installed with
//!   one atomic `set_gc_barrier` request;
//! - `txn_source` anti-loop filtering (`1..=15`) plus cross-core key/prefix
//!   change hooks built from owned `hio::chan` rings whose worker endpoints
//!   accept several concurrent waiters on one core.
//!
//! ```ignore
//! use anydb_base::{EngineKind, TimeoutBudget, Tso};
//! use anydb_cdc::{CdcPipeline, PipelineCfg};
//!
//! let mut pipeline = CdcPipeline::from_client(
//!   &client,
//!   PipelineCfg::new(EngineKind::Pg, Tso::ZERO),
//! );
//! let emitted = pipeline.emit(&mut sink, TimeoutBudget::empty()).await?;
//! ```

#![cfg_attr(docsrs, feature(doc_cfg))]

mod error;
mod heap;
mod inbound;
mod pipeline;
mod safepoint;
mod watch;

pub use error::{Error, Result};
pub use heap::{HeapEntry, ResolvedHeap};
pub use inbound::{
  CdcMutation, InboundChange, InboundGroup, to_kv_mutation_li, validate_inbound_batch,
  validate_inbound_group,
};
pub use pipeline::{
  CdcChange, CdcChangeBatch, CdcPipeline, DEFAULT_BATCH_MAX, DEFAULT_SPILL_CAP, PipelineCfg,
};
pub use safepoint::{SAFE_POINT_TTL_S, SafePointLease, SafePointRegistration, service_id_wide};
pub use watch::{
  ChangeWatcher, DEFAULT_PENDING_CAP, InvalidationKey, WatchEvent, WatchId, WatchKind,
  WatchPayload, WatchReport, WatchRouter, WatchScope, WatchSourceEvent, WatchSplit, WatchWorker,
};
