//! Valkey 9 PSYNC2 and AOF replication.
//!
//! Inbound streams decode upstream commits through the shared
//! [`anydb_engine_spi::ReplSourceSpi`] contract, while outbound streams encode
//! ordered [`anydb_cdc`] batches for PSYNC2 subscribers through
//! [`anydb_engine_spi::ReplSinkSpi`]. Replay rows stay in the Valkey keyspace.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod error;
mod sink;
mod source;

pub use error::{Error, Result};
pub use sink::{RespFrameBytes, ValkeyReplSink};
pub use source::{
  REPL_ID_LEN, ReplPos, ValkeyReplSource, peer_of, pipeline_cfg, replay_key, source_tag,
};
