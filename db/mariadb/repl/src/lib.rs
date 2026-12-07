//! MariaDB 13 binlog v4 and GTID replication.
//!
//! Inbound streams decode upstream commits into the shared
//! [`anydb_engine_spi::ReplSourceSpi`] contract, while outbound streams encode
//! ordered [`anydb_cdc`] batches through [`anydb_engine_spi::ReplSinkSpi`]. The
//! engine keyspace is isolated by [`anydb_cdc::PipelineCfg`].

#![cfg_attr(docsrs, feature(doc_cfg))]

mod error;
mod sink;
mod source;

pub use error::{Error, Result, gtid_of};
pub use sink::{BinlogFrame, MariaDbReplSink};
pub use source::{Gtid, MariaDbReplSource, peer_of, pipeline_cfg, source_tag};
