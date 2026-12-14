//! MariaDB 13 binlog v4 and GTID replication.
//!
//! Inbound streams decode upstream commits into the shared
//! [`anydb_engine_spi::ReplSourceSpi`] contract, while outbound streams encode
//! ordered [`anydb_cdc`] batches through [`anydb_engine_spi::ReplSinkSpi`]. The
//! engine keyspace is isolated by [`anydb_cdc::PipelineCfg`].

#![cfg_attr(docsrs, feature(doc_cfg))]

mod binlog;
mod client;
mod error;
mod sink;
mod source;

pub use binlog::{
  BinlogPosition, FILE_HEAD_POS, FILE_PREFIX, encode_event_li, encode_head, event_type_name,
  file_name, head_event_li, parse_file_no,
};
pub use client::{
  BinlogClient, MASTER_INFO_QUERY_LI, MariaDbCodec, MasterInfo, ReplCfg, ReplPacketIo,
  SET_CHECKSUM_SQL, START_POS, gtid_from_event, gtid_of_event, master_fatal_errno, setup,
};
pub use error::{
  ER_MASTER_FATAL_ERROR_READING_BINLOG, Error, Result, gtid_of, gtid_of_with_server_id,
};
pub use sink::{BinlogFrame, MariaDbReplSink};
pub use source::{Gtid, MariaDbReplSource, peer_of, pipeline_cfg, source_tag};
