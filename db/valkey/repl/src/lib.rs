//! Valkey 9 PSYNC2 snapshot and stream replication.
//!
//! Inbound streams decode upstream commits through the shared
//! [`anydb_engine_spi::ReplSourceSpi`] contract, while outbound streams serve
//! `PSYNC2` replicas: the coordinator answers `REPLCONF`, `PSYNC`, `SYNC`,
//! `WAIT`, `WAITAOF` and `ROLE`, the RDB encoder streams a consistent MVCC
//! snapshot in bounded v10/v11 chunks, and the CDC projector turns ordered
//! `anydb_cdc` batches into canonical RESP write frames. Replay rows stay in
//! the Valkey keyspace.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod backlog;
mod barrier;
mod error;
mod outbound;
mod psync;
mod rdb;
mod replid;
mod sink;
mod source;

pub use backlog::{DEFAULT_BACKLOG_BYTES, ReplBacklog};
pub use barrier::{BarrierState, SnapshotBarrier};
pub use error::{Error, Result};
pub use outbound::{OutboundCfg, ValkeyCdcEncoder};
pub use psync::{
  MAX_REPL_ARG_BYTES, OutboundRepl, ReplCfg, ReplReply, ReplScope, ReplSession, Replica, ResyncPlan,
};
pub use rdb::{
  Crc64, DEFAULT_RDB_CHUNK_BYTES, HashField, RDB_CHECKSUM_LEN, RDB_MAGIC_LEN, RDB_OPCODE_AUX,
  RDB_OPCODE_EOF, RDB_OPCODE_EXPIRETIME_MS, RDB_OPCODE_RESIZEDB, RDB_OPCODE_SELECTDB,
  RDB_TYPE_HASH, RDB_TYPE_HASH_2, RDB_TYPE_LIST, RDB_TYPE_SET, RDB_TYPE_STREAM_LISTPACKS_2,
  RDB_TYPE_STREAM_LISTPACKS_3, RDB_TYPE_STRING, RDB_TYPE_ZSET_2, RdbCfg, RdbStreamer, RdbVersion,
  RdbWriter, SnapshotCursor, SnapshotEntry, SnapshotList, SnapshotValue, StreamConsumer,
  StreamGroup, StreamId, StreamListpack, StreamPending, StreamRecord, ZSetItem, crc64,
  encode_snapshot,
};
pub use replid::{REPL_ID_ENTROPY_LEN, ReplIdentity, is_repl_id};
pub use sink::{RespFrameBytes, ValkeyReplSink};
pub use source::{
  REPL_ID_LEN, ReplPos, ValkeyReplSource, peer_of, pipeline_cfg, replay_key, source_tag,
};
