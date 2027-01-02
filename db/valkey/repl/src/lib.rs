//! Valkey replica handshake, RDB codec and incremental replication stream.

mod error;
mod inbound;
mod inbound_parse;
mod rdb;
mod replica;
mod source;

pub use error::{Error, Result};
pub use inbound::{
  DEFAULT_ACK_INTERVAL, DEFAULT_ACK_INTERVAL_BYTES, DEFAULT_PROGRESS_TIMEOUT, EOF_MARKER_LEN,
  MAX_REPLICA_BUFFER_BYTES, MAX_REPLICA_FRAME_BYTES, MAX_REPLICA_LINE_BYTES, ReplicaAction,
  ReplicaAuth, ReplicaCfg, ReplicaClient, ReplicaState, ReplicaWrite,
};
pub use rdb::*;
pub use replica::{ReplicaApply, replica_connect, replicaof_run};
pub use source::{REPL_ID_LEN, ReplPos};
