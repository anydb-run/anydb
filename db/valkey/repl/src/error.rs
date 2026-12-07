use core::result::Result as CoreResult;
use std::io::Error as IoError;

use anydb_base::Error as BaseError;
use anydb_valkey_proto::Error as RespError;
use anydb_valkey_store::Error as StoreError;
use thiserror::Error;

/// Valkey replication stream failures.
#[derive(Debug, Error)]
pub enum Error {
  /// Engine-level validation failed.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// RESP frame encoding rejected an outbound batch.
  #[error(transparent)]
  Resp(#[from] RespError),
  /// A Valkey store row could not be decoded.
  #[error(transparent)]
  Store(#[from] StoreError),
  /// The replication identifier is not 40 hexadecimal bytes.
  #[error("invalid valkey replication id")]
  ReplId,
  /// The operating system entropy source rejected a read.
  #[error("operating system entropy source failed")]
  Entropy(#[source] IoError),
  /// The replication byte offset overflowed its 64-bit counter.
  #[error("replication offset overflow")]
  OffsetOverflow,
  /// The replication backlog configuration is invalid.
  #[error("invalid replication backlog configuration")]
  Backlog,
  /// A replication command cannot be parsed.
  #[error("invalid replication protocol input: {0}")]
  Protocol(&'static str),
  /// An inline container body is truncated or internally inconsistent.
  #[error("corrupt valkey replication payload")]
  Corrupt,
  /// A replication request belongs to another tenant or database.
  #[error("replication scope does not match this keyspace")]
  Scope,
  /// A snapshot barrier transition is illegal.
  #[error("invalid snapshot barrier state: {0}")]
  Barrier(&'static str),
  /// An RDB record cannot be encoded.
  #[error("RDB encoding failed: {0}")]
  Rdb(&'static str),
  /// The caller cancelled a streaming operation.
  #[error("replication operation cancelled")]
  Canceled,
  /// A timeout budget expired before the operation finished.
  #[error("replication operation timed out")]
  Timeout,
  /// The replica link could not be established or maintained.
  #[error("valkey replica link failed: {0}")]
  Link(&'static str),
  /// An AOF frame or record is malformed.
  #[error("invalid AOF payload: {0}")]
  Aof(&'static str),
}

/// Result alias for Valkey replication operations.
pub type Result<T> = CoreResult<T, Error>;
