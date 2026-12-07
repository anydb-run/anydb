use core::result::Result as CoreResult;

use anydb_base::Error as BaseError;
use anydb_fory::Error as ForyError;
use anydb_kv::KvError;
use thiserror::Error;

/// Valkey store layout and codec failures.
#[derive(Debug, Error)]
pub enum Error {
  /// Engine-level validation failed.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// The binary frame codec rejected a metadata payload.
  #[error(transparent)]
  Fory(#[from] ForyError),
  /// The TiKV keyspace codec rejected a physical key.
  #[error(transparent)]
  Kv(#[from] KvError),
  /// The metadata payload is shorter than its fixed header.
  #[error("corrupt valkey metadata payload")]
  CorruptMeta,
  /// The container type tag is unknown.
  #[error("unknown valkey container type tag: {0}")]
  TypeTag(u8),
  /// The sub-key tag is unknown.
  #[error("unknown valkey sub-key tag: {0:#04x}")]
  SubTag(u8),
}

/// Result alias for Valkey store operations.
pub type Result<T> = CoreResult<T, Error>;
