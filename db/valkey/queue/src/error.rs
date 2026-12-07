use core::result::Result as CoreResult;

use anydb_base::Error as BaseError;
use anydb_fory::Error as ForyError;
use anydb_valkey_store::Error as StoreError;
use thiserror::Error;

/// Valkey queue chunk and wake-router failures.
#[derive(Debug, Error)]
pub enum Error {
  /// Engine-level validation failed.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// The chunk frame codec rejected a payload.
  #[error(transparent)]
  Fory(#[from] ForyError),
  /// The Valkey store layout rejected a key.
  #[error(transparent)]
  Store(#[from] StoreError),
  /// The chunk payload is shorter than its declared header.
  #[error("corrupt valkey queue chunk")]
  CorruptChunk,
  /// One chunk exceeds the configured element ceiling.
  #[error("valkey queue chunk exceeds the element limit")]
  ChunkLimit,
}

/// Result alias for Valkey queue operations.
pub type Result<T> = CoreResult<T, Error>;
