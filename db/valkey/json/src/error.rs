use core::result::Result as CoreResult;

use anydb_base::Error as BaseError;
use anydb_valkey_store::Error as StoreError;
use thiserror::Error;

/// Valkey JSON document failures.
#[derive(Debug, Error)]
pub enum Error {
  /// Engine-level validation failed.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// The Valkey store layout rejected a key or payload.
  #[error(transparent)]
  Store(#[from] StoreError),
  /// The JSON text is malformed or cannot be serialized.
  #[error("invalid json document: {0}")]
  Text(String),
}

/// Result alias for Valkey JSON operations.
pub type Result<T> = CoreResult<T, Error>;
