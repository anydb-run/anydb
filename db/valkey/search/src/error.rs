use core::result::Result as CoreResult;

use anydb_base::Error as BaseError;
use anydb_fts::Error as FtsError;
use anydb_fts_core::TsError;
use thiserror::Error;

/// Valkey Search configuration and index failures.
#[derive(Debug, Error)]
pub enum Error {
  /// Engine-level validation failed.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// The shared GIN engine rejected the index identity.
  #[error(transparent)]
  Fts(#[from] FtsError),
  /// The multilingual tokenizer rejected a document or query.
  #[error(transparent)]
  Ts(#[from] TsError),
  /// The index name is empty or carries a reserved prefix.
  #[error("invalid valkey search index name")]
  InvalidName,
}

/// Result alias for Valkey Search operations.
pub type Result<T> = CoreResult<T, Error>;
