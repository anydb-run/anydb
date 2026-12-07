use core::result::Result as CoreResult;

use anydb_base::Error as BaseError;
use anydb_valkey_proto::Error as RespError;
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
  /// The replication identifier is not 40 hexadecimal bytes.
  #[error("invalid valkey replication id")]
  ReplId,
}

/// Result alias for Valkey replication operations.
pub type Result<T> = CoreResult<T, Error>;
