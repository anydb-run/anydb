use core::result::Result as CoreResult;

use anydb_base::Error as BaseError;
use anydb_oracle_err::Error as OracleError;
use anydb_oracle_proto::Error as ProtoError;
use thiserror::Error;

/// Oracle replication stream failure.
#[derive(Debug, Error)]
pub enum Error {
  /// Engine-level validation failed.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// Native Oracle diagnostic propagated from a lower layer.
  #[error(transparent)]
  Oracle(#[from] OracleError),
  /// TNS framing rejected an outbound batch.
  #[error(transparent)]
  Proto(#[from] ProtoError),
}

/// Result alias for Oracle replication operations.
pub type Result<T> = CoreResult<T, Error>;
