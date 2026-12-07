use core::result::Result as CoreResult;

use anydb_base::Error as BaseError;
use anydb_valkey_proto::Error as RespError;
use thiserror::Error;

/// Valkey server wiring failures.
#[derive(Debug, Error)]
pub enum Error {
  /// Engine-level validation failed.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// RESP framing rejected a client frame.
  #[error(transparent)]
  Resp(#[from] RespError),
  /// The listener received a login for another engine.
  #[error("valkey listener received a foreign engine login")]
  ForeignEngine,
  /// The transport is not served by the Valkey listener yet.
  #[error("valkey UDS transport lands with the session wave")]
  Uds,
  /// Idle resumption is not wired before the session wave.
  #[error("valkey idle resumption lands with the session wave")]
  Resume,
}

/// Result alias for Valkey server operations.
pub type Result<T> = CoreResult<T, Error>;

impl From<Error> for BaseError {
  fn from(err: Error) -> Self {
    match err {
      Error::Base(err) => err,
      Error::Resp(err) => err.into(),
      Error::ForeignEngine => Self::Protocol("valkey listener received a foreign engine login"),
      Error::Uds => Self::Unsupported("valkey UDS transport lands with the session wave"),
      Error::Resume => Self::Unsupported("valkey idle resumption lands with the session wave"),
    }
  }
}
