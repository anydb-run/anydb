use core::result::Result as CoreResult;

use anydb_base::Error as BaseError;
use anydb_oracle_err::Error as OracleError;
use thiserror::Error;

/// Oracle TNS framing failure.
#[derive(Debug, Error)]
pub enum Error {
  /// Engine-level validation failed.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// Native Oracle diagnostic propagated from a lower layer.
  #[error(transparent)]
  Oracle(#[from] OracleError),
  /// The buffer cannot hold a complete packet header.
  #[error("TNS packet header truncated: got {0} bytes")]
  ShortHeader(usize),
  /// The declared packet length cannot cover the header itself.
  #[error("TNS packet length {0} is shorter than the header")]
  BadLength(u16),
  /// The declared payload is longer than the supplied buffer.
  #[error("TNS packet truncated: need {need} bytes, got {got}")]
  TruncatedPacket {
    /// Total packet length implied by the header.
    need: usize,
    /// Bytes actually available.
    got: usize,
  },
}

impl From<Error> for BaseError {
  fn from(err: Error) -> Self {
    match err {
      Error::Base(err) => err,
      Error::Oracle(err) => match err {
        OracleError::Base(err) => err,
        OracleError::Native { message, .. } => Self::Protocol(message),
      },
      Error::ShortHeader(_) | Error::BadLength(_) | Error::TruncatedPacket { .. } => {
        Self::Protocol("TNS: bad packet")
      }
    }
  }
}

/// Result alias for TNS framing operations.
pub type Result<T> = CoreResult<T, Error>;
