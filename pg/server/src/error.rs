//! Errors raised by the PostgreSQL session state machine.
//!
//! The transport and protocol layers already own their diagnostics, so they
//! enter through `#[error(transparent)]`. Server-local failures carry a stable
//! message and map to a PostgreSQL SQLSTATE where the client can observe them.

use core::result::Result as StdResult;

use anydb_base::{
  PgDiag,
  pg_err::{
    SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION, SQLSTATE_INVALID_PASSWORD,
    SQLSTATE_PROTOCOL_VIOLATION,
  },
};
use anydb_pg_net::Error as NetError;
use anydb_pg_proto::{ProtoError, ScramError};

/// Result alias used throughout the crate.
pub type Result<T> = StdResult<T, Error>;

/// Failure while negotiating or serving one PostgreSQL session.
#[derive(Debug, thiserror::Error)]
pub enum Error {
  /// Network transport failure.
  #[error(transparent)]
  Net(#[from] NetError),
  /// Wire protocol codec failure.
  #[error(transparent)]
  Proto(#[from] ProtoError),
  /// SCRAM handshake failure.
  #[error(transparent)]
  Scram(#[from] ScramError),
  /// Buffer helper failure.
  #[error(transparent)]
  Buf(#[from] hio_buf::BufError),
  /// Transport driver failure below the protocol frame layer.
  #[error(transparent)]
  Io(#[from] hio::IoError),
  /// The peer violated the startup contract.
  #[error("{0}")]
  Startup(&'static str),
  /// The login request cannot be authorized.
  #[error("{0}")]
  Login(&'static str),
  /// The session state machine reached an inconsistent state.
  #[error("{0}")]
  State(&'static str),
}

impl Error {
  /// Maps a server-local failure to a wire diagnostic.
  ///
  /// Transport and codec errors keep their own SQLSTATE so a client sees the
  /// same class PostgreSQL reports for the same condition.
  #[must_use]
  pub fn diag(&self) -> PgDiag {
    match self {
      Self::Net(err) => PgDiag::new(SQLSTATE_PROTOCOL_VIOLATION, err.to_string()),
      Self::Proto(err) => PgDiag::new(err.sqlstate(), err.to_string()),
      Self::Scram(_) => PgDiag::new(SQLSTATE_INVALID_PASSWORD, "password authentication failed"),
      Self::Buf(err) => PgDiag::new(SQLSTATE_PROTOCOL_VIOLATION, err.to_string()),
      Self::Io(err) => PgDiag::new(SQLSTATE_PROTOCOL_VIOLATION, err.to_string()),
      Self::Startup(message) | Self::Login(message) | Self::State(message) => {
        let code = if matches!(self, Self::Startup(_) | Self::Login(_)) {
          SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION
        } else {
          SQLSTATE_PROTOCOL_VIOLATION
        };
        PgDiag::new(code, *message)
      }
    }
  }
}
