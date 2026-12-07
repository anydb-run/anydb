use core::result;

use anydb_mariadb_err::Error as MariaDbError;
use thiserror::Error;

/// MariaDB server-side failure.
#[derive(Debug, Error)]
pub enum Error {
  /// Native MariaDB diagnostic propagated from a lower layer.
  #[error(transparent)]
  Db(#[from] MariaDbError),
  /// The requested session feature is not wired yet.
  #[error("MariaDB server is not wired yet: {0}")]
  NotImplemented(&'static str),
}

impl Error {
  /// Native MariaDB diagnostic carried by this failure, when present.
  #[must_use]
  pub fn native(&self) -> Option<&MariaDbError> {
    match self {
      Self::Db(err) => Some(err),
      Self::NotImplemented(_) => None,
    }
  }
}

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;
