use core::result;

use anydb_mariadb_err::Error as MariaDbError;
use thiserror::Error;

/// MariaDB system-view resolution failure.
#[derive(Debug, Error)]
pub enum Error {
  /// Native MariaDB diagnostic propagated from a lower layer.
  #[error(transparent)]
  Db(#[from] MariaDbError),
  /// The requested name is outside the synthesized catalogue.
  #[error("unknown MariaDB system view: {0}")]
  UnknownView(String),
}

impl Error {
  /// Lifts a native MariaDB diagnostic into a catalog failure.
  #[must_use]
  pub fn native(err: MariaDbError) -> Self {
    Self::Db(err)
  }
}

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;
