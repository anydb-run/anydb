use core::result;

use anydb_mariadb_err::Error as MariaDbError;
use thiserror::Error;

/// MariaDB PSM front-end failure.
#[derive(Debug, Error)]
pub enum Error {
  /// Native MariaDB diagnostic propagated from a lower layer.
  #[error(transparent)]
  Db(#[from] MariaDbError),
  /// The scaffold does not compile the requested routine yet.
  #[error("MariaDB PSM front end does not implement: {0}")]
  NotImplemented(&'static str),
}

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;
