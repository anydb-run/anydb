use core::result;

use anydb_oracle_err::Error as OracleError;
use thiserror::Error;

/// Oracle PL/SQL front-end failure.
#[derive(Debug, Error)]
pub enum Error {
  /// Native Oracle diagnostic propagated from a lower layer.
  #[error(transparent)]
  Db(#[from] OracleError),
  /// The scaffold does not compile the requested routine yet.
  #[error("Oracle PL/SQL front end does not implement: {0}")]
  NotImplemented(&'static str),
}

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;
