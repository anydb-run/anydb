use core::result;

use anydb_mariadb_err::Error as MariaDbError;
use thiserror::Error;

/// MariaDB PSM front-end failure.
#[derive(Debug, Error)]
pub enum Error {
  /// Native MariaDB diagnostic propagated from a lower layer.
  #[error(transparent)]
  Db(#[from] MariaDbError),
  /// The statement is not a routine or trigger definition.
  #[error("statement is not a stored program definition")]
  NotStoredProgram,
  /// The construct has no lowering yet.
  #[error("MariaDB PSM front end does not support: {0}")]
  Unsupported(&'static str),
  /// A named cursor was not declared in an enclosing block.
  #[error("cursor is not declared in an enclosing block")]
  MissingCursor,
  /// A named condition was not declared in an enclosing block.
  #[error("condition is not declared in an enclosing block")]
  MissingCondition,
  /// A SQLSTATE code is not five ASCII characters.
  #[error("invalid SQLSTATE code")]
  InvalidSqlState,
}

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;
