use core::result;

use anydb_mariadb_err::Error as MariaDbError;
use anydb_sql_ir::Error as IrError;
use thiserror::Error;

/// MariaDB parser failure.
#[derive(Debug, Error)]
pub enum ParseError {
  /// Shared IR failure reported through the native MariaDB diagnostic.
  #[error(transparent)]
  Db(#[from] MariaDbError),
  /// The statement is valid but this front end does not implement it yet.
  #[error("MariaDB front end does not implement: {0}")]
  NotImplemented(String),
}

impl From<IrError> for ParseError {
  fn from(err: IrError) -> Self {
    match err {
      IrError::Unsupported(feature) => Self::NotImplemented(feature.into_owned()),
      other => Self::Db(diagnose(&other)),
    }
  }
}

/// Maps one shared IR failure onto a native MariaDB diagnostic.
fn diagnose(err: &IrError) -> MariaDbError {
  match err {
    IrError::EmptyInput => MariaDbError::Native {
      code: "42000",
      vendor_errno: 1065,
      message: "Query was empty",
    },
    _ => MariaDbError::Native {
      code: "42000",
      vendor_errno: 1064,
      message: "You have an error in your SQL syntax",
    },
  }
}

/// Result alias carrying [`enum@ParseError`].
pub type Result<T> = result::Result<T, ParseError>;
