use core::result;

use anydb_oracle_err::Error as OracleError;
use anydb_sql_ir::Error as IrError;
use thiserror::Error;

/// Oracle parser failure.
#[derive(Debug, Error)]
pub enum ParseError {
  /// Shared Oracle diagnostic propagated from a lower layer.
  #[error(transparent)]
  Db(#[from] OracleError),
  /// The statement is valid but this front end does not implement it yet.
  #[error("Oracle front end does not implement: {0}")]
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

/// Maps one shared IR failure onto a native Oracle diagnostic.
fn diagnose(err: &IrError) -> OracleError {
  match err {
    IrError::EmptyInput => OracleError::Native {
      code: "ORA-00900",
      vendor_errno: 900,
      message: "invalid SQL statement",
    },
    IrError::DepthLimitExceeded => OracleError::Native {
      code: "ORA-00036",
      vendor_errno: 36,
      message: "maximum number of recursive SQL levels exceeded",
    },
    _ => OracleError::Native {
      code: "ORA-00933",
      vendor_errno: 933,
      message: "SQL command not properly ended",
    },
  }
}

/// Result alias carrying [`enum@ParseError`].
pub type Result<T> = result::Result<T, ParseError>;
