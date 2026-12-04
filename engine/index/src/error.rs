//! Structured errors for index encoding, maintenance and vector search.

use core::result;

use anydb_base::{
  ColId, PgDiag, SQLSTATE_DEADLOCK_DETECTED,
  pg_err::{
    SQLSTATE_DATA_EXCEPTION, SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_INTERNAL_ERROR,
    SQLSTATE_SYNTAX_ERROR,
  },
};
use anydb_catalog::IndexState;
use anydb_kv::KvError;
use thiserror::Error;

/// Result alias carrying [`Error`].
pub type Result<T> = result::Result<T, Error>;

/// Failure raised by the index layer.
#[derive(Debug, Error)]
pub enum Error {
  /// A row does not carry a column the index references.
  #[error("row is missing column {0:?}")]
  MissingColumn(ColId),

  /// A partial predicate did not evaluate to a boolean.
  #[error("partial-index predicate is not boolean")]
  PredicateType,

  /// The specification cannot be maintained.
  #[error("invalid index specification: {0}")]
  InvalidSpec(&'static str),

  /// A stored index entry does not match its declared layout.
  #[error("corrupt index entry: {0}")]
  CorruptEntry(&'static str),

  /// Serialized expression bytes are malformed.
  #[error("malformed serialized expression")]
  BadExprBytes,

  /// A vector contains a non-finite element or mismatched dimensions.
  #[error("invalid vector payload")]
  InvalidVector,

  /// A lifecycle state does not permit the requested operation.
  #[error("index state {state:?} does not permit the operation")]
  InvalidState {
    /// Observed state.
    state: IndexState,
  },

  /// An identifier does not fit its declared width.
  #[error("identifier does not fit the declared width")]
  IdOverflow,

  /// The catalog layer failed.
  #[error(transparent)]
  Catalog(#[from] anydb_catalog::Error),

  /// The TiKV tuple codec failed.
  #[error(transparent)]
  Tuple(#[from] anydb_tuple::Error),

  /// The expression kernel failed.
  #[error(transparent)]
  Expr(#[from] anydb_expr::Error),

  /// The storage layer failed.
  #[error(transparent)]
  Kv(#[from] anydb_kv::KvError),
}

impl Error {
  /// PostgreSQL SQLSTATE exposed by the server layer.
  pub fn sqlstate(&self) -> &'static str {
    match self {
      Self::InvalidSpec(_) => SQLSTATE_SYNTAX_ERROR,
      Self::PredicateType => SQLSTATE_DATATYPE_MISMATCH,
      Self::Catalog(error) => error.sqlstate(),
      Self::Kv(KvError::Timeout(kind)) => kind.sqlstate(),
      Self::Kv(KvError::Deadlock) => SQLSTATE_DEADLOCK_DETECTED,
      Self::Kv(_) | Self::Tuple(_) | Self::Expr(_) => SQLSTATE_DATA_EXCEPTION,
      _ => SQLSTATE_INTERNAL_ERROR,
    }
  }

  /// PostgreSQL v3 diagnostic carrying the exact wire fields.
  pub fn to_pg_diag(&self) -> PgDiag {
    match self {
      Self::Catalog(error) => error.to_pg_diag(),
      _ => PgDiag::new(self.sqlstate(), self.to_string()),
    }
  }
}
