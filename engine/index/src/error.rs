//! Structured errors for index encoding, maintenance and vector search.

use core::result;

use anydb_base::{
  ColId, IndexId, SQLSTATE_DATA_EXCEPTION, SQLSTATE_INTERNAL_ERROR,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_SERIALIZATION_FAILURE, SQLSTATE_SYNTAX_ERROR,
  SQLSTATE_UNIQUE_VIOLATION, SqlDiag,
};
use anydb_catalog::IndexState;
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
  BadExprRaw,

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

  /// A graph node already names a different row handle.
  #[error("vector index node id collides with another handle mapping")]
  NodeCollision,

  /// Every probe candidate of one common handle was already claimed.
  ///
  /// Unlike [`Self::NodeCollision`] this failure is recoverable: the occupied
  /// candidates were claimed by other rows, so a later retry after those rows
  /// are repaired or moved can still succeed.
  #[error("vector index node probe space exhausted after {probe_n} attempts")]
  NodeProbeExhausted {
    /// Number of probe candidates that were tried.
    probe_n: u64,
  },

  /// A unique index build found two rows with the same key.
  #[error("duplicate key value violates unique constraint on index {0:?}")]
  UniqueViolation(IndexId),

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
      Self::PredicateType => anydb_base::SQLSTATE_DATATYPE_MISMATCH,
      Self::Catalog(error) => error.sqlstate(),
      Self::Expr(error) => error.sqlstate(),
      Self::Kv(error) => error.sqlstate(),
      Self::UniqueViolation(_) => SQLSTATE_UNIQUE_VIOLATION,
      Self::InvalidVector => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::NodeProbeExhausted { .. } => SQLSTATE_SERIALIZATION_FAILURE,
      Self::Tuple(_) | Self::CorruptEntry(_) => SQLSTATE_DATA_EXCEPTION,
      Self::InvalidState { .. } | Self::IdOverflow | Self::NodeCollision => SQLSTATE_INTERNAL_ERROR,
      Self::MissingColumn(_) => anydb_base::SQLSTATE_UNDEFINED_COLUMN,
      Self::BadExprRaw => SQLSTATE_DATA_EXCEPTION,
    }
  }

  /// Protocol-neutral diagnostic carrying the exact wire fields.
  pub fn to_diag(&self) -> SqlDiag {
    match self {
      Self::Catalog(error) => error.to_diag(),
      _ => SqlDiag::new(self.sqlstate(), self.to_string()),
    }
  }
}
