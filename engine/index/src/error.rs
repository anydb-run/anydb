//! Structured errors for index encoding, maintenance and vector search.

use core::result;

use anydb_base::{
  ColId, SQLSTATE_DATA_EXCEPTION, SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_INTERNAL_ERROR,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_IO_ERROR, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
  SQLSTATE_PROTOCOL_VIOLATION, SQLSTATE_QUERY_CANCELED, SQLSTATE_SERIALIZATION_FAILURE,
  SQLSTATE_SYNTAX_ERROR, SqlDiag,
};
use anydb_catalog::IndexState;
use anydb_flow::FlowError;
use anydb_grpc::GrpcError;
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
      Self::Kv(error) => kv_sqlstate(error),
      Self::InvalidVector => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::Tuple(_) | Self::CorruptEntry(_) => SQLSTATE_DATA_EXCEPTION,
      Self::InvalidState { .. } | Self::IdOverflow => SQLSTATE_INTERNAL_ERROR,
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

/// Maps one storage failure onto its PostgreSQL SQLSTATE.
fn kv_sqlstate(error: &KvError) -> &'static str {
  match error {
    KvError::Timeout(kind) => kind.sqlstate(),
    KvError::Conflict | KvError::KeyLocked(_) => SQLSTATE_SERIALIZATION_FAILURE,
    KvError::Deadlock => SQLSTATE_DEADLOCK_DETECTED,
    KvError::Base(error) => error.sqlstate(),
    KvError::Grpc(GrpcError::Timeout(kind)) => kind.sqlstate(),
    KvError::Grpc(_) => SQLSTATE_PROTOCOL_VIOLATION,
    KvError::Flow(error) => flow_sqlstate(error),
    KvError::Tuple(_) => SQLSTATE_DATA_EXCEPTION,
    KvError::UnsafeDestroyRejected(_) => anydb_base::SQLSTATE_FEATURE_NOT_SUPPORTED,
    _ => SQLSTATE_DATA_EXCEPTION,
  }
}

/// Maps one flow-control failure onto its PostgreSQL SQLSTATE.
fn flow_sqlstate(error: &FlowError) -> &'static str {
  match error {
    FlowError::Timeout(kind) => kind.sqlstate(),
    FlowError::Canceled => SQLSTATE_QUERY_CANCELED,
    FlowError::Closed => SQLSTATE_PROTOCOL_VIOLATION,
    FlowError::RetryExhausted => SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    FlowError::Fatal(_) => SQLSTATE_INTERNAL_ERROR,
    FlowError::Base(error) => error.sqlstate(),
    FlowError::Io(_) => SQLSTATE_IO_ERROR,
  }
}
