//! Structured errors for index encoding, maintenance and vector search.

use core::result;
use std::time::Instant;

use anydb_base::{
  ColId, IndexId, SQLSTATE_DATA_EXCEPTION, SQLSTATE_INTERNAL_ERROR,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_SYNTAX_ERROR, SQLSTATE_UNIQUE_VIOLATION, SqlDiag,
  TimeoutBudget, Tso,
};
use anydb_catalog::IndexState;
use anydb_spi_kv::KvErr;
use anydb_spi_type::DeadlineMs;
use hlc_clock::HlcTs;
use thiserror::Error;

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;

/// Validates `budget` against the wall clock and returns its logical deadline.
pub(crate) fn budget_deadline(budget: TimeoutBudget) -> Result<Option<DeadlineMs>> {
  let now = Instant::now();
  budget
    .check(now)
    .map_err(|err| Error::Catalog(anydb_catalog::Error::Wire(err)))?;
  let Some(deadline) = budget.effective_deadline() else {
    return Ok(None);
  };
  let rem = deadline.saturating_duration_since(now);
  let base_ms = hio_exec::try_now_ms().unwrap_or(0);
  let delta_ms = u64::try_from(rem.as_nanos().saturating_add(999_999) / 1_000_000)
    .unwrap_or(u64::MAX)
    .max(1);
  Ok(Some(DeadlineMs::new(base_ms.saturating_add(delta_ms))))
}

/// Projects an [`HlcTs`] into its monotonic 64-bit `Tso` representation.
#[inline]
pub(crate) fn hlc_to_tso_u64(ts: HlcTs) -> Result<u64> {
  Tso::compose(ts.physical_ms, u64::from(ts.logical))
    .map(Tso::get)
    .map_err(|err| Error::Catalog(anydb_catalog::Error::Wire(err)))
}

/// Maps catalog KV errors directly onto [`Error::Kv`].
#[inline]
pub(crate) fn map_catalog_err(err: anydb_catalog::Error) -> Error {
  match err {
    anydb_catalog::Error::Kv(kv) => Error::Kv(kv),
    other => Error::Catalog(other),
  }
}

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

  /// A unique index build found two rows with the same key.
  #[error("duplicate key value violates unique constraint on index {0:?}")]
  UniqueViolation(IndexId),

  /// The catalog layer failed.
  #[error(transparent)]
  Catalog(#[from] anydb_catalog::Error),

  /// The tuple codec failed.
  #[error(transparent)]
  Tuple(#[from] anydb_tuple::Error),

  /// The expression kernel failed.
  #[error(transparent)]
  Expr(#[from] anydb_expr::Error),

  /// The storage layer failed.
  #[error(transparent)]
  Kv(#[from] KvErr),
}

impl Error {
  /// PostgreSQL SQLSTATE exposed by the server layer.
  pub fn sqlstate(&self) -> &'static str {
    match self {
      Self::InvalidSpec(_) => SQLSTATE_SYNTAX_ERROR,
      Self::PredicateType => anydb_base::SQLSTATE_DATATYPE_MISMATCH,
      Self::Catalog(error) => error.sqlstate(),
      Self::Expr(error) => error.sqlstate(),
      Self::Kv(error) => anydb_catalog::Error::Kv(error.clone()).sqlstate(),
      Self::UniqueViolation(_) => SQLSTATE_UNIQUE_VIOLATION,
      Self::InvalidVector => SQLSTATE_INVALID_PARAMETER_VALUE,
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
