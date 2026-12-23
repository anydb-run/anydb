//! Structured table-store errors with their PostgreSQL SQLSTATE mapping.

use core::result;
use std::{io, time::Instant};

use anydb_base::{
  ColId, Error as BaseError, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_IN_FAILED_TXN,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR, SQLSTATE_LOCK_NOT_AVAILABLE,
  SQLSTATE_SERIALIZATION_FAILURE, SQLSTATE_UNDEFINED_COLUMN, SqlDiag, TSO_LOGICAL_BIT, TimeoutBudget,
  TimeoutKind, Tso, tso_physical_ms,
};
use anydb_catalog::Error as CatalogError;
use anydb_index::Error as IndexError;
use anydb_spi_kv::KvErr;
use anydb_spi_type::DeadlineMs;
use anydb_tuple::Error as TupleError;
use hlc_clock::HlcTs;
use thiserror::Error;

/// `savepoint_does_not_exist`.
pub const SQLSTATE_UNDEFINED_SAVEPOINT: &str = "3B001";
/// `active_sql_transaction`.
pub const SQLSTATE_ACTIVE_SQL_TXN: &str = "25001";
/// `data_exception`.
pub const SQLSTATE_DATA_EXCEPTION: &str = "22000";
/// `read_only_sql_transaction`.
pub const SQLSTATE_READ_ONLY_TXN: &str = "25006";

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;

/// Failure raised by the table store or its transaction router.
///
/// The payloads stay inline by design. `size_of::<Error>()` is 40 bytes, below
/// the 96-byte threshold where a box starts paying for itself, so boxing a
/// variant would add one allocation to every error path without shrinking the
/// hot `Result` values. External layers also match `Kv`, `Base`, `Catalog` and
/// `Index` structurally (state mapping, diagnostics, retry classification), so
/// keeping the transparent variants unboxed preserves those matches.
#[derive(Debug, Error)]
pub enum Error {
  /// The storage layer failed.
  #[error(transparent)]
  Kv(#[from] KvErr),

  /// A shared base-layer failure.
  #[error(transparent)]
  Base(#[from] BaseError),

  /// Catalog metadata is inconsistent with the row.
  #[error(transparent)]
  Catalog(#[from] CatalogError),

  /// Secondary-index maintenance failed.
  #[error(transparent)]
  Index(#[from] IndexError),

  /// A Row v2 payload does not match its layout or checksum.
  #[error(transparent)]
  Tuple(#[from] TupleError),

  /// A row value cannot be interpreted under its declared column type.
  #[error("corrupt row: {0}")]
  CorruptRow(&'static str),

  /// The requested column is not part of the table.
  #[error("column {0:?} is not part of the table")]
  MissingColumn(ColId),

  /// A read or write escaped the Mode A scope boundary.
  #[error("operation crosses the org scope boundary")]
  CrossOrg,

  /// A read set or predicate changed after the snapshot.
  #[error("serialization failure: {0}")]
  Serialization(&'static str),

  /// A `NOWAIT` lock acquisition found a conflicting holder.
  #[error("lock not available: {0}")]
  LockUnavailable(&'static str),

  /// Every statement except `ROLLBACK` is rejected in this state.
  #[error("current transaction is aborted, commands ignored until end of transaction block")]
  InFailedTransaction,

  /// The transaction already committed or rolled back.
  #[error("transaction is not active")]
  NotActive,

  /// The named savepoint does not exist at the current depth.
  #[error("savepoint does not exist")]
  MissingSavepoint,

  /// The requested feature is not available in the current transaction shape.
  #[error("feature not supported: {0}")]
  Unsupported(&'static str),

  /// The table's tier policy rejects every write.
  #[error("cannot execute write on a read-only tier")]
  ReadOnlyTier,

  /// A row write was attempted before a durable write transaction id was allocated.
  #[error("write transaction id has not been allocated for this transaction")]
  MissingWriteXid,

  /// A caller attempted to assign a reserved PostgreSQL transaction id (`0..=2`).
  #[error("write transaction id {xid} is reserved")]
  ReservedWriteXid {
    /// Rejected transaction identifier.
    xid: u32,
  },

  /// A bound statement, transaction or lock deadline expired.
  #[error("{0}")]
  Timeout(TimeoutKind),
}

impl Error {
  /// PostgreSQL SQLSTATE exposed by the server layer.
  pub fn sqlstate(&self) -> &'static str {
    match self {
      Self::Kv(error) => CatalogError::Kv(error.clone()).sqlstate(),
      Self::Timeout(kind) => kind.sqlstate(),
      Self::Base(err) => err.sqlstate(),
      Self::Catalog(err) => err.sqlstate(),
      Self::Index(err) => err.sqlstate(),
      Self::Tuple(err) => err.sqlstate(),
      Self::CorruptRow(_) => SQLSTATE_DATA_EXCEPTION,
      Self::MissingColumn(_) => SQLSTATE_UNDEFINED_COLUMN,
      Self::CrossOrg => SQLSTATE_INSUFFICIENT_PRIVILEGE,
      Self::Serialization(_) => SQLSTATE_SERIALIZATION_FAILURE,
      Self::LockUnavailable(_) => SQLSTATE_LOCK_NOT_AVAILABLE,
      Self::InFailedTransaction => SQLSTATE_IN_FAILED_TXN,
      Self::NotActive => SQLSTATE_ACTIVE_SQL_TXN,
      Self::MissingSavepoint => SQLSTATE_UNDEFINED_SAVEPOINT,
      Self::Unsupported(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::ReadOnlyTier => SQLSTATE_READ_ONLY_TXN,
      Self::MissingWriteXid | Self::ReservedWriteXid { .. } => SQLSTATE_INTERNAL_ERROR,
    }
  }

  /// Protocol-neutral diagnostic carrying the exact wire fields.
  pub fn to_diag(&self) -> SqlDiag {
    match self {
      Self::Base(error) => error.to_diag(),
      Self::Catalog(error) => error.to_diag(),
      Self::Index(error) => error.to_diag(),
      _ => SqlDiag::new(self.sqlstate(), self.to_string()),
    }
  }

  /// Timeout kind carried by the wrapped KV failure, if any.
  pub fn timeout_kind(&self) -> Option<TimeoutKind> {
    match self {
      Self::Timeout(kind) => Some(*kind),
      Self::Base(BaseError::Timeout(kind)) => Some(*kind),
      Self::Kv(err) => CatalogError::Kv(err.clone()).timeout_kind(),
      Self::Catalog(err) => err.timeout_kind(),
      Self::Index(IndexError::Kv(err)) => CatalogError::Kv(err.clone()).timeout_kind(),
      Self::Index(IndexError::Catalog(err)) => err.timeout_kind(),
      _ => None,
    }
  }

  /// Whether the caller may retry the whole transaction.
  pub fn is_retryable(&self) -> bool {
    match self {
      Self::Serialization(_) => true,
      Self::Base(BaseError::Conflict | BaseError::Deadlock) => true,
      Self::Base(BaseError::Io(err))
        if matches!(
          err.kind(),
          io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
        ) =>
      {
        true
      }
      Self::Kv(err) => CatalogError::Kv(err.clone()).is_retryable(),
      Self::Catalog(err) => err.is_retryable(),
      Self::Index(IndexError::Kv(err)) => CatalogError::Kv(err.clone()).is_retryable(),
      Self::Index(IndexError::Catalog(err)) => err.is_retryable(),
      _ => false,
    }
  }
}

/// Bitmask extracting the 18-bit logical counter from a [`Tso`].
const TSO_LOGICAL_MASK: u64 = (1_u64 << TSO_LOGICAL_BIT) - 1;

/// Checks `budget` against the current instant and returns its logical deadline.
#[inline]
pub(crate) fn budget_deadline(budget: TimeoutBudget) -> Result<Option<DeadlineMs>> {
  let now = Instant::now();
  budget.check(now)?;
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

/// Projects an [`HlcTs`] into a raw 64-bit TSO watermark.
#[inline]
pub(crate) fn hlc_to_tso_u64(ts: HlcTs) -> Result<u64> {
  Tso::compose(ts.physical_ms, u64::from(ts.logical))
    .map(Tso::get)
    .map_err(Error::from)
}

/// Converts a raw 64-bit TSO watermark into an [`HlcTs`].
#[inline]
pub(crate) const fn tso_to_hlc_u64(raw: u64) -> HlcTs {
  HlcTs::new(tso_physical_ms(raw), (raw & TSO_LOGICAL_MASK) as u32)
}

/// Error returned when a transaction outcome is uncertain after a commit interruption.
#[inline]
pub(crate) fn undetermined_err() -> Error {
  Error::Kv(KvErr::Unavailable(
    "transaction outcome undetermined after commit disconnect".into(),
  ))
}
