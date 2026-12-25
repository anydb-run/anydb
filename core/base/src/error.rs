//! Structured errors and standard ISO SQLSTATE mapping shared by every layer.

use core::result;
use std::io;

use anydb_spi_kv::KvErr;
use thiserror::Error;

use crate::{
  diag::SqlDiag,
  sqlstate::{
    SQLSTATE_ACTIVE_SQL_TXN, SQLSTATE_DATA_EXCEPTION, SQLSTATE_DATATYPE_MISMATCH,
    SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_DIVISION_BY_ZERO, SQLSTATE_DUPLICATE_TABLE,
    SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_IN_FAILED_TXN, SQLSTATE_INSUFFICIENT_PRIVILEGE,
    SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_AUTHORIZATION, SQLSTATE_INVALID_PARAMETER_VALUE,
    SQLSTATE_INVALID_TEXT_REPRESENTATION, SQLSTATE_IO_ERROR, SQLSTATE_NUMERIC_OUT_OF_RANGE,
    SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_PROTOCOL_VIOLATION, SQLSTATE_QUERY_CANCELED,
    SQLSTATE_SERIALIZATION_FAILURE, SQLSTATE_SYNTAX_ERROR, SQLSTATE_UNDEFINED_TABLE,
  },
  timeout::TimeoutKind,
};

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;

/// One error category crossing crate boundaries.
///
/// Lower layers keep their own rich errors and convert them here; IO errors
/// are forwarded transparently so callers can inspect the original kind.
#[derive(Debug, Error)]
pub enum Error {
  /// An integer or numeric result does not fit its declared range.
  #[error("numeric value out of range: {0}")]
  NumericOutOfRange(&'static str),

  /// A divisor evaluated to zero.
  #[error("division by zero")]
  DivisionByZero,

  /// A numeric literal or operation produced no valid value.
  #[error("invalid numeric value: {0}")]
  NumericInvalid(&'static str),

  /// User text does not match the expected representation (`22P02`).
  #[error("invalid input syntax: {0}")]
  InvalidText(&'static str),

  /// A supplied parameter value is invalid for the operation (`22023`).
  #[error("invalid parameter value: {0}")]
  InvalidParameter(&'static str),

  /// The operation requires a finite value but received `NaN` or infinity.
  #[error("numeric value is not finite")]
  NumericNotFinite,

  /// Role lacks the required privilege.
  #[error("permission denied")]
  Permission,

  /// Write-write, read-set or scan conflict; retrying is safe.
  #[error("transaction conflict")]
  Conflict,

  /// A bounded resource such as a cache or batch was exhausted.
  #[error("limit exceeded: {0}")]
  LimitExceeded(&'static str),

  /// Catalog lookup found no such table.
  #[error("table \"{0}\" does not exist")]
  UndefinedTable(&'static str),

  /// Catalog creation found an existing table with the same name.
  #[error("table \"{0}\" already exists")]
  DuplicateTable(&'static str),

  /// Key range bounds do not describe a `[begin, end)` interval.
  #[error("invalid key range: {0}")]
  KeyRange(&'static str),

  /// Keyspace ID or cluster scope is invalid.
  #[error("invalid scope: {0}")]
  Scope(&'static str),

  /// Logical TSO bytes or components are malformed.
  #[error("invalid tso: {0}")]
  Tso(&'static str),

  /// A datum does not match the column type.
  #[error("datatype mismatch")]
  DatumType,

  /// A columnar batch contract was violated.
  #[error("batch: {0}")]
  Batch(&'static str),

  /// Wire frame or state machine violated the protocol contract.
  #[error("protocol: {0}")]
  Protocol(&'static str),

  /// Bytes violate the codec contract.
  #[error("codec: {0}")]
  Codec(&'static str),

  /// Catalog, schema or metadata lookup failed.
  #[error("catalog: {0}")]
  Catalog(&'static str),

  /// SQL parsing, binding or planning failure.
  #[error("sql: {0}")]
  Sql(&'static str),

  /// Credential verification failed.
  #[error("authentication failed")]
  Auth,

  /// A statement, transaction, lock or session deadline expired.
  #[error("{0}")]
  Timeout(TimeoutKind),

  /// The active query exhausted its group CPU budget.
  #[error("query CPU time limit exceeded")]
  CpuLimit,

  /// The user or a cooperating caller cancelled the operation.
  #[error("operation canceled")]
  Canceled,

  /// An internal invariant or unexpected state failed.
  #[error("internal error: {0}")]
  Internal(&'static str),

  /// A statement was issued while the transaction is already aborted.
  #[error("current transaction is aborted, commands ignored until end of transaction block")]
  FailedTxn,

  /// Storage detected a lock cycle and aborted the transaction.
  #[error("deadlock detected")]
  Deadlock,

  /// The operation is valid SQL but not implemented by anydb.
  #[error("feature not supported: {0}")]
  Unsupported(&'static str),

  /// The command cannot run inside an explicit transaction block.
  #[error("cannot run inside a transaction block")]
  ActiveTxn,

  /// Underlying IO failure forwarded without losing the original error.
  #[error(transparent)]
  Io(#[from] io::Error),
}

impl Error {
  /// ISO SQLSTATE code exposed by the server layer.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::NumericOutOfRange(_) | Self::NumericNotFinite => SQLSTATE_NUMERIC_OUT_OF_RANGE,
      Self::DivisionByZero => SQLSTATE_DIVISION_BY_ZERO,
      Self::NumericInvalid(_) | Self::InvalidText(_) => SQLSTATE_INVALID_TEXT_REPRESENTATION,
      Self::InvalidParameter(_) => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::Permission => SQLSTATE_INSUFFICIENT_PRIVILEGE,
      Self::Conflict => SQLSTATE_SERIALIZATION_FAILURE,
      Self::LimitExceeded(_) => SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
      Self::UndefinedTable(_) | Self::Catalog(_) => SQLSTATE_UNDEFINED_TABLE,
      Self::DuplicateTable(_) => SQLSTATE_DUPLICATE_TABLE,
      Self::KeyRange(_) | Self::Scope(_) => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::Tso(_) => SQLSTATE_DATA_EXCEPTION,
      Self::DatumType => SQLSTATE_DATATYPE_MISMATCH,
      Self::Batch(_) | Self::Protocol(_) => SQLSTATE_PROTOCOL_VIOLATION,
      Self::Codec(_) => SQLSTATE_DATA_EXCEPTION,
      Self::Sql(_) => SQLSTATE_SYNTAX_ERROR,
      Self::Timeout(kind) => kind.sqlstate(),
      Self::CpuLimit | Self::Canceled => SQLSTATE_QUERY_CANCELED,
      Self::Internal(_) => SQLSTATE_INTERNAL_ERROR,
      Self::FailedTxn => SQLSTATE_IN_FAILED_TXN,
      Self::Deadlock => SQLSTATE_DEADLOCK_DETECTED,
      Self::Unsupported(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::ActiveTxn => SQLSTATE_ACTIVE_SQL_TXN,
      Self::Auth => SQLSTATE_INVALID_AUTHORIZATION,
      Self::Io(_) => SQLSTATE_IO_ERROR,
    }
  }

  /// Protocol-neutral diagnostic carrying the exact wire fields.
  ///
  /// Wording avoids any engine-specific noun: PostgreSQL callers that need
  /// `relation ...` re-render through `db/pg/err::PgErr`.
  pub fn to_diag(&self) -> SqlDiag {
    let sqlstate = self.sqlstate();
    match self {
      Self::UndefinedTable(name) => {
        SqlDiag::new(sqlstate, format!("table \"{name}\" does not exist")).with_table(*name)
      }
      Self::DuplicateTable(name) => {
        SqlDiag::new(sqlstate, format!("table \"{name}\" already exists")).with_table(*name)
      }
      Self::NumericOutOfRange(ty) => {
        SqlDiag::new(sqlstate, format!("numeric value out of range: {ty}")).with_datatype(*ty)
      }
      Self::NumericInvalid(msg) => SqlDiag::new(sqlstate, format!("invalid numeric value: {msg}")),
      Self::InvalidText(msg) => SqlDiag::new(sqlstate, format!("invalid input syntax: {msg}")),
      Self::InvalidParameter(msg) => {
        SqlDiag::new(sqlstate, format!("invalid parameter value: {msg}"))
      }
      Self::LimitExceeded(what) => SqlDiag::new(sqlstate, format!("limit exceeded: {what}")),
      Self::KeyRange(msg) => SqlDiag::new(sqlstate, format!("invalid key range: {msg}")),
      Self::Scope(msg) => SqlDiag::new(sqlstate, format!("invalid scope: {msg}")),
      Self::Tso(msg) => SqlDiag::new(sqlstate, format!("invalid tso: {msg}")),
      Self::Batch(msg) => SqlDiag::new(sqlstate, format!("batch: {msg}")),
      Self::Protocol(msg) => SqlDiag::new(sqlstate, format!("protocol: {msg}")),
      Self::Codec(msg) => SqlDiag::new(sqlstate, format!("codec: {msg}")),
      Self::Catalog(msg) => SqlDiag::new(sqlstate, format!("catalog: {msg}")),
      Self::Sql(msg) => SqlDiag::new(sqlstate, format!("sql: {msg}")),
      Self::Internal(msg) => SqlDiag::new(sqlstate, format!("internal error: {msg}")),
      Self::Unsupported(msg) => SqlDiag::new(sqlstate, format!("feature not supported: {msg}")),
      Self::Timeout(kind) => SqlDiag::new(sqlstate, kind.message()),
      Self::Io(err) => SqlDiag::new(sqlstate, err.to_string()),
      Self::DivisionByZero => SqlDiag::new(sqlstate, "division by zero"),
      Self::NumericNotFinite => SqlDiag::new(sqlstate, "numeric value is not finite"),
      Self::Permission => SqlDiag::new(sqlstate, "permission denied"),
      Self::Conflict => SqlDiag::new(sqlstate, "transaction conflict"),
      Self::DatumType => SqlDiag::new(sqlstate, "datatype mismatch"),
      Self::Auth => SqlDiag::new(sqlstate, "authentication failed"),
      Self::CpuLimit => SqlDiag::new(sqlstate, "query CPU time limit exceeded"),
      Self::Canceled => SqlDiag::new(sqlstate, "operation canceled"),
      Self::FailedTxn => SqlDiag::new(
        sqlstate,
        "current transaction is aborted, commands ignored until end of transaction block",
      ),
      Self::Deadlock => SqlDiag::new(sqlstate, "deadlock detected"),
      Self::ActiveTxn => SqlDiag::new(sqlstate, "cannot run inside a transaction block"),
    }
  }
}

/// Single authoritative mapping from [`anydb_spi_kv::KvErr`] to [`enum@Error`].
#[must_use]
pub fn kv_err_to_base(err: KvErr) -> Error {
  match err {
    KvErr::Conflict | KvErr::KeyLocked | KvErr::KeyNotFound | KvErr::AlreadyExists => {
      Error::Conflict
    }
    KvErr::LockTimeout => Error::Timeout(TimeoutKind::Lock),
    KvErr::KeyTooLarge | KvErr::InvalidRange => Error::KeyRange("invalid kv key or range"),
    KvErr::StaleEpoch { .. } => Error::Io(io::Error::other("stale storage epoch")),
    KvErr::Unavailable(msg) | KvErr::Internal(msg) => {
      Error::Io(io::Error::other(msg.into_string()))
    }
    other => Error::Io(io::Error::other(other.to_string())),
  }
}
