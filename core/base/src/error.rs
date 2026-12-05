//! Structured errors and standard ISO SQLSTATE mapping shared by every layer.

use core::result;
use std::io;

use thiserror::Error;

use crate::{diag::SqlDiag, timeout::TimeoutKind};

/// `query_canceled`.
pub const SQLSTATE_QUERY_CANCELED: &str = "57014";
/// `transaction_timeout`.
pub const SQLSTATE_TRANSACTION_TIMEOUT: &str = "25P04";
/// `idle_in_transaction_session_timeout`.
pub const SQLSTATE_IDLE_IN_TXN_TIMEOUT: &str = "25P03";
/// `lock_not_available`.
pub const SQLSTATE_LOCK_NOT_AVAILABLE: &str = "55P03";
/// `idle_session_timeout`.
pub const SQLSTATE_IDLE_SESSION_TIMEOUT: &str = "57P05";
/// `in_failed_sql_transaction`.
pub const SQLSTATE_IN_FAILED_TXN: &str = "25P02";
/// `deadlock_detected`.
pub const SQLSTATE_DEADLOCK_DETECTED: &str = "40P01";
/// `feature_not_supported`.
pub const SQLSTATE_FEATURE_NOT_SUPPORTED: &str = "0A000";
/// `active_sql_transaction`.
pub const SQLSTATE_ACTIVE_SQL_TXN: &str = "25001";

/// `numeric_value_out_of_range`.
pub const SQLSTATE_NUMERIC_OUT_OF_RANGE: &str = "22003";
/// `division_by_zero`.
pub const SQLSTATE_DIVISION_BY_ZERO: &str = "22012";
/// `invalid_text_representation`.
pub const SQLSTATE_INVALID_TEXT_REPRESENTATION: &str = "22P02";
/// `invalid_parameter_value`.
pub const SQLSTATE_INVALID_PARAMETER_VALUE: &str = "22023";
/// `datatype_mismatch`.
pub const SQLSTATE_DATATYPE_MISMATCH: &str = "42804";
/// `insufficient_privilege`.
pub const SQLSTATE_INSUFFICIENT_PRIVILEGE: &str = "42501";
/// `duplicate_object`.
pub const SQLSTATE_DUPLICATE_OBJECT: &str = "42710";
/// `serialization_failure`.
pub const SQLSTATE_SERIALIZATION_FAILURE: &str = "40001";
/// `program_limit_exceeded`.
pub const SQLSTATE_PROGRAM_LIMIT_EXCEEDED: &str = "54000";
/// `undefined_table`.
pub const SQLSTATE_UNDEFINED_TABLE: &str = "42P01";
/// `duplicate_table`.
pub const SQLSTATE_DUPLICATE_TABLE: &str = "42P07";
/// `syntax_error`.
pub const SQLSTATE_SYNTAX_ERROR: &str = "42601";
/// `protocol_violation`.
pub const SQLSTATE_PROTOCOL_VIOLATION: &str = "08P01";
/// `invalid_datetime_format`.
pub const SQLSTATE_INVALID_DATETIME_FORMAT: &str = "22007";
/// `io_error`.
pub const SQLSTATE_IO_ERROR: &str = "58030";
/// `data_exception`.
pub const SQLSTATE_DATA_EXCEPTION: &str = "22000";
/// `invalid_authorization_specification`.
pub const SQLSTATE_INVALID_AUTHORIZATION: &str = "28000";
/// `internal_error`.
pub const SQLSTATE_INTERNAL_ERROR: &str = "XX000";
/// `undefined_object`.
pub const SQLSTATE_UNDEFINED_OBJECT: &str = "42704";
/// `undefined_column`.
pub const SQLSTATE_UNDEFINED_COLUMN: &str = "42703";
/// `undefined_function`.
pub const SQLSTATE_UNDEFINED_FUNCTION: &str = "42883";
/// `duplicate_alias`.
pub const SQLSTATE_DUPLICATE_ALIAS: &str = "42712";
/// `wrong_object_type`.
pub const SQLSTATE_WRONG_OBJECT_TYPE: &str = "42809";
/// `unique_violation`.
pub const SQLSTATE_UNIQUE_VIOLATION: &str = "23505";
/// `cardinality_violation`.
pub const SQLSTATE_CARDINALITY_VIOLATION: &str = "21000";
/// `invalid_column_reference`.
pub const SQLSTATE_INVALID_COLUMN_REFERENCE: &str = "42P10";
/// `exclusion_violation`.
pub const SQLSTATE_EXCLUSION_VIOLATION: &str = "23P01";
/// `no_active_sql_transaction`.
pub const SQLSTATE_NO_ACTIVE_SQL_TRANSACTION: &str = "25P01";
/// `invalid_transaction_termination`.
pub const SQLSTATE_INVALID_TRANSACTION_TERMINATION: &str = "2D000";
/// `invalid_object_definition`.
pub const SQLSTATE_INVALID_OBJECT_DEFINITION: &str = "42P17";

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

  /// The reserved system tenant is not a user database.
  #[error("system tenant is reserved")]
  SysTenant,

  /// Write-write, read-set or scan conflict; retrying is safe.
  #[error("transaction conflict")]
  Conflict,

  /// A bounded resource such as a cache or batch was exhausted.
  #[error("limit exceeded: {0}")]
  LimitExceeded(&'static str),

  /// Catalog lookup found no such relation.
  #[error("relation \"{0}\" does not exist")]
  UndefinedTable(&'static str),

  /// Catalog creation found an existing relation with the same name.
  #[error("relation \"{0}\" already exists")]
  DuplicateTable(&'static str),

  /// Key range bounds do not describe a `[begin, end)` interval.
  #[error("invalid key range: {0}")]
  KeyRange(&'static str),

  /// API v2 keyspace ID or cluster scope is invalid.
  #[error("invalid scope: {0}")]
  Scope(&'static str),

  /// TiKV TSO bytes or components are malformed.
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
  /// Whether the caller may safely retry the whole transaction.
  pub const fn is_retryable(&self) -> bool {
    matches!(self, Self::Conflict)
  }

  /// PostgreSQL SQLSTATE code exposed by the server layer.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::NumericOutOfRange(_) | Self::NumericNotFinite => SQLSTATE_NUMERIC_OUT_OF_RANGE,
      Self::DivisionByZero => SQLSTATE_DIVISION_BY_ZERO,
      Self::NumericInvalid(_) | Self::InvalidText(_) => SQLSTATE_INVALID_TEXT_REPRESENTATION,
      Self::InvalidParameter(_) => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::Permission | Self::SysTenant => SQLSTATE_INSUFFICIENT_PRIVILEGE,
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
      Self::Canceled => SQLSTATE_QUERY_CANCELED,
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
  pub fn to_diag(&self) -> SqlDiag {
    match self {
      Self::UndefinedTable(name) => SqlDiag::new(
        self.sqlstate(),
        format!("relation \"{name}\" does not exist"),
      )
      .with_table(*name),
      Self::DuplicateTable(name) => SqlDiag::new(
        self.sqlstate(),
        format!("relation \"{name}\" already exists"),
      )
      .with_table(*name),
      Self::DivisionByZero => SqlDiag::new(self.sqlstate(), "division by zero"),
      Self::NumericOutOfRange(ty) => {
        SqlDiag::new(self.sqlstate(), format!("value out of range for type {ty}"))
          .with_datatype(*ty)
      }
      Self::DatumType => SqlDiag::new(self.sqlstate(), "datatype mismatch"),
      Self::Permission => SqlDiag::new(self.sqlstate(), "permission denied"),
      _ => SqlDiag::new(self.sqlstate(), self.to_string()),
    }
  }
}
