//! Compact structured error types for SQL dialect, parser, routine, trigger, and replication SPIs.

use core::{mem::size_of, str};

use anydb_spi_rel::RelErr;
use anydb_spi_type::TypeErr;
use thiserror::Error;

/// Default SQLSTATE for syntax errors.
pub const SQLSTATE_SYNTAX: [u8; 5] = *b"42601";
/// Default SQLSTATE for unsupported features.
pub const SQLSTATE_UNSUPPORTED: [u8; 5] = *b"0A000";
/// Default SQLSTATE for undefined routines.
pub const SQLSTATE_UNDEFINED_FN: [u8; 5] = *b"42883";
/// Default SQLSTATE for triggered-action / recursion limit violations.
pub const SQLSTATE_TRIGGER_LIMIT: [u8; 5] = *b"54001";
/// Default SQLSTATE for internal errors.
pub const SQLSTATE_INTERNAL: [u8; 5] = *b"XX000";
/// Default SQLSTATE for invalid parameter values.
pub const SQLSTATE_INVALID_PARAM: [u8; 5] = *b"22023";
/// Default SQLSTATE for cursor state violations.
pub const SQLSTATE_INVALID_CURSOR: [u8; 5] = *b"24000";
/// Default SQLSTATE for runtime routine or trigger failures.
pub const SQLSTATE_EXTERNAL_FAIL: [u8; 5] = *b"38000";

/// Detailed diagnostic payload boxed inside [`SqlErr`] to keep error size compact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlDiag {
  /// Five-byte ASCII SQLSTATE code.
  pub sqlstate: [u8; 5],
  /// Protocol or vendor numeric code (`0` when dialect-neutral).
  pub vendor_code: u32,
  /// Optional byte offset in the input SQL text.
  pub pos: Option<u32>,
  /// Short diagnostic message.
  pub msg: Box<str>,
}

impl SqlDiag {
  /// Creates a diagnostic carrying an explicit SQLSTATE, vendor code, position, and message.
  #[inline]
  pub fn new(sqlstate: [u8; 5], vendor_code: u32, pos: Option<u32>, msg: impl Into<Box<str>>) -> Self {
    Self {
      sqlstate,
      vendor_code,
      pos,
      msg: msg.into(),
    }
  }

  /// Returns the SQLSTATE as UTF-8, falling back to `XX000` if non-UTF-8.
  #[inline]
  pub fn sqlstate_str(&self) -> &str {
    str::from_utf8(&self.sqlstate).unwrap_or("XX000")
  }
}

/// Structured SQL SPI error kept within `<= 24` bytes for hot return paths.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum SqlErr {
  /// SQL syntax error reported by a parser.
  #[error("syntax error: {}", .0.msg)]
  Syntax(Box<SqlDiag>),
  /// General SQLSTATE-tagged diagnostic.
  #[error("sqlstate {}: {}", .0.sqlstate_str(), .0.msg)]
  Diag(Box<SqlDiag>),
  /// Requested SQL feature is unsupported by this dialect or engine.
  #[error("unsupported sql feature: {0}")]
  Unsupported(Box<str>),
  /// Requested routine was not found in the host registry.
  #[error("routine not found: {0}")]
  RoutineNotFound(Box<str>),
  /// Routine execution failed inside the host runtime.
  #[error("routine error: {0}")]
  RoutineFail(Box<str>),
  /// Routine cursor has already finished or closed.
  #[error("cursor exhausted")]
  CursorExhausted,
  /// Trigger recursion reached or exceeded the configured depth guard.
  #[error("trigger recursion depth {depth} exceeded limit {limit}")]
  TriggerDepth {
    /// Observed nesting depth.
    depth: u32,
    /// Maximum allowed nesting depth.
    limit: u32,
  },
  /// Trigger invocation or predicate evaluation failed.
  #[error("trigger error: {0}")]
  TriggerFail(Box<str>),
  /// Replication anti-loop source tag was outside `1..=15`.
  #[error("invalid replica tag: {0}")]
  InvalidReplicaTag(u8),
  /// Logical replication encode, apply, or DDL step failed.
  #[error("replication error: {0}")]
  ReplFail(Box<str>),
  /// Transparently forwarded scalar type or codec error.
  #[error(transparent)]
  Type(Box<TypeErr>),
  /// Transparently forwarded relational catalog or transaction error.
  #[error(transparent)]
  Rel(Box<RelErr>),
  /// Unexpected internal SQL layer failure.
  #[error("internal sql error: {0}")]
  Internal(Box<str>),
}

impl SqlErr {
  /// Builds a syntax error carrying an optional byte offset.
  #[inline]
  pub fn syntax(msg: impl Into<Box<str>>, pos: Option<u32>) -> Self {
    Self::Syntax(Box::new(SqlDiag::new(SQLSTATE_SYNTAX, 0, pos, msg)))
  }

  /// Builds a diagnostic carrying an explicit SQLSTATE and vendor code.
  #[inline]
  pub fn with_sqlstate(
    sqlstate: [u8; 5],
    vendor_code: u32,
    msg: impl Into<Box<str>>,
  ) -> Self {
    Self::Diag(Box::new(SqlDiag::new(sqlstate, vendor_code, None, msg)))
  }

  /// Canonical five-byte ASCII SQLSTATE code for this error.
  #[inline]
  pub fn sqlstate(&self) -> [u8; 5] {
    match self {
      Self::Syntax(diag) | Self::Diag(diag) => diag.sqlstate,
      Self::Unsupported(_) => SQLSTATE_UNSUPPORTED,
      Self::RoutineNotFound(_) => SQLSTATE_UNDEFINED_FN,
      Self::RoutineFail(_) | Self::TriggerFail(_) | Self::ReplFail(_) => SQLSTATE_EXTERNAL_FAIL,
      Self::CursorExhausted => SQLSTATE_INVALID_CURSOR,
      Self::TriggerDepth { .. } => SQLSTATE_TRIGGER_LIMIT,
      Self::InvalidReplicaTag(_) => SQLSTATE_INVALID_PARAM,
      Self::Type(_) | Self::Rel(_) | Self::Internal(_) => SQLSTATE_INTERNAL,
    }
  }

  /// Returns the boxed diagnostic payload when present.
  #[inline]
  pub fn diag(&self) -> Option<&SqlDiag> {
    match self {
      Self::Syntax(diag) | Self::Diag(diag) => Some(diag),
      _ => None,
    }
  }
}

impl From<TypeErr> for SqlErr {
  #[inline]
  fn from(err: TypeErr) -> Self {
    Self::Type(Box::new(err))
  }
}

impl From<RelErr> for SqlErr {
  #[inline]
  fn from(err: RelErr) -> Self {
    Self::Rel(Box::new(err))
  }
}

/// Convenience result alias for `anydb_spi_sql` operations.
pub type SqlResult<T> = Result<T, SqlErr>;

const _: () = assert!(size_of::<SqlErr>() <= 24);
