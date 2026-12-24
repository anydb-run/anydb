//! Compact structured error types for SQL dialect, parser, routine, trigger, and replication SPIs.

use core::{
  fmt::{self, Write as _},
  mem::size_of,
  str,
};

use anydb_spi_rel::RelErr;
use anydb_spi_type::TypeErr;
use thiserror::Error;

/// Validated five-byte uppercase ASCII alphanumeric SQLSTATE code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct SqlState([u8; 5]);

impl SqlState {
  /// Returns `true` when `raw` is five uppercase ASCII alphanumeric bytes.
  #[inline]
  #[must_use]
  pub const fn is_valid(raw: [u8; 5]) -> bool {
    let mut idx = 0;
    while idx < 5 {
      let byte = raw[idx];
      if !(byte.is_ascii_digit() || byte.is_ascii_uppercase()) {
        return false;
      }
      idx += 1;
    }
    true
  }

  /// Validates a five-byte uppercase ASCII alphanumeric SQLSTATE at construction time.
  #[inline]
  pub const fn new(raw: [u8; 5]) -> SqlResult<Self> {
    if !Self::is_valid(raw) {
      return Err(SqlErr::InvalidSqlState);
    }
    Ok(Self(raw))
  }

  /// Parses a five-byte UTF-8 slice as a validated SQLSTATE code.
  #[inline]
  pub const fn from_bytes(raw: &[u8]) -> SqlResult<Self> {
    if raw.len() != 5 {
      return Err(SqlErr::InvalidSqlState);
    }
    Self::new([raw[0], raw[1], raw[2], raw[3], raw[4]])
  }

  /// Parses a five-character ASCII string as a validated SQLSTATE code.
  #[inline]
  pub const fn parse_str(raw: &str) -> SqlResult<Self> {
    Self::from_bytes(raw.as_bytes())
  }

  /// Returns the validated raw five-byte SQLSTATE code.
  #[inline]
  #[must_use]
  pub const fn bytes(self) -> [u8; 5] {
    self.0
  }

  /// Returns the validated five-character UTF-8 SQLSTATE slice without runtime fallback.
  #[inline]
  #[must_use]
  pub const fn as_str(&self) -> &str {
    match str::from_utf8(&self.0) {
      Ok(text) => text,
      Err(_) => "",
    }
  }
}

impl fmt::Display for SqlState {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    for byte in self.0 {
      f.write_char(char::from(byte))?;
    }
    Ok(())
  }
}

macro_rules! const_sqlstate {
  ($raw:expr) => {{
    const RAW: [u8; 5] = *$raw;
    const _: () = assert!(SqlState::is_valid(RAW));
    SqlState(RAW)
  }};
}

/// Default SQLSTATE for syntax errors.
pub const SQLSTATE_SYNTAX: SqlState = const_sqlstate!(b"42601");
/// Default SQLSTATE for unsupported features.
pub const SQLSTATE_UNSUPPORTED: SqlState = const_sqlstate!(b"0A000");
/// Default SQLSTATE for undefined routines.
pub const SQLSTATE_UNDEFINED_FN: SqlState = const_sqlstate!(b"42883");
/// Default SQLSTATE for triggered-action / recursion limit violations.
pub const SQLSTATE_TRIGGER_LIMIT: SqlState = const_sqlstate!(b"54001");
/// Default SQLSTATE for internal errors.
pub const SQLSTATE_INTERNAL: SqlState = const_sqlstate!(b"XX000");
/// Default SQLSTATE for invalid parameter values.
pub const SQLSTATE_INVALID_PARAM: SqlState = const_sqlstate!(b"22023");
/// Default SQLSTATE for cursor state violations.
pub const SQLSTATE_INVALID_CURSOR: SqlState = const_sqlstate!(b"24000");
/// Default SQLSTATE for runtime routine or trigger failures.
pub const SQLSTATE_EXTERNAL_FAIL: SqlState = const_sqlstate!(b"38000");

/// Detailed diagnostic payload boxed inside [`SqlErr`] to keep error size compact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlDiag {
  sqlstate: SqlState,
  /// Protocol or vendor numeric code (`0` when dialect-neutral).
  pub vendor_code: u32,
  /// Optional byte offset in the input SQL text.
  pub pos: Option<u32>,
  /// Short diagnostic message.
  pub msg: Box<str>,
}

impl SqlDiag {
  /// Creates a diagnostic carrying an explicit validated SQLSTATE, vendor code, position, and message.
  #[inline]
  pub fn new(sqlstate: SqlState, vendor_code: u32, pos: Option<u32>, msg: impl Into<Box<str>>) -> Self {
    Self {
      sqlstate,
      vendor_code,
      pos,
      msg: msg.into(),
    }
  }

  /// Returns the validated SQLSTATE code.
  #[inline]
  #[must_use]
  pub const fn sqlstate(&self) -> SqlState {
    self.sqlstate
  }

  /// Returns the validated five-character SQLSTATE string.
  #[inline]
  #[must_use]
  pub const fn sqlstate_str(&self) -> &str {
    self.sqlstate.as_str()
  }
}

/// Structured SQL SPI error kept within `<= 24` bytes for hot return paths.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum SqlErr {
  /// SQL syntax error reported by a parser.
  #[error("syntax error: {}", .0.msg)]
  Syntax(Box<SqlDiag>),
  /// Supplied SQLSTATE failed five-byte uppercase ASCII alphanumeric validation.
  #[error("invalid sqlstate code")]
  InvalidSqlState,
  /// General SQLSTATE-tagged diagnostic.
  #[error("sqlstate {}: {}", .0.sqlstate, .0.msg)]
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

  /// Builds a diagnostic carrying an explicit validated SQLSTATE and vendor code.
  #[inline]
  pub fn with_sqlstate(
    sqlstate: SqlState,
    vendor_code: u32,
    msg: impl Into<Box<str>>,
  ) -> Self {
    Self::Diag(Box::new(SqlDiag::new(sqlstate, vendor_code, None, msg)))
  }

  /// Canonical five-byte ASCII SQLSTATE code for this error.
  #[inline]
  pub fn sqlstate(&self) -> SqlState {
    match self {
      Self::Syntax(diag) | Self::Diag(diag) => diag.sqlstate(),
      Self::Unsupported(_) => SQLSTATE_UNSUPPORTED,
      Self::RoutineNotFound(_) => SQLSTATE_UNDEFINED_FN,
      Self::RoutineFail(_) | Self::TriggerFail(_) | Self::ReplFail(_) => SQLSTATE_EXTERNAL_FAIL,
      Self::CursorExhausted => SQLSTATE_INVALID_CURSOR,
      Self::TriggerDepth { .. } => SQLSTATE_TRIGGER_LIMIT,
      Self::InvalidReplicaTag(_) | Self::InvalidSqlState => SQLSTATE_INVALID_PARAM,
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
