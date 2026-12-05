use core::{fmt, str::from_utf8};

use hipstr::LocalHipStr;

/// Five-byte SQLSTATE code stored without allocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SqlState([u8; 5]);

impl SqlState {
  /// Fallback state used for malformed input.
  pub const UNKNOWN: Self = Self(*b"XX000");
  /// `division_by_zero`.
  pub const DIVISION_BY_ZERO: Self = Self(*b"22012");
  /// `numeric_value_out_of_range`.
  pub const NUMERIC_OUT_OF_RANGE: Self = Self(*b"22003");
  /// `null_value_not_allowed`.
  pub const NULL_VALUE_NOT_ALLOWED: Self = Self(*b"22004");
  /// `datatype_mismatch`.
  pub const DATATYPE_MISMATCH: Self = Self(*b"42804");
  /// `undefined_cursor`.
  pub const UNDEFINED_CURSOR: Self = Self(*b"34000");
  /// `duplicate_cursor`.
  pub const DUPLICATE_CURSOR: Self = Self(*b"42P03");
  /// `no_data_found`.
  pub const NO_DATA_FOUND: Self = Self(*b"02000");
  /// `program_limit_exceeded`.
  pub const PROGRAM_LIMIT_EXCEEDED: Self = Self(*b"54000");
  /// `query_canceled`.
  pub const QUERY_CANCELED: Self = Self(*b"57014");
  /// `syntax_error_or_access_rule_violation`.
  pub const SYNTAX_ERROR: Self = Self(*b"42601");
  /// `undefined_column`.
  pub const UNDEFINED_COLUMN: Self = Self(*b"42703");
  /// `duplicate_column`.
  pub const DUPLICATE_COLUMN: Self = Self(*b"42701");
  /// `invalid_object_definition`.
  pub const INVALID_OBJECT_DEFINITION: Self = Self(*b"42P17");

  /// Builds a state from a five-character ASCII code, falling back to `XX000`.
  pub fn new(code: &str) -> Self {
    let raw = code.as_bytes();
    if raw.len() != 5 || !raw.is_ascii() {
      return Self::UNKNOWN;
    }
    let mut bytes = [0u8; 5];
    bytes.copy_from_slice(raw);
    Self(bytes)
  }
}

impl fmt::Display for SqlState {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match from_utf8(&self.0) {
      Ok(text) => formatter.write_str(text),
      Err(_) => formatter.write_str("XX000"),
    }
  }
}

/// Two-byte SQLSTATE class prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SqlClass([u8; 2]);

impl SqlClass {
  /// Builds a class from a two-character ASCII prefix.
  ///
  /// A malformed or empty prefix becomes zero bytes, which matches no state
  /// instead of acting as a wildcard.
  pub fn new(code: &str) -> Self {
    let raw = code.as_bytes();
    if raw.len() != 2 || !raw.is_ascii() {
      return Self([0, 0]);
    }
    Self([raw[0], raw[1]])
  }

  /// Whether `state` belongs to this class.
  pub fn contains(self, state: SqlState) -> bool {
    self.0 != [0, 0] && state.0[..2] == self.0
  }
}

/// SQLSTATE plus message carried by a raised or host-originated condition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
  /// Five-character SQLSTATE code.
  pub sqlstate: SqlState,
  /// Engine-neutral message text.
  pub message: LocalHipStr<'static>,
}

impl Diagnostic {
  /// Creates a diagnostic from a SQLSTATE and a message.
  pub fn new(sqlstate: &str, message: impl Into<LocalHipStr<'static>>) -> Self {
    Self {
      sqlstate: SqlState::new(sqlstate),
      message: message.into(),
    }
  }
}

impl fmt::Display for Diagnostic {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}: {}", self.sqlstate, self.message)
  }
}

/// Conditions that `WHEN OTHERS` must never swallow.
const FATAL_STATE_LI: [SqlState; 8] = [
  SqlState::QUERY_CANCELED,
  SqlState(*b"P0004"),
  SqlState(*b"25P04"),
  SqlState(*b"25P03"),
  SqlState(*b"57P05"),
  SqlState(*b"57P01"),
  SqlState(*b"57P02"),
  SqlState(*b"57P03"),
];

/// Whether a condition is fatal for a multi-tenant engine and cannot be
/// handled by `WHEN OTHERS`.
#[inline]
pub fn is_fatal(state: SqlState) -> bool {
  FATAL_STATE_LI.contains(&state)
}

/// Predicate of one exception handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExceptionWhen {
  /// Match one exact SQLSTATE such as `22012`.
  SqlState(SqlState),
  /// Match every SQLSTATE whose two-character class equals this value.
  Class(SqlClass),
  /// Catch any remaining condition, matching `WHEN OTHERS`.
  CatchAll,
}

impl ExceptionWhen {
  /// Tests this predicate against a raised SQLSTATE.
  ///
  /// `CatchAll` refuses fatal cancellation and timeout states.
  pub fn matches(&self, state: SqlState) -> bool {
    match self {
      Self::SqlState(expected) => *expected == state,
      Self::Class(class) => class.contains(state),
      Self::CatchAll => !is_fatal(state),
    }
  }
}
