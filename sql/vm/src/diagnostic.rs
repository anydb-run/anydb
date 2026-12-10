use core::{fmt, str::from_utf8};

use anydb_base::{
  SQLSTATE_CARDINALITY_VIOLATION, SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_DIVISION_BY_ZERO,
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_IDLE_IN_TXN_TIMEOUT, SQLSTATE_IDLE_SESSION_TIMEOUT,
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_OBJECT_DEFINITION, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_INVALID_TRANSACTION_TERMINATION, SQLSTATE_NUMERIC_OUT_OF_RANGE,
  SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_QUERY_CANCELED, SQLSTATE_SYNTAX_ERROR,
  SQLSTATE_TRANSACTION_TIMEOUT, SQLSTATE_UNDEFINED_COLUMN, SQLSTATE_UNDEFINED_OBJECT,
  SQLSTATE_UNIQUE_VIOLATION,
};
use hipstr::LocalHipStr;

/// `null_value_not_allowed`; absent from the engine-neutral base subset.
const CODE_NULL_VALUE_NOT_ALLOWED: &str = "22004";
/// `undefined_cursor`.
const CODE_UNDEFINED_CURSOR: &str = "34000";
/// `duplicate_cursor`.
const CODE_DUPLICATE_CURSOR: &str = "42P03";
/// `no_data_found`.
const CODE_NO_DATA_FOUND: &str = "02000";
/// `stack_depth_exceeded`.
const CODE_STACK_DEPTH_EXCEEDED: &str = "54001";
/// `duplicate_column`.
const CODE_DUPLICATE_COLUMN: &str = "42701";
/// `too_many_rows`.
const CODE_TOO_MANY_ROWS: &str = "P0003";
/// `stacked_diagnostics_accessed_without_active_handler`.
const CODE_STACKED_DIAGNOSTICS: &str = "0Z002";
/// `raise_exception`.
const CODE_RAISE_EXCEPTION: &str = "P0001";
/// `successful_completion`.
const CODE_SUCCESSFUL_COMPLETION: &str = "00000";
/// `assert_failure`.
const CODE_ASSERT_FAILURE: &str = "P0004";
/// `admin_shutdown`.
const CODE_ADMIN_SHUTDOWN: &str = "57P01";
/// `crash_shutdown`.
const CODE_CRASH_SHUTDOWN: &str = "57P02";
/// `cannot_connect_now`.
const CODE_CANNOT_CONNECT_NOW: &str = "57P03";
/// Oracle's generic program error state.
const CODE_ORACLE_PROGRAM_ERROR: &str = "72000";
/// Oracle's generic error state.
const CODE_GENERAL_ERROR: &str = "HY000";
/// `routine_end_without_return`.
const CODE_ROUTINE_END_WITHOUT_RETURN: &str = "2F005";
/// `no_data_found` raised by a strict query form.
const CODE_STRICT_NO_ROW: &str = "P0002";
/// `case_not_found`.
const CODE_CASE_NOT_FOUND: &str = "20000";
/// Integrity-constraint class code.
const CODE_INTEGRITY_CONSTRAINT_VIOLATION: &str = "23000";

/// Five-byte SQLSTATE code stored without allocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SqlState([u8; 5]);

impl SqlState {
  /// `internal_error`; used when a failure has no more specific state.
  pub const UNKNOWN: Self = Self::from_code(SQLSTATE_INTERNAL_ERROR);
  /// `division_by_zero`.
  pub const DIVISION_BY_ZERO: Self = Self::from_code(SQLSTATE_DIVISION_BY_ZERO);
  /// `numeric_value_out_of_range`.
  pub const NUMERIC_OUT_OF_RANGE: Self = Self::from_code(SQLSTATE_NUMERIC_OUT_OF_RANGE);
  /// `invalid_parameter_value`.
  pub const INVALID_PARAMETER_VALUE: Self = Self::from_code(SQLSTATE_INVALID_PARAMETER_VALUE);
  /// `null_value_not_allowed`.
  pub const NULL_VALUE_NOT_ALLOWED: Self = Self::from_code(CODE_NULL_VALUE_NOT_ALLOWED);
  /// `datatype_mismatch`.
  pub const DATATYPE_MISMATCH: Self = Self::from_code(SQLSTATE_DATATYPE_MISMATCH);
  /// `undefined_cursor`.
  pub const UNDEFINED_CURSOR: Self = Self::from_code(CODE_UNDEFINED_CURSOR);
  /// `duplicate_cursor`.
  pub const DUPLICATE_CURSOR: Self = Self::from_code(CODE_DUPLICATE_CURSOR);
  /// `no_data_found`.
  pub const NO_DATA_FOUND: Self = Self::from_code(CODE_NO_DATA_FOUND);
  /// `program_limit_exceeded`.
  pub const PROGRAM_LIMIT_EXCEEDED: Self = Self::from_code(SQLSTATE_PROGRAM_LIMIT_EXCEEDED);
  /// `stack_depth_exceeded`.
  pub const STACK_DEPTH_EXCEEDED: Self = Self::from_code(CODE_STACK_DEPTH_EXCEEDED);
  /// `query_canceled`.
  pub const QUERY_CANCELED: Self = Self::from_code(SQLSTATE_QUERY_CANCELED);
  /// `syntax_error_or_access_rule_violation`.
  pub const SYNTAX_ERROR: Self = Self::from_code(SQLSTATE_SYNTAX_ERROR);
  /// `undefined_column`.
  pub const UNDEFINED_COLUMN: Self = Self::from_code(SQLSTATE_UNDEFINED_COLUMN);
  /// `duplicate_column`.
  pub const DUPLICATE_COLUMN: Self = Self::from_code(CODE_DUPLICATE_COLUMN);
  /// `invalid_object_definition`.
  pub const INVALID_OBJECT_DEFINITION: Self = Self::from_code(SQLSTATE_INVALID_OBJECT_DEFINITION);
  /// `feature_not_supported`.
  pub const FEATURE_NOT_SUPPORTED: Self = Self::from_code(SQLSTATE_FEATURE_NOT_SUPPORTED);
  /// `undefined_object`.
  pub const UNDEFINED_OBJECT: Self = Self::from_code(SQLSTATE_UNDEFINED_OBJECT);
  /// `too_many_rows`.
  pub const TOO_MANY_ROWS: Self = Self::from_code(CODE_TOO_MANY_ROWS);
  /// `stacked_diagnostics_accessed_without_active_handler`.
  pub const STACKED_DIAGNOSTICS_ACCESSED_WITHOUT_ACTIVE_HANDLER: Self =
    Self::from_code(CODE_STACKED_DIAGNOSTICS);
  /// `raise_exception`.
  pub const RAISE_EXCEPTION: Self = Self::from_code(CODE_RAISE_EXCEPTION);
  /// `successful_completion`.
  pub const SUCCESSFUL_COMPLETION: Self = Self::from_code(CODE_SUCCESSFUL_COMPLETION);
  /// `transaction_timeout`.
  pub const TRANSACTION_TIMEOUT: Self = Self::from_code(SQLSTATE_TRANSACTION_TIMEOUT);
  /// `idle_in_transaction_session_timeout`.
  pub const IDLE_IN_TXN_TIMEOUT: Self = Self::from_code(SQLSTATE_IDLE_IN_TXN_TIMEOUT);
  /// `idle_session_timeout`.
  pub const IDLE_SESSION_TIMEOUT: Self = Self::from_code(SQLSTATE_IDLE_SESSION_TIMEOUT);
  /// `cardinality_violation`.
  pub const CARDINALITY_VIOLATION: Self = Self::from_code(SQLSTATE_CARDINALITY_VIOLATION);
  /// `unique_violation`.
  pub const UNIQUE_VIOLATION: Self = Self::from_code(SQLSTATE_UNIQUE_VIOLATION);
  /// Integrity-constraint class code matching every `23xxx` condition.
  pub const INTEGRITY_CONSTRAINT_VIOLATION: Self =
    Self::from_code(CODE_INTEGRITY_CONSTRAINT_VIOLATION);
  /// Oracle's generic program error state.
  pub const ORACLE_PROGRAM_ERROR: Self = Self::from_code(CODE_ORACLE_PROGRAM_ERROR);
  /// `general_error`, used for a condition with no more specific state.
  pub const GENERAL_ERROR: Self = Self::from_code(CODE_GENERAL_ERROR);
  /// `routine_end_without_return`.
  pub const ROUTINE_END_WITHOUT_RETURN: Self = Self::from_code(CODE_ROUTINE_END_WITHOUT_RETURN);
  /// `no_data_found` raised by a strict query form.
  pub const STRICT_NO_ROW: Self = Self::from_code(CODE_STRICT_NO_ROW);
  /// `case_not_found`.
  pub const CASE_NOT_FOUND: Self = Self::from_code(CODE_CASE_NOT_FOUND);
  /// `invalid_transaction_termination`.
  pub const INVALID_TRANSACTION_TERMINATION: Self =
    Self::from_code(SQLSTATE_INVALID_TRANSACTION_TERMINATION);

  /// Builds a state from exactly five ASCII bytes.
  ///
  /// Returns `None` rather than substituting `XX000`, so a malformed code can
  /// be reported to the caller instead of silently changing meaning.
  pub fn new(code: &str) -> Option<Self> {
    let raw = code.as_bytes();
    if raw.len() != 5 || !raw.is_ascii() {
      return None;
    }
    let mut state = [0u8; 5];
    state.copy_from_slice(raw);
    Some(Self(state))
  }

  /// Builds a state from a compile-time code known to be five ASCII bytes.
  const fn from_code(code: &str) -> Self {
    let raw = code.as_bytes();
    Self([raw[0], raw[1], raw[2], raw[3], raw[4]])
  }
}

impl fmt::Display for SqlState {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    // Every code is ASCII by construction, so an invalid sequence is a
    // formatting failure rather than a silent `XX000` substitution.
    let text = from_utf8(&self.0).map_err(|_| fmt::Error)?;
    formatter.write_str(text)
  }
}

/// Two-byte SQLSTATE class prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SqlClass([u8; 2]);

impl SqlClass {
  /// Builds a class from a two-character ASCII prefix or a five-character
  /// class code.
  ///
  /// Returns `None` for malformed input and for the `"00"` class, which names
  /// successful completion rather than an error class; no state belongs to it.
  pub fn new(code: &str) -> Option<Self> {
    let raw = code.as_bytes();
    if !raw.is_ascii() {
      return None;
    }
    match raw {
      [first, second] if *first != b'0' || *second != b'0' => Some(Self([*first, *second])),
      [first, second, b'0', b'0', b'0'] if *first != b'0' || *second != b'0' => {
        Some(Self([*first, *second]))
      }
      _ => None,
    }
  }

  /// Whether `state` belongs to this class.
  pub fn contains(self, state: SqlState) -> bool {
    state.0[..2] == self.0
  }
}

/// SQLSTATE plus the PostgreSQL-compatible diagnostic payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
  /// Five-character SQLSTATE code.
  pub sqlstate: SqlState,
  /// Engine-neutral message text.
  pub message: LocalHipStr<'static>,
  /// Secondary detail line.
  pub detail: Option<LocalHipStr<'static>>,
  /// Suggested action.
  pub hint: Option<LocalHipStr<'static>>,
  /// Schema of the object named by the condition.
  pub schema_name: Option<LocalHipStr<'static>>,
  /// Table of the object named by the condition.
  pub table_name: Option<LocalHipStr<'static>>,
  /// Column named by the condition.
  pub column_name: Option<LocalHipStr<'static>>,
  /// Constraint named by the condition.
  pub constraint_name: Option<LocalHipStr<'static>>,
  /// Data type named by the condition.
  pub datatype_name: Option<LocalHipStr<'static>>,
  /// Call stack context captured when the condition was raised.
  pub context: Option<LocalHipStr<'static>>,
}

impl Diagnostic {
  /// Creates a diagnostic from a validated SQLSTATE and a message.
  pub fn new(sqlstate: SqlState, message: impl Into<LocalHipStr<'static>>) -> Self {
    Self {
      sqlstate,
      message: message.into(),
      detail: None,
      hint: None,
      schema_name: None,
      table_name: None,
      column_name: None,
      constraint_name: None,
      datatype_name: None,
      context: None,
    }
  }

  /// Creates a diagnostic from a textual SQLSTATE, rejecting malformed codes.
  pub fn from_code(sqlstate: &str, message: impl Into<LocalHipStr<'static>>) -> Option<Self> {
    Some(Self::new(SqlState::new(sqlstate)?, message))
  }

  /// Attaches a detail line.
  #[must_use]
  pub fn with_detail(mut self, detail: impl Into<LocalHipStr<'static>>) -> Self {
    self.detail = Some(detail.into());
    self
  }

  /// Attaches a hint.
  #[must_use]
  pub fn with_hint(mut self, hint: impl Into<LocalHipStr<'static>>) -> Self {
    self.hint = Some(hint.into());
    self
  }

  /// Attaches a schema name.
  #[must_use]
  pub fn with_schema_name(mut self, schema_name: impl Into<LocalHipStr<'static>>) -> Self {
    self.schema_name = Some(schema_name.into());
    self
  }

  /// Attaches a table name.
  #[must_use]
  pub fn with_table_name(mut self, table_name: impl Into<LocalHipStr<'static>>) -> Self {
    self.table_name = Some(table_name.into());
    self
  }

  /// Attaches a column name.
  #[must_use]
  pub fn with_column_name(mut self, column_name: impl Into<LocalHipStr<'static>>) -> Self {
    self.column_name = Some(column_name.into());
    self
  }

  /// Attaches a constraint name.
  #[must_use]
  pub fn with_constraint_name(mut self, constraint_name: impl Into<LocalHipStr<'static>>) -> Self {
    self.constraint_name = Some(constraint_name.into());
    self
  }

  /// Attaches a data type name.
  #[must_use]
  pub fn with_datatype_name(mut self, datatype_name: impl Into<LocalHipStr<'static>>) -> Self {
    self.datatype_name = Some(datatype_name.into());
    self
  }

  /// Attaches the call context.
  #[must_use]
  pub fn with_context(mut self, context: impl Into<LocalHipStr<'static>>) -> Self {
    self.context = Some(context.into());
    self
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
  SqlState::from_code(CODE_ASSERT_FAILURE),
  SqlState::TRANSACTION_TIMEOUT,
  SqlState::IDLE_IN_TXN_TIMEOUT,
  SqlState::IDLE_SESSION_TIMEOUT,
  SqlState::from_code(CODE_ADMIN_SHUTDOWN),
  SqlState::from_code(CODE_CRASH_SHUTDOWN),
  SqlState::from_code(CODE_CANNOT_CONNECT_NOW),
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
  /// Match any of several conditions, matching `WHEN a OR b`.
  AnyOf(Vec<Self>),
}

impl ExceptionWhen {
  /// Tests this predicate against a raised SQLSTATE.
  ///
  /// No handler, including an explicit SQLSTATE or class predicate, may
  /// swallow cancellation, timeout or a system-fatal condition.
  pub fn matches(&self, state: SqlState) -> bool {
    if is_fatal(state) {
      return false;
    }
    match self {
      Self::SqlState(expected) => {
        let code = expected.0;
        // A five-character class code such as `22000` names its whole class,
        // while `00000` is successful completion rather than a wildcard.
        let is_class_code = code[2] == b'0' && code[3] == b'0' && code[4] == b'0';
        let has_known_class = code[0] != b'0' || code[1] != b'0';
        if is_class_code && has_known_class {
          state.0[0] == code[0] && state.0[1] == code[1]
        } else {
          *expected == state
        }
      }
      Self::Class(class) => class.contains(state),
      Self::CatchAll => true,
      Self::AnyOf(cond_li) => cond_li.iter().any(|cond| cond.matches(state)),
    }
  }

  /// Builds a predicate matching any of `cond_li`.
  ///
  /// The result is [`Self::CatchAll`] for an empty list so a lowered handler
  /// never silently drops a condition.
  #[must_use]
  pub fn any_of(cond_li: Vec<Self>) -> Self {
    if cond_li.is_empty() {
      Self::CatchAll
    } else {
      Self::AnyOf(cond_li)
    }
  }
}
