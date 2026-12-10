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
  /// `invalid_parameter_value`.
  pub const INVALID_PARAMETER_VALUE: Self = Self(*b"22023");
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
  /// `stack_depth_exceeded`.
  pub const STACK_DEPTH_EXCEEDED: Self = Self(*b"54001");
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
  /// `feature_not_supported`.
  pub const FEATURE_NOT_SUPPORTED: Self = Self(*b"0A000");
  /// `undefined_object`.
  pub const UNDEFINED_OBJECT: Self = Self(*b"42704");
  /// `too_many_rows`.
  pub const TOO_MANY_ROWS: Self = Self(*b"P0003");
  /// `stacked_diagnostics_accessed_without_active_handler`.
  pub const STACKED_DIAGNOSTICS_ACCESSED_WITHOUT_ACTIVE_HANDLER: Self = Self(*b"0Z002");

  /// Builds a state from a five-character ASCII code, falling back to `XX000`.
  pub fn new(code: &str) -> Self {
    let raw = code.as_bytes();
    if raw.len() != 5 || !raw.is_ascii() {
      return Self::UNKNOWN;
    }
    let mut state = [0u8; 5];
    state.copy_from_slice(raw);
    Self(state)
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
  /// `XX000` class code.
  ///
  /// `"00000"` and any other five-character code whose class prefix is
  /// `"00"` become zero bytes, which match no state instead of acting as a
  /// wildcard; malformed input does the same.
  pub fn new(code: &str) -> Self {
    let raw = code.as_bytes();
    if !raw.is_ascii() {
      return Self([0, 0]);
    }
    match raw {
      [first, second] => Self([*first, *second]),
      [first, second, b'0', b'0', b'0'] if *first != b'0' || *second != b'0' => {
        Self([*first, *second])
      }
      _ => Self([0, 0]),
    }
  }

  /// Whether `state` belongs to this class.
  pub fn contains(self, state: SqlState) -> bool {
    self.0 != [0, 0] && state.0[..2] == self.0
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
  /// Creates a diagnostic from a SQLSTATE and a message.
  pub fn new(sqlstate: &str, message: impl Into<LocalHipStr<'static>>) -> Self {
    Self {
      sqlstate: SqlState::new(sqlstate),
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
