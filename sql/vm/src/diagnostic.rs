use std::fmt;

/// SQLSTATE plus message carried by a raised or host-originated condition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
  /// Five-character SQLSTATE code.
  pub sqlstate: String,
  /// Engine-neutral message text.
  pub message: String,
}

impl Diagnostic {
  /// Creates a diagnostic from a SQLSTATE and a message.
  pub fn new(sqlstate: impl Into<String>, message: impl Into<String>) -> Self {
    Self {
      sqlstate: sqlstate.into(),
      message: message.into(),
    }
  }
}

impl fmt::Display for Diagnostic {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}: {}", self.sqlstate, self.message)
  }
}

/// Predicate of one exception handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExceptionWhen {
  /// Match one exact SQLSTATE such as `22012`.
  SqlState(String),
  /// Match every SQLSTATE whose two-character class equals this value.
  Class(String),
  /// Catch any remaining condition, matching `WHEN OTHERS`.
  CatchAll,
}

impl ExceptionWhen {
  /// Tests this predicate against a raised SQLSTATE.
  pub fn matches(&self, sqlstate: &str) -> bool {
    match self {
      Self::SqlState(expected) => expected == sqlstate,
      Self::Class(class) => sqlstate.starts_with(class),
      Self::CatchAll => true,
    }
  }
}
