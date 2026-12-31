//! Sorted PostgreSQL SQLSTATE catalogue shared from `anydb_base` plus owned C-ABI diagnostics.

pub use anydb_base::{PG_ERR_TABLE, PgErrorDef, Severity, lookup_condition};

/// Rich PostgreSQL diagnostic payload captured from C `ereport`/`elog`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgDiag {
  /// Five-character PostgreSQL SQLSTATE.
  pub sqlstate: &'static str,
  /// Primary error message.
  pub message: String,
  /// Optional detail line.
  pub detail: Option<String>,
  /// Optional hint line.
  pub hint: Option<String>,
}

impl PgDiag {
  /// Constructs a diagnostic carrying `sqlstate` and `message`.
  #[must_use]
  pub fn new(sqlstate: &'static str, message: impl Into<String>) -> Self {
    Self {
      sqlstate,
      message: message.into(),
      detail: None,
      hint: None,
    }
  }

  /// Attaches an optional `DETAIL` line.
  #[must_use]
  pub fn with_detail(mut self, detail: impl Into<String>) -> Self {
    self.detail = Some(detail.into());
    self
  }

  /// Attaches an optional `HINT` line.
  #[must_use]
  pub fn with_hint(mut self, hint: impl Into<String>) -> Self {
    self.hint = Some(hint.into());
    self
  }
}
