//! Protocol-neutral diagnostics crossing every layer.
//!
//! [`SqlDiag`] carries the ten standard fields a SQL server exposes to a
//! client: SQLSTATE, message, detail, hint, statement position, schema, table,
//! column, datatype and constraint. Wire protocols map these fields onto their
//! own error messages without the shared base knowing PostgreSQL wording.

/// One protocol-neutral SQL diagnostic payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlDiag {
  /// Five-character SQLSTATE.
  pub sqlstate: &'static str,
  /// Primary message.
  pub message: String,
  /// Detail line.
  pub detail: Option<String>,
  /// Hint line.
  pub hint: Option<String>,
  /// One-based character position inside the statement.
  pub position: Option<u32>,
  /// Schema name.
  pub schema: Option<String>,
  /// Table name.
  pub table: Option<String>,
  /// Column name.
  pub column: Option<String>,
  /// Datatype name.
  pub datatype: Option<String>,
  /// Constraint name.
  pub constraint: Option<String>,
}

impl SqlDiag {
  /// Builds a diagnostic carrying only a SQLSTATE and primary message.
  #[must_use]
  pub fn new(sqlstate: &'static str, message: impl Into<String>) -> Self {
    Self {
      sqlstate,
      message: message.into(),
      detail: None,
      hint: None,
      position: None,
      schema: None,
      table: None,
      column: None,
      datatype: None,
      constraint: None,
    }
  }

  /// Attaches a detailed message line.
  #[must_use]
  pub fn with_detail(mut self, detail: impl Into<String>) -> Self {
    self.detail = Some(detail.into());
    self
  }

  /// Attaches a hint line.
  #[must_use]
  pub fn with_hint(mut self, hint: impl Into<String>) -> Self {
    self.hint = Some(hint.into());
    self
  }

  /// Attaches a one-based character position.
  #[must_use]
  pub const fn with_position(mut self, position: u32) -> Self {
    self.position = Some(position);
    self
  }

  /// Attaches the schema, table and column of the offending object.
  ///
  /// Empty strings are ignored so callers can pass `""` for absent fields.
  #[must_use]
  pub fn with_object(mut self, schema: &str, table: &str, column: &str) -> Self {
    self.schema = non_empty(schema);
    self.table = non_empty(table);
    self.column = non_empty(column);
    self
  }

  /// Sets the schema name.
  #[must_use]
  pub fn with_schema(mut self, schema: impl Into<String>) -> Self {
    self.schema = Some(schema.into());
    self
  }

  /// Sets the table name.
  #[must_use]
  pub fn with_table(mut self, table: impl Into<String>) -> Self {
    self.table = Some(table.into());
    self
  }

  /// Sets the column name.
  #[must_use]
  pub fn with_column(mut self, column: impl Into<String>) -> Self {
    self.column = Some(column.into());
    self
  }

  /// Sets the datatype name.
  #[must_use]
  pub fn with_datatype(mut self, datatype: impl Into<String>) -> Self {
    self.datatype = Some(datatype.into());
    self
  }

  /// Sets the constraint name.
  #[must_use]
  pub fn with_constraint(mut self, constraint: impl Into<String>) -> Self {
    self.constraint = Some(constraint.into());
    self
  }
}

/// Converts a string to `Some` unless it is empty.
fn non_empty(text: &str) -> Option<String> {
  if text.is_empty() {
    None
  } else {
    Some(String::from(text))
  }
}
