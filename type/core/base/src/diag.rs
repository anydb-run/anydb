//! Protocol-neutral diagnostics crossing every layer.
//!
//! [`SqlDiag`] carries the ten standard fields a SQL server exposes to a
//! client: SQLSTATE, message, detail, hint, statement position, schema, table,
//! column, datatype and constraint. Wire protocols map these fields onto their
//! own error messages without the shared base knowing PostgreSQL wording.
//!
//! Every text field uses [`LocalHipStr`] so short static messages stay inline
//! on the stack instead of allocating a `String`.

use hipstr::LocalHipStr;

/// PostgreSQL name for the shared SQL diagnostic carrier.
pub type PgDiag = SqlDiag;

/// One protocol-neutral SQL diagnostic payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlDiag {
  /// Five-character SQLSTATE.
  pub sqlstate: &'static str,
  /// Primary message.
  pub message: LocalHipStr<'static>,
  /// Detail line.
  pub detail: Option<LocalHipStr<'static>>,
  /// Hint line.
  pub hint: Option<LocalHipStr<'static>>,
  /// One-based character position inside the statement.
  pub position: Option<u32>,
  /// Schema name.
  pub schema: Option<LocalHipStr<'static>>,
  /// Table name.
  pub table: Option<LocalHipStr<'static>>,
  /// Column name.
  pub column: Option<LocalHipStr<'static>>,
  /// Datatype name.
  pub datatype: Option<LocalHipStr<'static>>,
  /// Constraint name.
  pub constraint: Option<LocalHipStr<'static>>,
}

impl SqlDiag {
  /// Builds a diagnostic carrying only a SQLSTATE and primary message.
  #[must_use]
  pub fn new(sqlstate: &'static str, message: impl Into<LocalHipStr<'static>>) -> Self {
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
  pub fn with_detail(mut self, detail: impl Into<LocalHipStr<'static>>) -> Self {
    self.detail = Some(detail.into());
    self
  }

  /// Attaches a hint line.
  #[must_use]
  pub fn with_hint(mut self, hint: impl Into<LocalHipStr<'static>>) -> Self {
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
  pub fn with_schema(mut self, schema: impl Into<LocalHipStr<'static>>) -> Self {
    self.schema = Some(schema.into());
    self
  }

  /// Sets the table name.
  #[must_use]
  pub fn with_table(mut self, table: impl Into<LocalHipStr<'static>>) -> Self {
    self.table = Some(table.into());
    self
  }

  /// Sets the column name.
  #[must_use]
  pub fn with_column(mut self, column: impl Into<LocalHipStr<'static>>) -> Self {
    self.column = Some(column.into());
    self
  }

  /// Sets the datatype name.
  #[must_use]
  pub fn with_datatype(mut self, datatype: impl Into<LocalHipStr<'static>>) -> Self {
    self.datatype = Some(datatype.into());
    self
  }

  /// Sets the constraint name.
  #[must_use]
  pub fn with_constraint(mut self, constraint: impl Into<LocalHipStr<'static>>) -> Self {
    self.constraint = Some(constraint.into());
    self
  }
}

/// Converts a borrowed string to `Some` unless it is empty.
fn non_empty(text: &str) -> Option<LocalHipStr<'static>> {
  if text.is_empty() {
    None
  } else {
    Some(LocalHipStr::from(text))
  }
}
