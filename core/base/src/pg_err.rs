//! PostgreSQL 19 wire diagnostics.
//!
//! [`PgDiag`] mirrors the PostgreSQL v3 `ErrorResponse` fields the server
//! sends on the wire: `C` (SQLSTATE), `M` (message), `D` (detail), `H` (hint),
//! `P` (position), `s` (schema), `t` (table), `c` (column), `n` (datatype)
//! and `d` (constraint). Every crate maps its own failure to this shape so a
//! client observes PostgreSQL's exact wording instead of an internal string.
//!
//! The generated SQLSTATE catalogue and message-template rules live in the
//! `pg_err_gen` module; this module re-exports them and adds the hand-written
//! builders and canonical constructors.

pub use crate::pg_err_gen::*;

/// One PostgreSQL `ErrorResponse` payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgDiag {
  /// Five-character SQLSTATE (`C`).
  pub sqlstate: &'static str,
  /// Primary message (`M`).
  pub message: String,
  /// Detail line (`D`).
  pub detail: Option<String>,
  /// Hint line (`H`).
  pub hint: Option<String>,
  /// One-based character position inside the statement (`P`).
  pub position: Option<u32>,
  /// Schema name (`s`).
  pub schema: Option<String>,
  /// Table name (`t`).
  pub table: Option<String>,
  /// Column name (`c`).
  pub column: Option<String>,
  /// Datatype name (`n`).
  pub datatype: Option<String>,
  /// Constraint name (`d`).
  pub constraint: Option<String>,
}

impl PgDiag {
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

  /// Attaches a `DETAIL` line.
  #[must_use]
  pub fn with_detail(mut self, detail: impl Into<String>) -> Self {
    self.detail = Some(detail.into());
    self
  }

  /// Attaches a `HINT` line.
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

  /// `42P07 relation "<name>" already exists`.
  #[must_use]
  pub fn relation_already_exists(name: &str) -> Self {
    Self::new(
      SQLSTATE_DUPLICATE_TABLE,
      format!("relation \"{name}\" already exists"),
    )
    .with_table(name)
  }

  /// `42703 column "<name>" does not exist`.
  #[must_use]
  pub fn column_does_not_exist(name: &str) -> Self {
    Self::new(
      SQLSTATE_UNDEFINED_COLUMN,
      format!("column \"{name}\" does not exist"),
    )
    .with_column(name)
  }

  /// `22012 division by zero`.
  #[must_use]
  pub fn division_by_zero() -> Self {
    Self::new(SQLSTATE_DIVISION_BY_ZERO, "division by zero")
  }

  /// `42601 ON CONFLICT DO SELECT requires a RETURNING clause`.
  #[must_use]
  pub fn on_conflict_select_requires_returning() -> Self {
    Self::new(
      SQLSTATE_SYNTAX_ERROR,
      "ON CONFLICT DO SELECT requires a RETURNING clause",
    )
  }

  /// `42601 ON CONFLICT DO SELECT requires inference specification or constraint name`.
  #[must_use]
  pub fn on_conflict_select_requires_inference() -> Self {
    Self::new(
      SQLSTATE_SYNTAX_ERROR,
      "ON CONFLICT DO SELECT requires inference specification or constraint name",
    )
    .with_hint("For example, ON CONFLICT (column_name).")
  }

  /// `42809 ON CONFLICT DO SELECT not supported with exclusion constraints`.
  #[must_use]
  pub fn on_conflict_select_exclusion() -> Self {
    Self::new(
      SQLSTATE_WRONG_OBJECT_TYPE,
      "ON CONFLICT DO SELECT not supported with exclusion constraints",
    )
  }

  /// `42P10 there is no unique or exclusion constraint matching the ON CONFLICT specification`.
  #[must_use]
  pub fn on_conflict_no_matching_constraint() -> Self {
    Self::new(
      SQLSTATE_INVALID_COLUMN_REFERENCE,
      "there is no unique or exclusion constraint matching the ON CONFLICT specification",
    )
  }

  /// `42P01 invalid reference to FROM-clause entry for table "excluded"`.
  #[must_use]
  pub fn returning_excluded_reference() -> Self {
    Self::new(
      SQLSTATE_UNDEFINED_TABLE,
      "invalid reference to FROM-clause entry for table \"excluded\"",
    )
    .with_detail(
      "There is an entry for table \"excluded\", but it cannot be referenced from this part of the query.",
    )
    .with_table("excluded")
  }

  /// `21000 ON CONFLICT DO SELECT command cannot affect row a second time`.
  #[must_use]
  pub fn on_conflict_select_affects_row_twice() -> Self {
    Self::new(
      SQLSTATE_CARDINALITY_VIOLATION,
      "ON CONFLICT DO SELECT command cannot affect row a second time",
    )
    .with_hint(
      "Ensure that no rows proposed for insertion within the same command have duplicate constrained values.",
    )
  }

  /// `42601 OLD cannot be specified multiple times`.
  #[must_use]
  pub fn returning_old_twice() -> Self {
    Self::new(
      SQLSTATE_SYNTAX_ERROR,
      "OLD cannot be specified multiple times",
    )
  }

  /// `42601 NEW cannot be specified multiple times`.
  #[must_use]
  pub fn returning_new_twice() -> Self {
    Self::new(
      SQLSTATE_SYNTAX_ERROR,
      "NEW cannot be specified multiple times",
    )
  }

  /// `42601 table name "<name>" specified more than once`.
  #[must_use]
  pub fn duplicate_returning_alias(name: &str) -> Self {
    Self::new(
      SQLSTATE_SYNTAX_ERROR,
      format!("table name \"{name}\" specified more than once"),
    )
    .with_table(name)
  }

  /// `23505 duplicate key value violates unique constraint "<name>"`.
  #[must_use]
  pub fn duplicate_key(constraint: &str) -> Self {
    Self::new(
      SQLSTATE_UNIQUE_VIOLATION,
      format!("duplicate key value violates unique constraint \"{constraint}\""),
    )
    .with_constraint(constraint)
  }

  /// `23P01 conflicting key value violates exclusion constraint "<name>"`.
  #[must_use]
  pub fn exclusion_violation(constraint: &str) -> Self {
    Self::new(
      SQLSTATE_EXCLUSION_VIOLATION,
      format!("conflicting key value violates exclusion constraint \"{constraint}\""),
    )
    .with_constraint(constraint)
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
