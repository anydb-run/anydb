//! Canonical PostgreSQL error constructors.
//!
//! [`PgErr`] carries the hand-written diagnostic builders that encode
//! PostgreSQL's exact wording for common failures. The protocol-neutral
//! [`PgDiag`] type holds the fields; this module only supplies
//! the PostgreSQL-specific message text.

use anydb_base::{
  PgDiag, SQLSTATE_DUPLICATE_TABLE, SQLSTATE_INVALID_COLUMN_REFERENCE, SQLSTATE_SYNTAX_ERROR,
  SQLSTATE_UNDEFINED_TABLE,
};

/// Canonical PostgreSQL 19 error constructors.
pub struct PgErr;

impl PgErr {
  /// `42P01 relation "<name>" does not exist`.
  #[must_use]
  pub fn relation_does_not_exist(name: &str) -> PgDiag {
    PgDiag::new(
      SQLSTATE_UNDEFINED_TABLE,
      format!("relation \"{name}\" does not exist"),
    )
    .with_table(name)
  }

  /// `42P07 relation "<name>" already exists`.
  #[must_use]
  pub fn relation_already_exists(name: &str) -> PgDiag {
    PgDiag::new(
      SQLSTATE_DUPLICATE_TABLE,
      format!("relation \"{name}\" already exists"),
    )
    .with_table(name)
  }

  /// `42601 ON CONFLICT DO SELECT requires a RETURNING clause`.
  #[must_use]
  pub fn on_conflict_select_requires_returning() -> PgDiag {
    PgDiag::new(
      SQLSTATE_SYNTAX_ERROR,
      "ON CONFLICT DO SELECT requires a RETURNING clause",
    )
  }

  /// `42P10 there is no unique or exclusion constraint matching the ON CONFLICT specification`.
  #[must_use]
  pub fn on_conflict_no_matching_constraint() -> PgDiag {
    PgDiag::new(
      SQLSTATE_INVALID_COLUMN_REFERENCE,
      "there is no unique or exclusion constraint matching the ON CONFLICT specification",
    )
  }
}
