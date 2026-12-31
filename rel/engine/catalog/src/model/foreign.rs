//! First-class foreign-key descriptors shared by every engine.

use core::num::NonZeroU32;

use anydb_base::{ColId, SchemaId, TableId};
use hipstr::LocalHipStr;

/// Referential action of one foreign key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, strum::FromRepr)]
#[repr(u8)]
pub enum FkAction {
  /// Reject the operation without an explicit rule.
  #[default]
  NoAction = 0,
  /// Reject the operation immediately.
  Restrict = 1,
  /// Propagate the operation to referencing rows.
  Cascade = 2,
  /// Set referencing columns to `NULL`.
  SetNull = 3,
  /// Set referencing columns to their default.
  SetDefault = 4,
}

impl FkAction {
  /// PostgreSQL `confdeltype`/`confupdtype` character.
  #[inline]
  pub const fn as_char(self) -> char {
    match self {
      Self::NoAction => 'a',
      Self::Restrict => 'r',
      Self::Cascade => 'c',
      Self::SetNull => 'n',
      Self::SetDefault => 'd',
    }
  }
}

/// `confmatchtype` of one foreign key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, strum::FromRepr)]
#[repr(u8)]
pub enum FkMatch {
  /// `MATCH FULL`.
  Full = 0,
  /// `MATCH PARTIAL`.
  Partial = 1,
  /// `MATCH SIMPLE`, the default.
  #[default]
  Simple = 2,
}

/// One `pg_constraint` foreign key with its referenced identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKeyMeta {
  /// Constraint name.
  pub name: LocalHipStr<'static>,
  /// PostgreSQL constraint OID (`0` when the caller has not allocated one).
  pub pg_oid: u32,
  /// Direct parent constraint for a partition copy. Local foreign keys have none.
  pub parent_oid: Option<NonZeroU32>,
  /// Referenced schema; the org and database are the owning table's.
  pub ref_schema_id: SchemaId,
  /// Referenced logical table.
  pub ref_table_id: TableId,
  /// Referencing columns.
  pub col_li: Vec<ColId>,
  /// Referenced columns, aligned with `col_li`.
  pub ref_col_li: Vec<ColId>,
  /// Action applied when the referenced row is deleted.
  pub on_delete: FkAction,
  /// Action applied when the referenced key changes.
  pub on_update: FkAction,
  /// Match type of a composite key.
  pub match_type: FkMatch,
  /// Whether the constraint may be deferred.
  pub deferrable: bool,
  /// Whether the constraint starts deferred.
  pub initially_deferred: bool,
}

impl ForeignKeyMeta {
  /// Builds one single-column foreign key.
  pub fn new(name: &str, ref_schema_id: SchemaId, ref_table_id: TableId) -> Self {
    Self {
      name: LocalHipStr::from(name),
      pg_oid: 0,
      parent_oid: None,
      ref_schema_id,
      ref_table_id,
      col_li: Vec::new(),
      ref_col_li: Vec::new(),
      on_delete: FkAction::NoAction,
      on_update: FkAction::NoAction,
      match_type: FkMatch::Simple,
      deferrable: false,
      initially_deferred: false,
    }
  }
}
