//! Compile-time schema metadata emitted by the Rust renderer.

use anydb_base::ColId;

/// Kind of one FDL declaration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForyDeclKind {
  /// `message` declaration.
  Message,
  /// `enum` declaration.
  Enum,
  /// `union` declaration.
  Union,
}

/// Compile-time description of one field, enum value or union case.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForyFieldMeta {
  /// Fory tag id.
  pub tag: u32,
  /// Declared name.
  pub name: &'static str,
  /// FDL type expression with its field modifiers.
  pub type_desc: &'static str,
  /// Fory wire type id.
  pub wire_id: u32,
  /// Whether the value is nullable.
  pub optional: bool,
}

impl ForyFieldMeta {
  /// Column identifier for a message field tag.
  ///
  /// Enum values and union cases reuse [`Self::tag`] for their ordinal or case
  /// id, which is not a table column and must not be passed to the catalog.
  pub const fn col_id(&self) -> ColId {
    ColId::new(self.tag)
  }
}

/// Compile-time description of one declaration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForySchemaMeta {
  /// Declared type id, or the generated fallback id.
  pub type_id: u32,
  /// Declared name.
  pub name: &'static str,
  /// Declaration kind.
  pub kind: ForyDeclKind,
  /// Declared fields, enum values or union cases in source order.
  pub field_li: &'static [ForyFieldMeta],
}

impl ForySchemaMeta {
  /// Looks up one entry by its Fory tag id.
  pub fn field_by_tag(&self, tag: u32) -> Option<&ForyFieldMeta> {
    self.field_li.iter().find(|field| field.tag == tag)
  }
}
