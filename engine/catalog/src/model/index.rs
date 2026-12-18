//! Secondary index descriptors and their physical families.

use anydb_base::{ColId, IndexId};
use hipstr::LocalHipStr;

use super::table::SchemaState;
use crate::error::{Error, Result};

/// Lifecycle of one secondary index during online DDL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, strum::FromRepr)]
#[repr(u8)]
pub enum IndexState {
  /// Not present in the catalog.
  Absent = 0,
  /// Old rows may still read it; new writes only delete.
  DeleteOnly = 1,
  /// New writes maintain it; the optimizer cannot see it yet.
  WriteOnly = 2,
  /// New writes maintain it while historical rows are backfilled.
  WriteReorg = 3,
  /// Visible to the optimizer and fully maintained.
  #[default]
  Public = 4,
}

impl IndexState {
  /// Whether the optimizer may use the index.
  #[inline]
  pub const fn is_public(self) -> bool {
    matches!(self, Self::Public)
  }

  /// Whether a DML insert or update must maintain the index.
  #[inline]
  pub const fn maintains_write(self) -> bool {
    matches!(self, Self::WriteOnly | Self::WriteReorg | Self::Public)
  }

  /// Whether a DML delete must remove index entries.
  #[inline]
  pub const fn maintains_delete(self) -> bool {
    matches!(
      self,
      Self::DeleteOnly | Self::WriteOnly | Self::WriteReorg | Self::Public
    )
  }

  /// Whether an online backfill may run in this state.
  #[inline]
  pub const fn permits_backfill(self) -> bool {
    matches!(self, Self::WriteOnly | Self::WriteReorg)
  }

  /// Next state of the forward-only online DDL pipeline.
  #[inline]
  pub const fn next(self) -> Option<Self> {
    match self {
      Self::Absent => Some(Self::DeleteOnly),
      Self::DeleteOnly => Some(Self::WriteOnly),
      Self::WriteOnly => Some(Self::WriteReorg),
      Self::WriteReorg => Some(Self::Public),
      Self::Public => None,
    }
  }

  /// Raw discriminant.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }

  /// Shared lifecycle projection of a column or index.
  #[inline]
  pub const fn schema_state(self) -> SchemaState {
    match self {
      Self::Absent => SchemaState::Absent,
      Self::DeleteOnly => SchemaState::DeleteOnly,
      Self::WriteOnly => SchemaState::WriteOnly,
      Self::WriteReorg => SchemaState::WriteReorg,
      Self::Public => SchemaState::Public,
    }
  }
}

/// Physical index family and its protocol-agnostic configuration.
///
/// The family travels with the descriptor instead of a detached `Vec<u8>`, so a
/// GIN tokenizer or HNSW metric can never be attached to a B-tree index and the
/// DDL executor reads one self-describing value.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum IndexKind {
  /// Ordered B-tree index.
  #[default]
  BTree,
  /// Inverted GIN index with its tokenizer configuration.
  Gin {
    /// Family-specific bytes owned by the GIN implementation.
    raw: Vec<u8>,
  },
  /// Hierarchical navigable small-world vector index.
  Hnsw {
    /// Family-specific bytes owned by the HNSW implementation.
    raw: Vec<u8>,
  },
}

impl IndexKind {
  /// Raw discriminant stored in the encoded descriptor.
  #[inline]
  pub const fn tag(&self) -> u8 {
    match self {
      Self::BTree => 0,
      Self::Gin { .. } => 1,
      Self::Hnsw { .. } => 2,
    }
  }

  /// Family-specific configuration bytes; empty for a B-tree.
  #[inline]
  pub fn raw(&self) -> &[u8] {
    match self {
      Self::BTree => &[],
      Self::Gin { raw } | Self::Hnsw { raw } => raw,
    }
  }

  /// Builds a family from its raw tag and configuration.
  pub fn from_tag_raw(tag: u8, raw: Vec<u8>) -> Result<Self> {
    match tag {
      0 if raw.is_empty() => Ok(Self::BTree),
      0 => Err(Error::CorruptValue),
      1 => Ok(Self::Gin { raw }),
      2 => Ok(Self::Hnsw { raw }),
      _ => Err(Error::CorruptValue),
    }
  }
}

/// Optional collation and operator class qualifiers for one index key column.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IndexKeyAttr {
  /// Lower-cased collation name, or empty for column default.
  pub collation: LocalHipStr<'static>,
  /// Lower-cased operator class name, or empty for type default.
  pub opclass: LocalHipStr<'static>,
}

impl IndexKeyAttr {
  /// Builds an index key attribute descriptor.
  pub fn new(collation: &str, opclass: &str) -> Self {
    Self {
      collation: LocalHipStr::from(collation),
      opclass: LocalHipStr::from(opclass),
    }
  }

  /// Whether both collation and operator class use defaults.
  pub fn is_default(&self) -> bool {
    self.collation.is_empty() && self.opclass.is_empty()
  }
}

/// One `pg_index` row plus the maintenance facts the index layer needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexMeta {
  /// Index identifier.
  pub index_id: IndexId,
  /// Index name.
  pub name: LocalHipStr<'static>,
  /// PostgreSQL OID.
  pub pg_oid: u32,
  /// Key columns, in index order.
  pub key_col_li: Vec<ColId>,
  /// Optional collation/opclass qualifiers aligned with `key_col_li` (empty when all default).
  pub key_attr_li: Vec<IndexKeyAttr>,
  /// Non-key `INCLUDE` columns.
  pub include_col_li: Vec<ColId>,
  /// Whether the index enforces uniqueness.
  pub unique: bool,
  /// Whether `NULL` compares equal inside the unique constraint.
  pub nulls_not_distinct: bool,
  /// Serialized expression key bytes; replaces the column list when present.
  pub expr_raw: Option<Vec<u8>>,
  /// Serialized partial-index predicate bytes.
  pub pred_raw: Option<Vec<u8>>,
  /// Online lifecycle state.
  pub state: IndexState,
  /// Physical index family and its configuration.
  pub kind: IndexKind,
}

impl IndexMeta {
  /// Builds a plain B-tree index over `key_col_li`.
  pub fn new(index_id: IndexId, name: &str, pg_oid: u32, key_col_li: Vec<ColId>) -> Self {
    Self {
      index_id,
      name: LocalHipStr::from(name),
      pg_oid,
      key_col_li,
      key_attr_li: Vec::new(),
      include_col_li: Vec::new(),
      unique: false,
      nulls_not_distinct: false,
      expr_raw: None,
      pred_raw: None,
      state: IndexState::Public,
      kind: IndexKind::BTree,
    }
  }

  /// Selects the physical index family.
  #[must_use]
  pub fn with_kind(mut self, kind: IndexKind) -> Self {
    self.kind = kind;
    self
  }

  /// Whether the index is a plain B-tree.
  #[inline]
  pub fn is_btree(&self) -> bool {
    matches!(self.kind, IndexKind::BTree)
  }
}
