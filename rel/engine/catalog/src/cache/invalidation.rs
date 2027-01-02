//! Cached table descriptors and cross-core invalidation payloads.

use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId};
use anydb_cdc::InvalidationKey;

use crate::model::{TableExtList, TableKey, TableMeta};

/// One cached table descriptor and its dialect extensions.
#[derive(Debug, Clone, PartialEq)]
pub struct CachedTable {
  /// Core table descriptor.
  pub meta: Rc<TableMeta>,
  /// Optional dialect extension records.
  pub ext_li: TableExtList,
}

impl CachedTable {
  /// Wraps one descriptor and its extensions.
  #[inline]
  pub fn new(meta: TableMeta, ext_li: TableExtList) -> Self {
    Self {
      meta: Rc::new(meta),
      ext_li,
    }
  }
}

/// Cross-core invalidation payload.
///
/// Every variant carries only plain integers, so one message is a `Copy` POD
/// that crosses `hio` mesh channels without any allocator or atomic
/// involvement. A database or schema change never degenerates into a
/// cluster-wide `table_id = 0` wipe of unrelated entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CatalogInvalidation {
  /// Every cached descriptor is stale.
  All {
    /// Catalog epoch carried by the committed event.
    new_epoch: u64,
  },
  /// One table descriptor changed.
  Table {
    /// Org identifier.
    org_id: u64,
    /// Database identifier.
    db_id: u64,
    /// Schema identifier.
    schema_id: u64,
    /// Table identifier.
    table_id: u64,
    /// Catalog epoch carried by the committed event.
    new_epoch: u64,
  },
  /// One schema and every object below it changed.
  Schema {
    /// Org identifier.
    org_id: u64,
    /// Database identifier.
    db_id: u64,
    /// Schema identifier.
    schema_id: u64,
  },
  /// One database and every object below it changed.
  Database {
    /// Org identifier.
    org_id: u64,
    /// Database identifier.
    db_id: u64,
  },
  /// Org control-plane identity changed.
  ///
  /// A role, membership or database row change is visible to every SQL worker
  /// core, so a sibling core that already cached this org must drop its
  /// descriptors even though the issuing core never touches it directly.
  Org {
    /// Org identifier.
    org_id: u64,
  },
}

impl CatalogInvalidation {
  /// Object identity this message invalidates, if it targets one table.
  #[inline]
  pub fn table_key(self) -> Option<TableKey> {
    match self {
      Self::Table {
        org_id,
        db_id,
        schema_id,
        table_id,
        ..
      } => Some(TableKey {
        org_id,
        db_id,
        schema_id,
        table_id,
      }),
      Self::All { .. } | Self::Schema { .. } | Self::Database { .. } | Self::Org { .. } => None,
    }
  }

  /// Projects this catalog invalidation onto its compact CDC wire [`InvalidationKey`].
  #[inline]
  pub fn to_invalidation_key(self) -> InvalidationKey {
    match self {
      Self::All { .. } => InvalidationKey::All,
      Self::Table {
        org_id,
        db_id,
        schema_id,
        table_id,
        new_epoch,
      } => InvalidationKey::Table {
        org_id: OrgId::new(org_id),
        db_id: DatabaseId::new(db_id),
        schema_id: SchemaId::new(schema_id),
        table_id: TableId::new(table_id),
        new_epoch,
      },
      Self::Schema {
        org_id,
        db_id,
        schema_id,
      } => InvalidationKey::Schema {
        org_id: OrgId::new(org_id),
        db_id: DatabaseId::new(db_id),
        schema_id: SchemaId::new(schema_id),
      },
      Self::Database { org_id, db_id } => InvalidationKey::Database {
        org_id: OrgId::new(org_id),
        db_id: DatabaseId::new(db_id),
      },
      Self::Org { org_id } => InvalidationKey::Org {
        org_id: OrgId::new(org_id),
      },
    }
  }

  /// Builds a message from one changed table.
  #[inline]
  pub fn from_table(key: TableKey, new_epoch: u64) -> Self {
    Self::Table {
      org_id: key.org_id,
      db_id: key.db_id,
      schema_id: key.schema_id,
      table_id: key.table_id,
      new_epoch,
    }
  }

  /// Builds a message for one schema.
  #[inline]
  pub fn schema(org_id: u64, db_id: u64, schema_id: u64) -> Self {
    Self::Schema {
      org_id,
      db_id,
      schema_id,
    }
  }

  /// Builds a message for one database.
  #[inline]
  pub fn database(org_id: u64, db_id: u64) -> Self {
    Self::Database { org_id, db_id }
  }

  /// Builds a message for one org control-plane change.
  #[inline]
  pub fn org(org_id: u64) -> Self {
    Self::Org { org_id }
  }

  /// Whether this message clears the whole cache.
  #[inline]
  pub fn is_clear_all(self) -> bool {
    matches!(self, Self::All { .. })
  }
}
