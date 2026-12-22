//! Projection of committed metadata CDC rows onto targeted cache invalidations.
//!
//! The infra core is the only subscriber and watches the reserved metadata
//! window. Every committed object event is projected into one targeted `Copy`
//! invalidation message that the mesh broadcasts to SQL worker cores.

use anydb_base::KeyRange;
use anydb_spi_kv::CdcEvent;

use crate::{
  cache::CatalogInvalidation,
  key::{
    META_OBJECT_TABLE_END, SYS_META_DB, SYS_META_NAME, SYS_META_OBJ, SYS_META_OID, SYS_META_SCHEMA,
    SYS_META_VIEW, SYS_SCHEMA_DIFF, SYS_SCHEMA_VER, is_meta_table, meta_stream_range, parse_db_key,
    parse_meta_object_key, parse_obj_key, parse_oid_db_key, parse_schema_key, parse_schema_ver_key,
    table_id_of,
  },
  model::{ObjHeader, SchemaDiff},
};

/// CDC meta-stream helper.
///
/// The infra core is the only subscriber and watches the reserved metadata
/// window. Every committed object event is projected into one targeted `Copy`
/// invalidation message that the mesh broadcasts to SQL worker cores.
pub struct MetaStream;

impl MetaStream {
  /// Observed key range of every system metadata table.
  #[inline]
  pub fn range() -> KeyRange {
    meta_stream_range()
  }

  /// Projects one committed CDC event into an invalidation message.
  pub fn invalidation(event: &CdcEvent) -> Option<CatalogInvalidation> {
    Self::invalidation_of(&event.key, event.val.as_deref().unwrap_or(&[]))
  }

  /// Projects one committed key/value pair into a targeted invalidation.
  ///
  /// This is the allocation-free form shared by the CDC pipeline and the wire
  /// event projection, so neither caller has to rebuild a full `CdcEvent`.
  /// Rows that do not address a cached table produce `None` instead of a
  /// cluster-wide wipe.
  pub fn invalidation_of(key: &[u8], value: &[u8]) -> Option<CatalogInvalidation> {
    let table_id = table_id_of(key)?;
    if !is_meta_table(table_id) {
      return None;
    }
    match table_id {
      SYS_META_OBJ => {
        // A delete carries no value; epoch zero still forces the entry out.
        let new_epoch = ObjHeader::decode(value).map_or(0, |header| header.catalog_epoch);
        let (org_id, db_id, schema_id, logical_table) = parse_obj_key(key)?;
        Some(CatalogInvalidation::Table {
          org_id,
          db_id,
          schema_id,
          table_id: logical_table,
          new_epoch,
        })
      }
      SYS_META_DB => {
        let (org_id, db_id) = parse_db_key(key)?;
        Some(CatalogInvalidation::database(org_id, db_id))
      }
      SYS_META_SCHEMA => {
        let (org_id, db_id, schema_id) = parse_schema_key(key)?;
        Some(CatalogInvalidation::schema(org_id, db_id, schema_id))
      }
      SYS_META_OID => {
        let (org_id, db_id) = parse_oid_db_key(key)?;
        Some(CatalogInvalidation::database(org_id, db_id))
      }
      SYS_SCHEMA_VER => {
        let (org_id, db_id) = parse_schema_ver_key(key)?;
        Some(CatalogInvalidation::database(org_id, db_id))
      }
      SYS_SCHEMA_DIFF => {
        let diff = SchemaDiff::decode(value).ok()?;
        Some(CatalogInvalidation::Table {
          org_id: diff.org_id.get(),
          db_id: diff.db_id.get(),
          schema_id: diff.schema_id.get(),
          table_id: diff.table_id.get(),
          new_epoch: diff.version,
        })
      }
      SYS_META_VIEW..META_OBJECT_TABLE_END => {
        let (org_id, db_id, schema_id, _) = parse_meta_object_key(table_id, key)?;
        Some(CatalogInvalidation::schema(org_id, db_id, schema_id))
      }
      SYS_META_NAME => None,
      // Org and role identity rows live in the org control plane and do
      // not address the table cache.
      _ => None,
    }
  }
}
