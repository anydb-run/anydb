//! Reserved system ranges and the canonical single-format metadata round-trip.

use std::error::Error;

use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, RoleId, SchemaId, StorageEpoch, StorageTier, TableId,
  TierPolicy, TierWritePolicy, TimeoutCeiling, Tso,
};
use anydb_catalog::{
  ColumnMeta, DatabaseMeta, Error as CatalogError, FIRST_USER_OID, IndexKeyAttr, IndexMeta,
  MetaObject, ObjHeader, ReplicaIdentity, Result as CatalogResult, SYS_NODE_LEASE, SYS_SCHEMA_DIFF,
  SYS_SCHEMA_VER, SchemaDiff, SchemaDiffKind, TableMeta, is_meta_key, is_system_key,
  node_lease_key, repl_slot_key, repl_snapshot_key, table_prefix_with,
};
use anydb_spi_type::SqlType;

fn table_key(table_id: i64) -> Vec<u8> {
  table_prefix_with(table_id, 0)
}

fn table_meta(policy: TierPolicy) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 7,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: policy,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

const COLD: TierPolicy = TierPolicy {
  tier: StorageTier::Cold,
  write_policy: TierWritePolicy::ReadOnly,
  cold_after_sec: 3_600,
  cold_watermark_ts: Tso::new(123),
  cold_epoch: StorageEpoch::new(9),
};

#[test]
fn coordination_bookkeeping_is_system_but_not_metadata() {
  // Replication slots are rewritten by every status update, so they are system
  // tables but must stay outside the CDC-observed metadata range.
  for key in [
    repl_slot_key(1, 2, "slot_a"),
    repl_snapshot_key(1, 2, "snap_a"),
  ] {
    assert!(!is_meta_key(&key));
    assert!(is_system_key(&key));
  }
  // The version fence and its diff journal are metadata.
  for table_id in [SYS_SCHEMA_VER, SYS_SCHEMA_DIFF] {
    let key = table_key(table_id);
    assert!(is_meta_key(&key));
    assert!(is_system_key(&key));
  }
  // The node lease is the first coordination table outside the window.
  assert!(!is_meta_key(&table_key(SYS_NODE_LEASE)));
  assert!(is_system_key(&table_key(SYS_NODE_LEASE)));
  let lease = node_lease_key(1);
  assert!(!is_meta_key(&lease));
  assert!(is_system_key(&lease));
}

#[test]
fn table_meta_canonical_format_round_trips_tier_policy() -> Result<(), Box<dyn Error>> {
  let meta = table_meta(COLD);
  let raw = meta.encode(11)?;
  assert_eq!(ObjHeader::decode(&raw)?.catalog_epoch, 11);
  assert_eq!(TableMeta::decode(&raw)?, meta);

  let mut with_attr = meta.clone();
  let mut idx = IndexMeta::new(IndexId::new(9), "idx_attr", 0, vec![ColId::new(1)]);
  idx.key_attr_li = vec![IndexKeyAttr::new("c", "text_pattern_ops")];
  with_attr.index_li.push(idx);
  let raw_attr = with_attr.encode(12)?;
  assert_eq!(TableMeta::decode(&raw_attr)?, with_attr);
  Ok(())
}

#[test]
fn concrete_and_any_array_column_round_trip_losslessly() -> Result<(), Box<dyn Error>> {
  let mut meta = table_meta(TierPolicy::HOT_ONLY);
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "tags", SqlType::TextArray),
    ColumnMeta::new(ColId::new(2), "scores", SqlType::Int4Array),
    ColumnMeta::new(ColId::new(3), "any_arr", SqlType::AnyArray).with_elem_type(SqlType::TimeTz),
  ];
  let raw = meta.encode(13)?;
  let decoded = TableMeta::decode(&raw)?;
  assert_eq!(decoded, meta);
  assert_eq!(decoded.column_li[0].pg_type, SqlType::TextArray);
  assert_eq!(decoded.column_li[1].pg_type, SqlType::Int4Array);
  assert_eq!(decoded.column_li[2].elem_type, Some(SqlType::TimeTz));
  Ok(())
}

#[test]
fn database_round_trip_canonical_value() -> Result<(), Box<dyn Error>> {
  let db = DatabaseMeta {
    pg_oid: 20_000,
    db_id: DatabaseId::new(9),
    owner_role_id: RoleId::new(4),
    name: "app".into(),
    datlocale: "C".into(),
    datlocprovider: 'c',
    encoding: 6,
    collate: "C".into(),
    ctype: "C".into(),
    timeout_ceiling: TimeoutCeiling::strict_multi_org(),
    max_conn: 40,
    is_template: false,
    allow_connections: true,
    phys_extent_li: Vec::new(),
    phys_alloc_cursor: 0,
  };
  assert_eq!(DatabaseMeta::decode(&db.encode()?)?, db);
  Ok(())
}

#[test]
fn truncated_table_value_is_rejected_before_allocation() -> Result<(), Box<dyn Error>> {
  let meta = table_meta(COLD);
  let raw = meta.encode(11)?;
  assert!(matches!(
    TableMeta::decode(&raw[..raw.len() - 1]),
    Err(CatalogError::CorruptValue)
  ));
  Ok(())
}

fn base_database() -> DatabaseMeta {
  DatabaseMeta {
    pg_oid: 16_384,
    db_id: DatabaseId::new(2),
    owner_role_id: RoleId::new(1),
    name: "db".into(),
    datlocale: "C".into(),
    datlocprovider: 'c',
    encoding: 6,
    collate: "C".into(),
    ctype: "C".into(),
    timeout_ceiling: TimeoutCeiling::default(),
    max_conn: 0,
    is_template: false,
    allow_connections: true,
    phys_extent_li: Vec::new(),
    phys_alloc_cursor: 0,
  }
}

#[test]
fn database_flags_round_trip_both_bits() -> Result<(), Box<dyn Error>> {
  let mut db = base_database();
  db.is_template = true;
  db.allow_connections = false;
  let decoded = DatabaseMeta::decode(&db.encode()?)?;
  assert!(decoded.is_template);
  assert!(!decoded.allow_connections);
  Ok(())
}

#[test]
fn database_truncated_bytes_are_rejected() -> Result<(), Box<dyn Error>> {
  let mut raw = base_database().encode()?;
  raw.pop();
  assert!(matches!(
    DatabaseMeta::decode(&raw),
    Err(CatalogError::CorruptValue)
  ));
  Ok(())
}

#[test]
fn database_corrupt_trailer_is_rejected() -> Result<(), Box<dyn Error>> {
  let mut raw = base_database().encode()?;
  raw.push(0xAA);
  assert!(matches!(
    DatabaseMeta::decode(&raw),
    Err(CatalogError::CorruptValue)
  ));
  Ok(())
}

fn assert_corrupt_rejected<T>(raw: &[u8], decode: impl Fn(&[u8]) -> CatalogResult<T>) {
  assert!(matches!(
    decode(&raw[..raw.len().saturating_sub(1)]),
    Err(CatalogError::CorruptValue)
  ));
  let mut with_tail = raw.to_vec();
  with_tail.push(0xFF);
  assert!(matches!(
    decode(&with_tail),
    Err(CatalogError::CorruptValue)
  ));
}

#[test]
fn catalog_values_reject_truncated_and_trailing_frames() -> Result<(), Box<dyn Error>> {
  let meta = table_meta(COLD);
  let raw = meta.encode(11)?;
  assert_eq!(TableMeta::decode(&raw)?, meta);
  assert_corrupt_rejected(&raw, TableMeta::decode);

  let db = base_database();
  let raw = db.encode()?;
  assert_eq!(DatabaseMeta::decode(&raw)?, db);
  assert_corrupt_rejected(&raw, DatabaseMeta::decode);

  let obj = MetaObject {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    object_id: 7,
    name: "v1".into(),
    pg_oid: FIRST_USER_OID,
    version: 1,
    payload: b"select 1".to_vec(),
  };
  let raw = obj.encode()?;
  assert_eq!(MetaObject::decode(&raw)?, obj);
  assert_corrupt_rejected(&raw, MetaObject::decode);

  let diff = SchemaDiff {
    version: 5,
    kind: SchemaDiffKind::Alter,
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    old_schema_id: None,
    table_id: TableId::new(4),
    old_table_id: None,
    payload: b"diff".to_vec(),
  };
  let raw = diff.encode()?;
  assert_eq!(SchemaDiff::decode(&raw)?, diff);
  assert_corrupt_rejected(&raw, SchemaDiff::decode);
  Ok(())
}
