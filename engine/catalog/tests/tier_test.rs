//! Reserved system ranges and the canonical single-format metadata round-trip.

use std::error::Error;

use anydb_base::{
  ColId, DatabaseId, IndexId, RoleId, SchemaId, ScopeId, SqlType, StorageEpoch, StorageTier,
  TableId, TenantId, TierPolicy, TierWritePolicy, TimeoutCeiling, Tso,
};
use anydb_catalog::{
  ColumnMeta, DatabaseMeta, FIRST_USER_OID, IndexKeyAttr, IndexMeta, OBJ_HEADER_LEN,
  ReplicaIdentity, SYS_NODE_LEASE, SYS_SCHEMA_DIFF, SYS_SCHEMA_VER, TableMeta, is_meta_key,
  is_system_key, node_lease_key, repl_slot_key, repl_snapshot_key,
};

fn table_key(table_id: i64) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&anydb_tuple::encode_i64(table_id));
  key.extend_from_slice(b"_r");
  key
}

fn table_meta(policy: TierPolicy) -> TableMeta {
  TableMeta {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024,
    scope_id: Some(ScopeId::new(5)),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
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
  for key in [repl_slot_key(1, 2, 9), repl_snapshot_key(1, 2, 9)] {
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
  assert_eq!(raw[OBJ_HEADER_LEN], 2);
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
    timeout_ceiling: TimeoutCeiling::strict_multi_tenant(),
    max_conn: 40,
    is_template: false,
    allow_connections: true,
  };
  assert_eq!(DatabaseMeta::decode(&db.encode()?)?, db);
  Ok(())
}

#[test]
fn truncated_table_value_is_rejected_before_allocation() -> Result<(), Box<dyn Error>> {
  let meta = table_meta(COLD);
  let raw = meta.encode(11)?;
  assert!(TableMeta::decode(&raw[..raw.len() - 1]).is_err());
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
fn database_legacy_bytes_default_to_connectable_non_template() -> Result<(), Box<dyn Error>> {
  let mut raw = base_database().encode()?;
  // Legacy rows end before the flags byte.
  raw.pop();
  let decoded = DatabaseMeta::decode(&raw)?;
  assert!(!decoded.is_template);
  assert!(decoded.allow_connections);
  Ok(())
}

#[test]
fn database_reserved_flag_bits_are_rejected() -> Result<(), Box<dyn Error>> {
  let mut raw = base_database().encode()?;
  let last = raw.len() - 1;
  raw[last] |= 0b0000_0100;
  assert!(DatabaseMeta::decode(&raw).is_err());
  Ok(())
}
