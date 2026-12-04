//! Reserved system ranges and the `FORMAT_V1` to `FORMAT_V2` metadata upgrade.

use std::error::Error;

use anydb_base::{
  ColId, DatabaseId, IndexId, RoleId, SchemaId, ScopeId, SqlType, StorageEpoch, StorageTier,
  TableId, TenantId, TierPolicy, TierWritePolicy, TimeoutCeiling, Tso,
};
use anydb_catalog::{
  ColumnMeta, DatabaseMeta, FIRST_USER_OID, IndexKeyAttr, IndexMeta, OBJ_HEADER_LEN,
  ReplicaIdentity, TableMeta, TenantMeta, is_meta_key, is_system_key, repl_slot_key,
  repl_snapshot_key, usage_bucket_key, usage_current_key, usage_lease_key, usage_table_key,
};

const FORMAT_V1: u8 = 1;
const FORMAT_V2: u8 = 2;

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
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: Vec::new(),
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
fn usage_counters_are_system_but_not_metadata() {
  for key in [
    usage_current_key(1, 2, 3),
    usage_bucket_key(1, 2, 10, 3),
    usage_table_key(1, 2, 4, 3),
    usage_lease_key(1, 2, 3),
  ] {
    assert!(!is_meta_key(&key));
    assert!(is_system_key(&key));
  }
  // Replication slots stay inside the CDC-observed metadata range.
  for key in [repl_slot_key(1, 2, 9), repl_snapshot_key(1, 2, 9)] {
    assert!(is_meta_key(&key));
    assert!(is_system_key(&key));
  }
  let mut meta = vec![b't'];
  meta.extend_from_slice(&anydb_tuple::encode_i64(13));
  meta.extend_from_slice(b"_r");
  assert!(is_meta_key(&meta));
  assert!(is_system_key(&meta));
  let mut table_64 = vec![b't'];
  table_64.extend_from_slice(&anydb_tuple::encode_i64(64));
  table_64.extend_from_slice(b"_r");
  assert!(!is_meta_key(&table_64));
  assert!(is_system_key(&table_64));
}

#[test]
fn table_meta_format_v2_round_trips_tier_policy() -> Result<(), Box<dyn Error>> {
  let meta = table_meta(COLD);
  let raw = meta.encode(11)?;
  assert_eq!(raw[OBJ_HEADER_LEN], 5);
  assert_eq!(TableMeta::decode(&raw)?, meta);

  let mut with_attr = meta.clone();
  let mut idx = IndexMeta::new(IndexId::new(9), "idx_attr", 0, vec![ColId::new(1)]);
  idx.key_attr_li = vec![IndexKeyAttr::new("c", "text_pattern_ops")];
  with_attr.index_li.push(idx);
  let raw_attr = with_attr.encode(12)?;
  assert_eq!(TableMeta::decode(&raw_attr)?, with_attr);

  // FORMAT_V4 accepts indexes without per-key collation/opclass attributes.
  let mut v4_no_idx = raw.clone();
  v4_no_idx[OBJ_HEADER_LEN] = 4;
  assert_eq!(TableMeta::decode(&v4_no_idx)?, meta);

  // FORMAT_V3 carries the 26-byte tier trailer without the V4 RLS/owner tail (10 bytes).
  let mut legacy_v3 = raw[..raw.len() - 10].to_vec();
  legacy_v3[OBJ_HEADER_LEN] = 3;
  let decoded_v3 = TableMeta::decode(&legacy_v3)?;
  assert_eq!(decoded_v3.tier_policy, COLD);
  assert!(!decoded_v3.rls);
  assert!(!decoded_v3.force_rls);

  // FORMAT_V1 omits both the 26-byte tier trailer and the 10-byte V4 tail.
  let mut legacy = raw[..raw.len() - 36].to_vec();
  legacy[OBJ_HEADER_LEN] = 1;
  let decoded = TableMeta::decode(&legacy)?;
  assert_eq!(decoded.tier_policy, TierPolicy::HOT_ONLY);
  assert_eq!(decoded.table_version, meta.table_version);
  Ok(())
}

#[test]
fn tenant_and_database_legacy_values_fill_new_defaults() -> Result<(), Box<dyn Error>> {
  let tenant = TenantMeta {
    tenant_id: TenantId::new(5),
    name: "acme".into(),
    catalog_epoch: 3,
    timeout_ceiling: TimeoutCeiling::strict_multi_tenant(),
    max_conn: 100,
    require_tls: true,
  };
  let raw = tenant.encode()?;
  assert_eq!(TenantMeta::decode(&raw)?, tenant);

  // FORMAT_V2 predates `max_conn`: it keeps the TLS flag and defaults the cap.
  let mut legacy = raw[..raw.len() - 4].to_vec();
  legacy[0] = FORMAT_V2;
  let decoded = TenantMeta::decode(&legacy)?;
  assert!(decoded.require_tls);
  assert_eq!(decoded.max_conn, 0);

  // FORMAT_V1 predates both the TLS flag and the connection cap.
  let mut legacy = raw[..raw.len() - 5].to_vec();
  legacy[0] = FORMAT_V1;
  let decoded = TenantMeta::decode(&legacy)?;
  assert!(!decoded.require_tls);
  assert_eq!(decoded.max_conn, 0);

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
  };
  let raw = db.encode()?;
  assert_eq!(DatabaseMeta::decode(&raw)?, db);

  // FORMAT_V2 keeps the identity fields but has no ceiling or connection cap.
  let mut legacy = raw[..raw.len() - 52].to_vec();
  legacy[0] = FORMAT_V2;
  let decoded = DatabaseMeta::decode(&legacy)?;
  assert_eq!(decoded.db_id, db.db_id);
  assert_eq!(decoded.owner_role_id, db.owner_role_id);
  assert_eq!(decoded.timeout_ceiling, TimeoutCeiling::default());
  assert_eq!(decoded.max_conn, 0);

  // FORMAT_V1 predates the identity fields as well.
  let mut legacy = raw[..raw.len() - 68].to_vec();
  legacy[0] = FORMAT_V1;
  let decoded = DatabaseMeta::decode(&legacy)?;
  assert_eq!(decoded.db_id, DatabaseId::new(0));
  assert_eq!(decoded.owner_role_id, RoleId::new(0));
  assert_eq!(decoded.timeout_ceiling, TimeoutCeiling::default());
  assert_eq!(decoded.max_conn, 0);
  Ok(())
}
