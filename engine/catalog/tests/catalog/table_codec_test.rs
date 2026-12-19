//! Header-only version decoding and corrupt constraint rejection.

use core::num::NonZeroU32;

use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, RoleId, SchemaId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, Error, FIRST_USER_OID, OBJ_HEADER_LEN,
  ReplicaIdentity, Result, TableMeta,
};

/// The one canonical body layout byte.
const FORMAT: u8 = 3;

/// Constraint OID chosen so its big-endian bytes occur once in the value.
const CONSTRAINT_OID: u32 = 0x6A5B_3C1D;

fn meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "orders".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 2048,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 7,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: vec![ConstraintMeta {
      name: "orders_check".into(),
      pg_oid: NonZeroU32::new(CONSTRAINT_OID).expect("non-zero test OID"),
      kind: ConstraintKind::Check,
      conenforced: true,
      conperiod: false,
      convalidated: true,
      col_li: vec![ColId::new(1)],
      expr_raw: Some(b"id > 0".to_vec()),
    }],
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

#[test]
fn version_decode_rejects_a_truncated_header() -> Result<()> {
  let raw = meta().encode(0)?;
  assert!(matches!(
    TableMeta::decode_version(&raw[..OBJ_HEADER_LEN - 1]),
    Err(Error::CorruptValue)
  ));
  Ok(())
}

#[test]
fn version_decode_rejects_a_foreign_format_byte() -> Result<()> {
  let mut raw = meta().encode(0)?;
  raw[OBJ_HEADER_LEN] = FORMAT.wrapping_add(1);
  assert!(matches!(
    TableMeta::decode_version(&raw),
    Err(Error::CorruptValue)
  ));
  Ok(())
}

#[test]
fn version_decode_skips_a_corrupt_body() -> Result<()> {
  let mut raw = meta().encode(0)?;
  for byte in raw.iter_mut().skip(OBJ_HEADER_LEN + 1) {
    *byte = 0xFF;
  }
  assert_eq!(TableMeta::decode_version(&raw)?, 7);
  Ok(())
}

#[test]
fn constraint_decode_rejects_a_zero_oid() -> Result<()> {
  let mut raw = meta().encode(0)?;
  let needle = CONSTRAINT_OID.to_be_bytes();
  let offset = raw
    .windows(needle.len())
    .position(|window| window == needle)
    .expect("constraint OID must be stored");
  raw[offset..offset + needle.len()].fill(0);
  assert!(matches!(TableMeta::decode(&raw), Err(Error::CorruptValue)));
  Ok(())
}

#[test]
fn replica_identity_index_id_round_trips() -> Result<()> {
  let mut meta = meta();
  meta.replica_identity = ReplicaIdentity::Index;
  meta.replica_identity_index_id = Some(IndexId::new(42));
  let decoded = TableMeta::decode(&meta.encode(0)?)?;
  assert_eq!(decoded.replica_identity, ReplicaIdentity::Index);
  assert_eq!(decoded.replica_identity_index_id, Some(IndexId::new(42)));
  Ok(())
}
