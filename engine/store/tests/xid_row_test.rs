//! Row v2 round trip and CRC32 coverage for `xid` and `cid` columns.

use std::error;

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_store::{decode_row, encode_row, encode_row_checked, encode_row_xmin, row_xmin};
use anydb_tuple::RowV2;
use crc32fast::Hasher;

type TestResult = Result<(), Box<dyn error::Error>>;

fn table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "txn_ids".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "xid", SqlType::Xid),
      ColumnMeta::new(ColId::new(3), "cid", SqlType::Cid),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn row_value_li() -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Uint4(7)),
    (ColId::new(3), OwnedDatum::Uint4(9)),
  ]
}

#[test]
fn xid_and_cid_round_trip_as_uint4_with_crc32() -> TestResult {
  let meta = table_meta();
  let value_li = row_value_li();
  let raw = encode_row_checked(&value_li)?;

  // Both columns use the minimal unsigned Row v2 width.
  let parsed = RowV2::parse(&raw)?;
  assert_eq!(parsed.get(2)?, Some([7_u8].as_slice()));
  assert_eq!(parsed.get(3)?, Some([9_u8].as_slice()));

  // `decode_row` verifies the CRC32 trailer with the catalog type of each
  // column, so this round trip exercises the unsigned `xid`/`cid` branch.
  let projection = [ColId::new(1), ColId::new(2), ColId::new(3)];
  let decoded = decode_row(&raw, &projection, &meta)?;
  assert_eq!(decoded, value_li);
  assert_eq!(decoded[1].1, OwnedDatum::Uint4(7));
  assert_eq!(decoded[2].1, OwnedDatum::Uint4(9));

  // Canonical checksum bytes feed every unsigned integer as little-endian u64.
  let mut hasher = Hasher::new();
  hasher.update(&1_u64.to_le_bytes());
  hasher.update(&7_u64.to_le_bytes());
  hasher.update(&9_u64.to_le_bytes());
  let trailer = &raw[raw.len() - 5..];
  assert_eq!(
    u32::from_le_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]),
    hasher.finalize()
  );

  let mut corrupt = raw;
  let last = corrupt.len() - 6;
  corrupt[last] ^= 0xFF;
  assert!(decode_row(&corrupt, &projection, &meta).is_err());
  Ok(())
}

#[test]
fn row_trailer_persists_writing_xmin() -> TestResult {
  let meta = table_meta();
  let value_li = row_value_li();
  let plain = encode_row(&value_li)?;
  assert_eq!(row_xmin(&plain)?, None);
  let xmin = 0x1234_5678;
  let tagged = encode_row_xmin(&value_li, xmin)?;
  assert_eq!(row_xmin(&tagged)?, Some(xmin));
  // The extra word sits outside the CRC32 stream, so the row still decodes.
  let projection = [ColId::new(1), ColId::new(2), ColId::new(3)];
  assert_eq!(decode_row(&tagged, &projection, &meta)?, value_li);
  Ok(())
}
