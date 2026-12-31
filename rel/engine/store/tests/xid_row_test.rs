//! Row v2 round trip and whole-frame CRC32 coverage for `xid` and `cid` columns.

use std::error;

use anydb_base::{ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_spi_type::{KeyspaceId, SqlType};
use anydb_store::{
  decode_canonical_row, decode_row, encode_canonical_row, encode_row, encode_row_xmin,
};
use anydb_tuple::{RowKeyAad, RowV2};

type TestResult = Result<(), Box<dyn error::Error>>;

fn test_aad() -> RowKeyAad<'static> {
  RowKeyAad::new(
    KeyspaceId::default(),
    b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x01",
  )
}

fn crc32c_update(mut crc: u32, data: &[u8]) -> u32 {
  for &byte in data {
    crc ^= u32::from(byte);
    for _ in 0..8 {
      crc = if crc & 1 != 0 {
        (crc >> 1) ^ 0x82F6_3B78
      } else {
        crc >> 1
      };
    }
  }
  crc
}

fn frame_crc32(frame: &[u8], aad: RowKeyAad<'_>) -> u32 {
  let crc_pos = frame.len() - 12;
  let mut crc = !0_u32;
  crc = crc32c_update(crc, &frame[..crc_pos]);
  crc = crc32c_update(crc, &frame[crc_pos + 4..]);
  crc = crc32c_update(crc, &aad.keyspace_id.prefix_bytes());
  crc = crc32c_update(crc, aad.row_key);
  crc = crc32c_update(crc, &(aad.row_key.len() as u32).to_le_bytes());
  !crc
}

fn table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "txn_ids".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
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
fn xid_and_cid_round_trip_as_uint4_with_whole_frame_crc32() -> TestResult {
  let meta = table_meta();
  let value_li = row_value_li();
  let aad = test_aad();
  let raw = encode_row(&value_li, aad)?;

  // Both columns use the minimal unsigned Row v2 width.
  let parsed = RowV2::parse(&raw, aad)?;
  assert_eq!(parsed.get(2)?, Some([7_u8].as_slice()));
  assert_eq!(parsed.get(3)?, Some([9_u8].as_slice()));
  assert_eq!(parsed.extra(), 0);

  let projection = [ColId::new(1), ColId::new(2), ColId::new(3)];
  let decoded = decode_row(&raw, &projection, &meta, aad)?;
  assert_eq!(decoded, value_li);
  assert_eq!(decoded[1].1, OwnedDatum::Uint4(7));
  assert_eq!(decoded[2].1, OwnedDatum::Uint4(9));

  let trailer = &raw[raw.len() - 13..];
  assert_eq!(trailer[0], 0x0a);
  assert_eq!(
    u32::from_le_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]),
    frame_crc32(&raw, aad)
  );

  let mut corrupt = raw;
  let last = corrupt.len() - 14;
  corrupt[last] ^= 0xFF;
  assert!(matches!(
    decode_row(&corrupt, &projection, &meta, aad),
    Err(anydb_store::Error::Tuple(
      anydb_tuple::Error::ChecksumMismatch { .. }
    ))
  ));
  Ok(())
}

#[test]
fn row_trailer_persists_and_authenticates_xmin() -> TestResult {
  let meta = table_meta();
  let value_li = row_value_li();
  let projection = [ColId::new(1), ColId::new(2), ColId::new(3)];
  let aad = test_aad();

  let canonical = encode_canonical_row(&value_li)?;
  assert!(matches!(
    decode_row(&canonical, &projection, &meta, aad),
    Err(anydb_store::Error::Tuple(anydb_tuple::Error::RowFlag(_)))
  ));
  assert_eq!(
    decode_canonical_row(&canonical, &projection, &meta)?,
    value_li
  );

  let xmin: u64 = 0x0001_0000_1234_5678;
  let tagged = encode_row_xmin(&value_li, xmin, aad)?;
  assert!(matches!(
    decode_canonical_row(&tagged, &projection, &meta),
    Err(anydb_store::Error::Tuple(anydb_tuple::Error::RowFlag(_)))
  ));
  assert_eq!(RowV2::parse(&tagged, aad)?.extra(), xmin);
  assert_eq!(decode_row(&tagged, &projection, &meta, aad)?, value_li);

  // Flipping bits in the 64-bit `xmin` trailer must be rejected.
  let mut corrupt = tagged;
  let last = corrupt.len() - 8;
  corrupt[last] ^= 0x01;
  assert!(matches!(
    decode_row(&corrupt, &projection, &meta, aad),
    Err(anydb_store::Error::Tuple(
      anydb_tuple::Error::ChecksumMismatch { .. }
    ))
  ));
  assert!(matches!(
    decode_row(&corrupt, &[], &meta, aad),
    Err(anydb_store::Error::Tuple(
      anydb_tuple::Error::ChecksumMismatch { .. }
    ))
  ));
  Ok(())
}
