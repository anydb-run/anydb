//! Checksum-free row layout, temporal checksums and single-pass projections.

use std::error;

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlDecimal, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_store::{
  RowDecodeCtx, decode_row, decode_row_projected, decode_row_sparse_opt, encode_row,
  encode_row_checked, encode_row_xmin, row_xmin,
};
use anydb_tuple::{RowV2, decode_duration};
use crc32fast::Hasher;
use hipstr::LocalHipByt;
use jiff::Timestamp;

type TestResult = Result<(), Box<dyn error::Error>>;

fn decode_ctx(meta: &TableMeta) -> RowDecodeCtx<'_> {
  RowDecodeCtx {
    meta,
    col_type_by_id: &[],
    col_slot_by_id: &[],
  }
}

fn table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "hot".into(),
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
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
      ColumnMeta::new(ColId::new(3), "note", SqlType::Text),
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

fn row_a() -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(5)),
    (ColId::new(2), OwnedDatum::Text("alpha".into())),
    (ColId::new(3), OwnedDatum::Null),
  ]
}

#[test]
fn encode_row_xmin_writes_real_crc32_and_detects_any_payload_bit_flip() -> TestResult {
  let mut meta = table_meta();
  meta.column_li = vec![ColumnMeta::new(ColId::new(1), "text", SqlType::Text)];
  let value_li = vec![(ColId::new(1), OwnedDatum::Text("alpha".into()))];
  let xmin = 0x1234_5678;
  let tagged = encode_row_xmin(&value_li, xmin)?;

  // Layout: 6-byte header, one id byte, one u16 offset, 5 payload bytes,
  // then the nine-byte trailer `header | crc32_le | xmin_le`.
  let payload_end = tagged.len() - 9;
  let payload_start = payload_end - 5;
  assert_eq!(payload_start, 9);
  let trailer = &tagged[payload_end..];
  assert_eq!(trailer[0], 0b1000);
  let mut hasher = Hasher::new();
  hasher.update(&5_u32.to_le_bytes());
  hasher.update(b"alpha");
  assert_eq!(
    u32::from_le_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]),
    hasher.finalize()
  );
  assert_eq!(
    u32::from_le_bytes([trailer[5], trailer[6], trailer[7], trailer[8]]),
    xmin
  );

  let projection = [ColId::new(1)];
  assert_eq!(decode_row(&tagged, &projection, &meta)?, value_li);
  for position in payload_start..payload_end {
    for bit in 0..8_u8 {
      let mut corrupt = tagged.clone();
      corrupt[position] ^= 1 << bit;
      assert!(
        decode_row(&corrupt, &projection, &meta).is_err(),
        "bit {bit} of payload byte {position} was not detected"
      );
    }
  }
  Ok(())
}

#[test]
fn default_rows_carry_no_trailer_and_explicit_forms_do() -> TestResult {
  let plain = encode_row(&row_a())?;
  assert_eq!(plain[1] & 0x02, 0);
  assert!(RowV2::parse(&plain)?.extra().is_none());

  let checked = encode_row_checked(&row_a())?;
  assert_eq!(checked[1] & 0x02, 0x02);
  assert_eq!(checked.len(), plain.len() + 5);
  assert!(RowV2::parse(&checked)?.extra().is_none());

  let tagged = encode_row_xmin(&row_a(), 0x1234_5678)?;
  assert_eq!(tagged[1] & 0x02, 0x02);
  assert_eq!(tagged.len(), plain.len() + 9);
  assert_eq!(row_xmin(&tagged)?, Some(0x1234_5678));
  Ok(())
}

#[test]
fn temporal_checksum_uses_a_fixed_eight_byte_width() -> TestResult {
  let mut meta = table_meta();
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "d", SqlType::Date),
    ColumnMeta::new(ColId::new(2), "ts", SqlType::Timestamp),
    ColumnMeta::new(ColId::new(3), "t", SqlType::Time),
  ];
  let day = -1000_i32;
  let micro = 1_700_000_000_123_456_i64;
  let clock = 3_600_000_000_i64;
  let value_li = vec![
    (ColId::new(1), OwnedDatum::Date(day)),
    (
      ColId::new(2),
      OwnedDatum::Timestamp(Timestamp::from_microsecond(micro)?),
    ),
    (ColId::new(3), OwnedDatum::Time(clock)),
  ];
  let raw = encode_row_checked(&value_li)?;
  let parsed = RowV2::parse(&raw)?;
  assert_eq!(
    decode_duration(parsed.get(3)?.ok_or("missing time")?)?,
    clock
  );

  let mut hasher = Hasher::new();
  hasher.update(&i64::from(day).to_le_bytes());
  hasher.update(&micro.to_le_bytes());
  hasher.update(&clock.to_le_bytes());
  let trailer = &raw[raw.len() - 5..];
  assert_eq!(
    u32::from_le_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]),
    hasher.finalize()
  );

  let projection = [ColId::new(1), ColId::new(2), ColId::new(3)];
  let decoded = decode_row_projected(&raw, &projection, decode_ctx(&meta), true)?;
  assert_eq!(
    decoded,
    vec![
      value_li[0].1.clone(),
      value_li[1].1.clone(),
      value_li[2].1.clone()
    ]
  );
  Ok(())
}

#[test]
fn unsorted_projection_and_defaults_match_per_column_decode() -> TestResult {
  let mut meta = table_meta();
  let mut extra = ColumnMeta::new(ColId::new(4), "qty", SqlType::Int4);
  extra.default_val = Some(OwnedDatum::Int4(7));
  meta.column_li.push(extra);
  let raw = encode_row(&row_a())?;

  let projection = [ColId::new(4), ColId::new(2), ColId::new(1), ColId::new(3)];
  let dense = decode_row_projected(&raw, &projection, decode_ctx(&meta), false)?;
  let paired = decode_row(&raw, &projection, &meta)?;
  for (slot, (col_id, value)) in paired.iter().enumerate() {
    assert_eq!(*col_id, projection[slot]);
    assert_eq!(&dense[slot], value);
  }
  assert_eq!(dense[0], OwnedDatum::Int4(7));
  assert_eq!(dense[1], OwnedDatum::Text("alpha".into()));
  assert_eq!(dense[2], OwnedDatum::Int8(5));
  assert_eq!(dense[3], OwnedDatum::Null);

  // Duplicate projection entries decode independently.
  let duplicate = decode_row_projected(
    &raw,
    &[ColId::new(2), ColId::new(2)],
    decode_ctx(&meta),
    false,
  )?;
  assert_eq!(duplicate, vec![OwnedDatum::Text("alpha".into()); 2]);

  // Sparse decoding touches only the requested slots.
  let sparse = decode_row_sparse_opt(&raw, &projection, &[0, 2], decode_ctx(&meta), false)?;
  assert_eq!(sparse[0], OwnedDatum::Int4(7));
  assert_eq!(sparse[1], OwnedDatum::Null);
  assert_eq!(sparse[2], OwnedDatum::Int8(5));
  assert_eq!(sparse[3], OwnedDatum::Null);
  Ok(())
}

#[test]
fn encode_row_xmin_round_trips_numeric_bytea_and_big_col_id() -> TestResult {
  let mut meta = table_meta();
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "price", SqlType::Numeric),
    ColumnMeta::new(ColId::new(2), "blob", SqlType::Bytea),
    ColumnMeta::new(ColId::new(300), "wide_tag", SqlType::Text),
  ];
  let decimal: SqlDecimal = "12345.6789".parse()?;
  let value_li = vec![
    (ColId::new(300), OwnedDatum::Text("big-col".into())),
    (ColId::new(1), OwnedDatum::Numeric(decimal.clone())),
    (
      ColId::new(2),
      OwnedDatum::Bytea(LocalHipByt::from(b"\x00\x01\xffbin".as_slice())),
    ),
  ];
  let xmin = 0xCAFE_BABE;
  let encoded = encode_row_xmin(&value_li, xmin)?;
  assert_eq!(row_xmin(&encoded)?, Some(xmin));
  let projection = [ColId::new(1), ColId::new(2), ColId::new(300)];
  let decoded = decode_row(&encoded, &projection, &meta)?;
  assert_eq!(
    decoded,
    vec![
      (ColId::new(1), OwnedDatum::Numeric(decimal)),
      (
        ColId::new(2),
        OwnedDatum::Bytea(LocalHipByt::from(b"\x00\x01\xffbin".as_slice())),
      ),
      (ColId::new(300), OwnedDatum::Text("big-col".into())),
    ]
  );
  Ok(())
}
