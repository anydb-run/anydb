//! Row v2 encoding, decoding, checksums and catalog descriptor roundtrips.

use std::error;

use anydb_base::{ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{
  ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity, TableMeta, obj_key,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_type::{KeyspaceId, SqlType};
use anydb_store::{
  Error as StoreError, RowDecodeCtx, SqlTxn, SqlTxnCfg, TableStore, decode_row,
  decode_row_with_xmin, encode_row,
};
use anydb_tuple::{RowFieldLen, RowKeyAad, RowV2, encode_row_layout_xmin, encode_v2_i64};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn test_aad() -> RowKeyAad<'static> {
  RowKeyAad::new(
    KeyspaceId::default(),
    b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x01",
  )
}

type LayoutCol<'a> = (i64, Option<&'a [u8]>);

fn encode_layout_row(
  col_li: &[LayoutCol<'_>],
  xmin: u64,
  aad: RowKeyAad<'_>,
) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let mut sorted = col_li.to_vec();
  sorted.sort_by_key(|(id, _)| *id);
  let mut payload = Vec::new();
  let mut field_li = Vec::with_capacity(sorted.len());
  for (id, value) in sorted {
    let len = value.map(|bytes| {
      payload.extend_from_slice(bytes);
      bytes.len()
    });
    field_li.push(RowFieldLen::new(id, len));
  }
  encode_row_layout_xmin(&field_li, &mut payload, xmin, aad)?;
  Ok(payload)
}

fn table_meta() -> TableMeta {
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
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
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
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Text("alpha".into())),
  ]
}

#[test]
fn row_v2_roundtrip_default_backfill_and_checksum() -> TestResult {
  let mut meta = table_meta();
  let mut big = ColumnMeta::new(ColId::new(300), "big", SqlType::Int4);
  big.missing_val = Some(OwnedDatum::Int4(7));
  meta.column_li.push(big);
  let aad = test_aad();
  let raw = encode_row(
    &[
      (ColId::new(1), OwnedDatum::Int8(9)),
      (ColId::new(2), OwnedDatum::Text("beta".into())),
      (ColId::new(300), OwnedDatum::Int4(11)),
    ],
    aad,
  )?;
  assert_eq!(raw[0] & 0x04, 0x04);
  assert_eq!(raw[0] & 0x10, 0x10);
  assert_eq!(raw[2], 1);
  let value_li = decode_row(
    &raw,
    &[ColId::new(1), ColId::new(2), ColId::new(300)],
    &meta,
    aad,
  )?;
  assert_eq!(value_li[0].1, OwnedDatum::Int8(9));
  assert_eq!(value_li[1].1, OwnedDatum::Text("beta".into()));
  assert_eq!(value_li[2].1, OwnedDatum::Int4(11));

  // A historical row that predates column 300 is filled from the catalog
  // default without rewriting the payload.
  let old_raw = encode_row(&row_a(), aad)?;
  let backfilled = decode_row(&old_raw, &[ColId::new(300)], &meta, aad)?;
  assert_eq!(backfilled[0].1, OwnedDatum::Int4(7));
  assert_eq!(backfilled[0].0, ColId::new(300));

  let mut corrupt = encode_row(&row_a(), aad)?;
  let last = corrupt.len() - 14;
  corrupt[last] ^= 0xFF;
  let err = decode_row(&corrupt, &[ColId::new(1)], &meta, aad).err();
  assert!(matches!(
    err,
    Some(anydb_store::Error::Tuple(
      anydb_tuple::Error::ChecksumMismatch { .. }
    ))
  ));
  Ok(())
}

#[test]
fn row_v2_payloads_are_tagless_and_crc32_covers_entire_frame() -> TestResult {
  // A signed integer uses its minimal little-endian width; a datum tag or
  // varint here would shift the payload to a different value.
  let aad = test_aad();
  let row = encode_row(
    &[
      (ColId::new(1), OwnedDatum::Int8(42)),
      (ColId::new(2), OwnedDatum::Text("hi".into())),
      (ColId::new(3), OwnedDatum::Vector(vec![1.5, -2.0])),
    ],
    aad,
  )?;
  let parsed = RowV2::parse(&row, aad)?;
  assert_eq!(parsed.get(1)?, Some([42_u8].as_slice()));
  assert_eq!(parsed.get(2)?, Some(b"hi".as_slice()));
  let vector_raw = parsed.get(3)?.ok_or("missing vector")?;
  let mut expected_vector = 2_u32.to_le_bytes().to_vec();
  expected_vector.extend_from_slice(&1.5_f32.to_le_bytes());
  expected_vector.extend_from_slice(&(-2.0_f32).to_le_bytes());
  assert_eq!(vector_raw, expected_vector.as_slice());

  let crc_pos = row.len() - 12;
  let mut crc = !0_u32;
  for chunk in [
    &row[..crc_pos],
    &row[crc_pos + 4..],
    &aad.keyspace_id.prefix_bytes(),
    aad.row_key,
    &(aad.row_key.len() as u32).to_le_bytes(),
  ] {
    for &byte in chunk {
      crc ^= u32::from(byte);
      for _ in 0..8 {
        crc = if crc & 1 != 0 {
          (crc >> 1) ^ 0x82F6_3B78
        } else {
          crc >> 1
        };
      }
    }
  }
  let trailer = &row[row.len() - 13..];
  assert_eq!(trailer[0], 0x0a);
  assert_eq!(
    u32::from_le_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]),
    !crc
  );
  Ok(())
}

#[test]
fn partial_projection_authenticates_frame_without_decoding_other_columns() -> TestResult {
  let mut meta = table_meta();
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
    ColumnMeta::new(ColId::new(2), "bad", SqlType::Text),
    ColumnMeta::new(ColId::new(3), "big", SqlType::Text),
    ColumnMeta::new(ColId::new(4), "emb", SqlType::Vector),
  ];
  let id_raw = [42_u8];
  // Invalid UTF-8: decoding column 2 must fail, but a projection that does not
  // ask for it must never touch the payload.
  let bad_raw = [0xFF_u8, 0xFE];
  let big_raw = vec![b'x'; 64 * 1024];
  let mut vector_raw = 2_u32.to_le_bytes().to_vec();
  vector_raw.extend_from_slice(&1.5_f32.to_le_bytes());
  vector_raw.extend_from_slice(&(-2.0_f32).to_le_bytes());
  let aad = test_aad();
  let col_li = [
    (1, Some(id_raw.as_slice())),
    (2, Some(bad_raw.as_slice())),
    (3, Some(big_raw.as_slice())),
    (4, Some(vector_raw.as_slice())),
  ];
  let raw = encode_layout_row(&col_li, 0, aad)?;
  let projected = decode_row(&raw, &[ColId::new(1)], &meta, aad)?;
  assert_eq!(projected, vec![(ColId::new(1), OwnedDatum::Int8(42))]);
  // Asking for the invalid text column still reports the corrupt payload.
  assert!(matches!(
    decode_row(&raw, &[ColId::new(2)], &meta, aad),
    Err(anydb_store::Error::CorruptRow("text payload"))
  ));
  let vector = decode_row(&raw, &[ColId::new(4)], &meta, aad)?;
  assert_eq!(
    vector,
    vec![(ColId::new(4), OwnedDatum::Vector(vec![1.5_f32, -2.0_f32]))]
  );
  Ok(())
}

#[test]
fn row_v2_decode_reads_the_tagless_layout() -> TestResult {
  let mut meta = table_meta();
  meta
    .column_li
    .push(ColumnMeta::new(ColId::new(3), "emb", SqlType::Vector));
  let aad = test_aad();
  let raw = encode_row(
    &[
      (ColId::new(1), OwnedDatum::Int8(-7)),
      (ColId::new(2), OwnedDatum::Text("payload".into())),
      (ColId::new(3), OwnedDatum::Vector(vec![0.5, 4.0, -1.0])),
    ],
    aad,
  )?;
  let value_li = decode_row(
    &raw,
    &[ColId::new(1), ColId::new(2), ColId::new(3)],
    &meta,
    aad,
  )?;
  assert_eq!(value_li[0].1, OwnedDatum::Int8(-7));
  assert_eq!(value_li[1].1, OwnedDatum::Text("payload".into()));
  assert_eq!(value_li[2].1, OwnedDatum::Vector(vec![0.5, 4.0, -1.0]));
  Ok(())
}

#[test]
fn float_v2_payload_requires_eight_byte_width() -> TestResult {
  let mut meta = table_meta();
  meta.column_li = vec![ColumnMeta::new(ColId::new(1), "score", SqlType::Float8)];
  let aad = test_aad();
  let mut raw = vec![0_u8; 9];
  encode_row_layout_xmin(&[RowFieldLen::new(1, Some(raw.len()))], &mut raw, 0, aad)?;
  assert!(matches!(
    decode_row(&raw, &[ColId::new(1)], &meta, aad),
    Err(anydb_store::Error::CorruptRow("float8 v2 payload"))
  ));
  Ok(())
}

#[test]
fn row_v2_round_trip_extension_types_and_arrays() {
  use anydb_base::SqlArray;

  let spec_li = [
    (1, "pk", SqlType::Int8, None),
    (2, "c_i8", SqlType::Int1, None),
    (3, "c_u8", SqlType::Uint1, None),
    (4, "c_u16", SqlType::Uint2, None),
    (5, "c_u32", SqlType::Uint4, None),
    (6, "c_u64", SqlType::Uint8, None),
    (7, "c_i128", SqlType::Int128, None),
    (8, "c_u128", SqlType::Uint128, None),
    (9, "c_vec", SqlType::Vector, None),
    (10, "c_i8a", SqlType::AnyArray, Some(SqlType::Int1)),
    (11, "c_u64a", SqlType::AnyArray, Some(SqlType::Uint8)),
    (12, "c_i128a", SqlType::AnyArray, Some(SqlType::Int128)),
    (13, "c_u128a", SqlType::AnyArray, Some(SqlType::Uint128)),
    (14, "c_veca", SqlType::AnyArray, Some(SqlType::Vector)),
  ];
  let mut col_li = Vec::with_capacity(spec_li.len());
  for (id, name, ty, elem) in spec_li {
    let mut col = ColumnMeta::new(ColId::new(id), name, ty);
    if let Some(elem_ty) = elem {
      col = col.with_elem_type(elem_ty);
    }
    col_li.push(col);
  }
  let mut meta = table_meta();
  meta.name = "ext_all".into();
  meta.column_li = col_li;

  let i8_arr = SqlArray::from_owned_slice(
    SqlType::Int1,
    &[OwnedDatum::Int1(i8::MIN), OwnedDatum::Null],
  )
  .unwrap();
  let u64_arr = SqlArray::from_owned_slice(SqlType::Uint8, &[OwnedDatum::Uint8(u64::MAX)]).unwrap();
  let i128_arr =
    SqlArray::from_owned_slice(SqlType::Int128, &[OwnedDatum::Int128(i128::MIN.into())]).unwrap();
  let u128_arr =
    SqlArray::from_owned_slice(SqlType::Uint128, &[OwnedDatum::Uint128(u128::MAX.into())]).unwrap();
  let vec_arr =
    SqlArray::from_owned_slice(SqlType::Vector, &[OwnedDatum::Vector(vec![1.5, -2.5])]).unwrap();

  let row_val_li = vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Int1(i8::MIN)),
    (ColId::new(3), OwnedDatum::Uint1(u8::MAX)),
    (ColId::new(4), OwnedDatum::Uint2(u16::MAX)),
    (ColId::new(5), OwnedDatum::Uint4(u32::MAX)),
    (ColId::new(6), OwnedDatum::Uint8(u64::MAX)),
    (ColId::new(7), OwnedDatum::Int128(i128::MIN.into())),
    (ColId::new(8), OwnedDatum::Uint128(u128::MAX.into())),
    (ColId::new(9), OwnedDatum::Vector(vec![0.25, -0.5, 1.25])),
    (ColId::new(10), OwnedDatum::Array(i8_arr)),
    (ColId::new(11), OwnedDatum::Array(u64_arr)),
    (ColId::new(12), OwnedDatum::Array(i128_arr)),
    (ColId::new(13), OwnedDatum::Array(u128_arr)),
    (ColId::new(14), OwnedDatum::Array(vec_arr)),
  ];
  let aad = test_aad();
  let encoded = encode_row(&row_val_li, aad).unwrap();
  let proj: Vec<ColId> = spec_li.iter().map(|(id, ..)| ColId::new(*id)).collect();
  let decoded = decode_row(&encoded, &proj, &meta, aad).unwrap();
  assert_eq!(decoded, row_val_li);
}

#[test]
fn row_v2_native_temporal_and_decimal_roundtrip() -> TestResult {
  use anydb_base::SqlDecimal;
  use jiff::Timestamp as JiffTimestamp;

  let mut meta = table_meta();
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
    ColumnMeta::new(ColId::new(2), "d", SqlType::Date),
    ColumnMeta::new(ColId::new(3), "t", SqlType::Time),
    ColumnMeta::new(ColId::new(4), "ts", SqlType::Timestamp),
    ColumnMeta::new(ColId::new(5), "n", SqlType::Numeric),
  ];
  let stamp = JiffTimestamp::from_microsecond(1_700_000_000_123_456)?;
  let numeric: SqlDecimal = "123.4500".parse()?;
  let value_li = vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Date(19_000)),
    (ColId::new(3), OwnedDatum::Time(12_345_678)),
    (ColId::new(4), OwnedDatum::Timestamp(stamp)),
    (ColId::new(5), OwnedDatum::Numeric(numeric)),
  ];
  let aad = test_aad();
  let projection: Vec<ColId> = value_li.iter().map(|(id, _)| *id).collect();
  let raw = encode_row(&value_li, aad)?;
  // `decode_row` verifies the CRC32 trailer by default.
  let decoded = decode_row(&raw, &projection, &meta, aad)?;
  assert_eq!(decoded, value_li);
  Ok(())
}

#[test]
fn row_v2_extension_types_and_concrete_arrays_roundtrip() -> TestResult {
  use anydb_base::SqlArray;

  let mut meta = table_meta();
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "year", SqlType::Year),
    ColumnMeta::new(ColId::new(2), "set64", SqlType::Set64),
    ColumnMeta::new(ColId::new(3), "bf", SqlType::BinaryFloat),
    ColumnMeta::new(ColId::new(4), "bd", SqlType::BinaryDouble),
    ColumnMeta::new(ColId::new(5), "clob", SqlType::Clob),
    ColumnMeta::new(ColId::new(6), "raw", SqlType::Raw),
    ColumnMeta::new(ColId::new(7), "blob", SqlType::Blob),
    ColumnMeta::new(ColId::new(8), "arr", SqlType::Int4Array),
  ];
  let array =
    SqlArray::from_owned_slice(SqlType::Int4, &[OwnedDatum::Int4(1), OwnedDatum::Int4(-2)])?;
  let value_li = vec![
    (ColId::new(1), OwnedDatum::Int2(2024)),
    (ColId::new(2), OwnedDatum::Uint8(7)),
    (ColId::new(3), OwnedDatum::Float4(1.25)),
    (ColId::new(4), OwnedDatum::Float8(-2.5)),
    (ColId::new(5), OwnedDatum::Text("clob".into())),
    (ColId::new(6), OwnedDatum::Bytea(vec![1, 2, 3].into())),
    (ColId::new(7), OwnedDatum::Bytea(vec![4, 5].into())),
    (ColId::new(8), OwnedDatum::Array(array)),
  ];
  let aad = test_aad();
  let projection: Vec<ColId> = value_li.iter().map(|(id, _)| *id).collect();
  let raw = encode_row(&value_li, aad)?;
  let decoded = decode_row(&raw, &projection, &meta, aad)?;
  assert_eq!(decoded, value_li);
  Ok(())
}

#[test]
fn corrupt_integer_width_is_rejected_instead_of_truncated() -> TestResult {
  let mut meta = table_meta();
  meta.column_li = vec![ColumnMeta::new(ColId::new(1), "x", SqlType::Int1)];
  let aad = test_aad();
  let raw = encode_row(&[(ColId::new(1), OwnedDatum::Int2(300))], aad)?;
  assert!(matches!(
    decode_row(&raw, &[ColId::new(1)], &meta, aad),
    Err(anydb_store::Error::CorruptRow("int1 out of range"))
  ));
  Ok(())
}

#[test]
fn decode_epoch_rejects_corrupt_width() -> TestResult {
  assert_eq!(anydb_store::decode_epoch(None)?, 0);
  assert_eq!(anydb_store::decode_epoch(Some(&7_u64.to_be_bytes()))?, 7);
  assert!(matches!(
    anydb_store::decode_epoch(Some(&[1, 2, 3])),
    Err(anydb_store::Error::CorruptRow("SSI epoch width"))
  ));
  Ok(())
}

#[test]
fn catalog_meta_key_roundtrips_through_encoded_descriptor() -> TestResult {
  let meta = table_meta();
  let raw = meta.encode(7)?;
  let decoded = TableMeta::decode(&raw)?;
  assert_eq!(decoded.table_version, meta.table_version);
  assert!(obj_key(1, 2, 3, 4).starts_with(b"t"));
  Ok(())
}

#[test]
fn numeric_non_finite_and_wide_values_round_trip() -> TestResult {
  use anydb_base::SqlDecimal;

  let mut meta = table_meta();
  meta.column_li = vec![ColumnMeta::new(ColId::new(1), "n", SqlType::Numeric)];
  let nan: SqlDecimal = "NaN".parse()?;
  let inf: SqlDecimal = "Infinity".parse()?;
  let neg_inf: SqlDecimal = "-Infinity".parse()?;
  let wide: SqlDecimal = "1234567890123456789012345678901234567890".parse()?;
  let tiny: SqlDecimal = "0.000000000001".parse()?;
  let aad = test_aad();
  for value in [nan, inf, neg_inf, wide, tiny] {
    let row = vec![(ColId::new(1), OwnedDatum::Numeric(value))];
    let raw = encode_row(&row, aad)?;
    let decoded = decode_row(&raw, &[ColId::new(1)], &meta, aad)?;
    assert_eq!(decoded, row);
  }
  Ok(())
}

#[test]
fn numeric_typmod_restores_declared_scale() -> TestResult {
  use anydb_base::SqlDecimal;

  let mut meta = table_meta();
  let mut column = ColumnMeta::new(ColId::new(1), "qty", SqlType::Numeric);
  column.typmod = ((15 << 16) | 2) + 4;
  column.missing_val = Some(OwnedDatum::Numeric("5".parse()?));
  meta.column_li = vec![column];

  let aad = test_aad();
  for (stored, expected) in [
    ("17.00", "17.00"),
    ("0.00", "0.00"),
    ("-3.50", "-3.50"),
    // A raw row written before the declared scale was enforced is rounded
    // half away from zero, matching PostgreSQL numeric input.
    ("17.005", "17.01"),
  ] {
    let value: SqlDecimal = stored.parse()?;
    let raw = encode_row(&[(ColId::new(1), OwnedDatum::Numeric(value))], aad)?;
    let decoded = decode_row(&raw, &[ColId::new(1)], &meta, aad)?;
    match &decoded[0].1 {
      OwnedDatum::Numeric(value) => assert_eq!(value.to_string(), expected),
      _ => return Err("expected a numeric column value".into()),
    }
  }

  // An absent column takes the catalog default and then the declared scale.
  let absent = encode_row(&[(ColId::new(2), OwnedDatum::Text("x".into()))], aad)?;
  let decoded = decode_row(&absent, &[ColId::new(1)], &meta, aad)?;
  match &decoded[0].1 {
    OwnedDatum::Numeric(value) => assert_eq!(value.to_string(), "5.00"),
    _ => return Err("expected a numeric default value".into()),
  }

  // An unconstrained `numeric` keeps the scale carried by the stored payload.
  meta.column_li[0].typmod = -1;
  let value: SqlDecimal = "17.000".parse()?;
  let raw = encode_row(&[(ColId::new(1), OwnedDatum::Numeric(value))], aad)?;
  let decoded = decode_row(&raw, &[ColId::new(1)], &meta, aad)?;
  match &decoded[0].1 {
    OwnedDatum::Numeric(value) => assert_eq!(value.to_string(), "17.000"),
    _ => return Err("expected an untagged numeric value".into()),
  }
  Ok(())
}

#[test]
fn date_wire_domain_enforced_on_main_row() -> TestResult {
  let mut meta = table_meta();
  meta.column_li = vec![ColumnMeta::new(ColId::new(1), "d", SqlType::Date)];
  let aad = test_aad();
  for day in [i32::MIN, i32::MIN + 1, 0, i32::MAX - 1, i32::MAX] {
    let raw = encode_row(&[(ColId::new(1), OwnedDatum::Date(day))], aad)?;
    let decoded = decode_row(&raw, &[ColId::new(1)], &meta, aad)?;
    assert_eq!(decoded, vec![(ColId::new(1), OwnedDatum::Date(day))]);
  }
  let bad_li = [
    i64::from(i32::MIN),
    i64::from(i32::MAX),
    i64::from(i32::MIN) - 1,
    i64::from(i32::MAX) + 1,
    i64::MIN + 1,
    i64::MAX - 1,
  ];
  for bad in bad_li {
    let mut payload = Vec::new();
    encode_v2_i64(bad, &mut payload);
    let raw = encode_layout_row(&[(1, Some(payload.as_slice()))], 0, aad)?;
    assert!(
      decode_row(&raw, &[ColId::new(1)], &meta, aad).is_err(),
      "expected reject for date wire {bad}"
    );
  }
  Ok(())
}

#[test]
fn bool_domain_enforced_on_main_row() -> TestResult {
  let mut meta = table_meta();
  meta.column_li = vec![ColumnMeta::new(ColId::new(1), "b", SqlType::Bool)];
  let aad = test_aad();
  for flag in [false, true] {
    let raw = encode_row(&[(ColId::new(1), OwnedDatum::Bool(flag))], aad)?;
    let decoded = decode_row(&raw, &[ColId::new(1)], &meta, aad)?;
    assert_eq!(decoded, vec![(ColId::new(1), OwnedDatum::Bool(flag))]);
  }
  for bad in [-1_i64, 2, i64::MIN, i64::MAX] {
    let mut payload = Vec::new();
    encode_v2_i64(bad, &mut payload);
    let raw = encode_layout_row(&[(1, Some(payload.as_slice()))], 0, aad)?;
    assert!(
      decode_row(&raw, &[ColId::new(1)], &meta, aad).is_err(),
      "expected reject for bool wire {bad}"
    );
  }
  Ok(())
}

#[test]
fn write_xid_rejects_reserved_and_table_store_roundtrips_64bit_xmin_across_reopen() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = table_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    for bad in [0_u64, 1, 2] {
      let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
      assert!(matches!(
        txn.set_write_xid(bad),
        Err(StoreError::ReservedWriteXid { xid }) if xid == bad
      ));
      txn.rollback().await?;
    }

    let cases: &[(i64, Option<u64>, u64, &str)] = &[
      (1, Some(FIRST_NORMAL_TXID), 0, "legacy-low"),
      (2, Some(u64::from(u32::MAX)), 0, "at-u32-max"),
      (3, Some(u64::from(u32::MAX) + 1), 0, "above-u32-max"),
      (4, None, (1_u64 << 42) | 0xABCD_1234, "tso-derived-64bit"),
    ];
    let mut expected_rows = Vec::with_capacity(cases.len());
    for &(id, explicit_xid, start_ts, label) in cases {
      let scoped = cluster.scoped_by_name("anydb")?;
      let mut txn = SqlTxn::begin_with_start_ts(scoped, SqlTxnCfg::new(), start_ts).await?;
      let expected_xmin = if let Some(xid) = explicit_xid {
        txn.set_write_xid(xid)?;
        xid
      } else {
        start_ts
      };
      let handle = Handle::Int(id);
      let vals = vec![
        (ColId::new(1), OwnedDatum::Int8(id)),
        (ColId::new(2), OwnedDatum::Text(label.into())),
      ];
      store.insert(&mut txn, &handle, &vals)?;
      txn.commit().await?;
      expected_rows.push((handle, expected_xmin, vals));
    }

    // Reopen TableStore and read back historical and >32-bit rows without truncation.
    let reopened = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut reader = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
    let proj = [ColId::new(1), ColId::new(2)];
    for (handle, exp_xmin, exp_vals) in &expected_rows {
      let key = reopened.row_key(handle);
      let aad = RowKeyAad::new(reader.keyspace_id(), &key);
      let raw = reader.get(&key).await?.ok_or("missing persisted row")?;
      let trailer = &raw[raw.len() - 13..];
      assert_eq!(trailer[0], 0x0a);
      assert_eq!(
        RowV2::parse_dense(&raw, reopened.row_schema(), aad)?.extra(),
        *exp_xmin
      );
      let (decoded, xmin) = reopened.decode_with_xmin(&raw, &proj, aad)?;
      assert_eq!(xmin, *exp_xmin);
      assert_eq!(&decoded, exp_vals);
    }
    reader.rollback().await?;

    // Exercise `TableStore::update` (`ensure_write_xid` path) crossing u32::MAX after reopen.
    let upd_xmin = u64::from(u32::MAX) + 77;
    let upd_vals = vec![
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("updated-64bit".into())),
    ];
    let mut upd_txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
    upd_txn.set_write_xid(upd_xmin)?;
    assert!(
      reopened
        .update(&mut upd_txn, &Handle::Int(1), &upd_vals)
        .await?
    );
    upd_txn.commit().await?;

    let mut verify_txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
    let upd_key = reopened.row_key(&Handle::Int(1));
    let upd_aad = RowKeyAad::new(verify_txn.keyspace_id(), &upd_key);
    let upd_raw = verify_txn
      .get(&upd_key)
      .await?
      .ok_or("missing updated row")?;
    let (upd_dec, upd_read_xmin) = reopened.decode_with_xmin(&upd_raw, &proj, upd_aad)?;
    assert_eq!(upd_read_xmin, upd_xmin);
    assert_eq!(upd_dec, upd_vals);
    verify_txn.rollback().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn truncated_row_trailer_and_high_xmin_bit_flip_are_rejected() -> TestResult {
  let meta = table_meta();
  let aad = test_aad();
  let large_xmin = (1_u64 << 48) | 0x1234_5678;
  let id_raw = [42_u8];
  let raw = encode_layout_row(&[(1, Some(id_raw.as_slice()))], large_xmin, aad)?;
  let ctx = RowDecodeCtx {
    meta: &meta,
    col_slot_by_id: &[],
    row_schema: None,
  };
  let (decoded, xmin) = decode_row_with_xmin(&raw, &[ColId::new(1)], ctx, aad)?;
  assert_eq!(decoded, vec![(ColId::new(1), OwnedDatum::Int8(42))]);
  assert_eq!(xmin, large_xmin);

  for cut in 1..=13 {
    let short = &raw[..raw.len() - cut];
    assert!(RowV2::parse(short, aad).is_err());
    assert!(decode_row_with_xmin(short, &[ColId::new(1)], ctx, aad).is_err());
  }

  let mut corrupt_high_xmin = raw;
  let last = corrupt_high_xmin.len() - 1;
  corrupt_high_xmin[last] ^= 0x01;
  assert!(matches!(
    decode_row_with_xmin(&corrupt_high_xmin, &[ColId::new(1)], ctx, aad),
    Err(StoreError::Tuple(
      anydb_tuple::Error::ChecksumMismatch { .. }
    ))
  ));
  Ok(())
}
