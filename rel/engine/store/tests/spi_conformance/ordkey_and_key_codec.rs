use anydb_mock_kv::MemKvStore;
use anydb_mock_rel::{
  MemRelEngine,
  conformance::{
    DatumOrderTarget, all_datum_ordered_groups, verify_rel_index_all_datum_range_order,
    verify_rel_unique_index_bounded_range, verify_rel_unique_index_null_range,
  },
};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_rel::{
  Handle, IndexMeta, IndexRange, PutMode, RelErr, RelIndex, RelTxn, RowBytes, ShardKey,
  try_encode_spi_key_col,
};
use anydb_spi_type::{
  ColId, CompactI128, CompactU128, Datum, IndexId, InetAddr, OwnedArray, OwnedDatum, OwnedDecimal,
  OwnedJsonb, SqlInterval, TableId, TenantId, UuidBytes,
};
use anydb_store::{
  DecodedKey, KvRelEngine, decode_kv_key, encode_spi_row, rel_colocated_domain_range,
  rel_table_range,
};
use hio::MockRuntime;

use super::*;

fn assert_strict_datum_order(label: &str, vals: &[OwnedDatum]) -> TestResult {
  let mut prev: Option<Vec<u8>> = None;
  for val in vals {
    let mut encoded = Vec::new();
    try_encode_spi_key_col(&[val.as_datum()], &mut encoded)?;
    assert!(!encoded.is_empty(), "empty ordkey bytes for {label}");
    if let Some(p) = prev {
      assert!(p < encoded, "non-ascending ordkey bytes for {label}");
    }
    prev = Some(encoded);
  }
  Ok(())
}

#[test]
fn mock_and_kv_rel_index_all_datum_ordkey_parity() -> TestResult {
  for (label, val_li) in all_datum_ordered_groups() {
    assert_strict_datum_order(label, &val_li)?;
  }

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let kv_engine = make_engine();
    let mock_engine = MemRelEngine::new();
    mock_engine.register_database(db_meta());
    mock_engine.register_table(colocated_table_meta());
    let shard = ShardKey::from_u64(88);

    let mut kv_txn = kv_engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    let kv_order = verify_rel_index_all_datum_range_order(
      &mut kv_txn,
      &DatumOrderTarget {
        encode_key: try_encode_spi_key_col,
        table: TABLE_ID,
        index: NON_UNIQUE_IDX_ID,
        pk_col: ColId::new(1),
        val_col: ColId::new(3),
        shard: &shard,
      },
    )
    .await
    .map_err(String::from)?;
    kv_txn.rollback().await?;

    let mut mock_txn = mock_engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    let mock_order = verify_rel_index_all_datum_range_order(
      &mut mock_txn,
      &DatumOrderTarget {
        encode_key: try_encode_spi_key_col,
        table: TABLE_ID,
        index: NON_UNIQUE_IDX_ID,
        pk_col: ColId::new(1),
        val_col: ColId::new(3),
        shard: &shard,
      },
    )
    .await
    .map_err(String::from)?;
    mock_txn.rollback().await?;

    assert_eq!(mock_order, kv_order);
    Ok(())
  }))
}

#[test]
fn mock_and_kv_rel_ordkey_boundary_and_composite_parity() -> TestResult {
  let f4_seq = [
    f32::from_bits(0xFFFF_FFFF),
    f32::from_bits(0xFFC0_0001),
    f32::from_bits(0xFF80_0001),
    f32::NEG_INFINITY,
    -1.0_f32,
    -0.0_f32,
    0.0_f32,
    1.0_f32,
    f32::INFINITY,
    f32::from_bits(0x7F80_0001),
    f32::from_bits(0x7FC0_0001),
    f32::from_bits(0x7FFF_FFFF),
  ];
  let mut prev_f4: Option<Vec<u8>> = None;
  for val in f4_seq {
    let mut encoded = Vec::new();
    try_encode_spi_key_col(&[Datum::Float4(val)], &mut encoded)?;
    assert_eq!(encoded.len(), 5);
    if let Some(p) = prev_f4 {
      assert!(
        p < encoded,
        "Float4 non-strict order at bits {:#010x}",
        val.to_bits()
      );
    }
    prev_f4 = Some(encoded);
  }

  let f8_seq = [
    f64::from_bits(0xFFFF_FFFF_FFFF_FFFF),
    f64::from_bits(0xFFF8_0000_0000_0001),
    f64::from_bits(0xFFF0_0000_0000_0001),
    f64::NEG_INFINITY,
    -1.0_f64,
    -0.0_f64,
    0.0_f64,
    1.0_f64,
    f64::INFINITY,
    f64::from_bits(0x7FF0_0000_0000_0001),
    f64::from_bits(0x7FF8_0000_0000_0001),
    f64::from_bits(0x7FFF_FFFF_FFFF_FFFF),
  ];
  let mut prev_f8: Option<Vec<u8>> = None;
  for val in f8_seq {
    let mut encoded = Vec::new();
    try_encode_spi_key_col(&[Datum::Float8(val)], &mut encoded)?;
    assert_eq!(encoded.len(), 9);
    if let Some(p) = prev_f8 {
      assert!(
        p < encoded,
        "Float8 non-strict order at bits {:#018x}",
        val.to_bits()
      );
    }
    prev_f8 = Some(encoded);
  }

  let boundary_groups: &[(&str, &[OwnedDatum])] = &[
    (
      "Int1Ext",
      &[
        OwnedDatum::Null,
        OwnedDatum::Int1(i8::MIN),
        OwnedDatum::Int1(i8::MIN + 1),
        OwnedDatum::Int1(-1),
        OwnedDatum::Int1(0),
        OwnedDatum::Int1(i8::MAX - 1),
        OwnedDatum::Int1(i8::MAX),
      ],
    ),
    (
      "Uint1Ext",
      &[
        OwnedDatum::Null,
        OwnedDatum::Uint1(0),
        OwnedDatum::Uint1(1),
        OwnedDatum::Uint1(u8::MAX - 1),
        OwnedDatum::Uint1(u8::MAX),
      ],
    ),
    (
      "Int2Ext",
      &[
        OwnedDatum::Null,
        OwnedDatum::Int2(i16::MIN),
        OwnedDatum::Int2(-1),
        OwnedDatum::Int2(0),
        OwnedDatum::Int2(i16::MAX),
      ],
    ),
    (
      "Uint2Ext",
      &[
        OwnedDatum::Null,
        OwnedDatum::Uint2(0),
        OwnedDatum::Uint2(u16::MAX),
      ],
    ),
    (
      "Int4Ext",
      &[
        OwnedDatum::Null,
        OwnedDatum::Int4(i32::MIN),
        OwnedDatum::Int4(-1),
        OwnedDatum::Int4(0),
        OwnedDatum::Int4(i32::MAX),
      ],
    ),
    (
      "Uint4Ext",
      &[
        OwnedDatum::Null,
        OwnedDatum::Uint4(0),
        OwnedDatum::Uint4(u32::MAX),
      ],
    ),
    (
      "Int8Ext",
      &[
        OwnedDatum::Null,
        OwnedDatum::Int8(i64::MIN),
        OwnedDatum::Int8(-1),
        OwnedDatum::Int8(0),
        OwnedDatum::Int8(i64::MAX),
      ],
    ),
    (
      "Uint8Ext",
      &[
        OwnedDatum::Null,
        OwnedDatum::Uint8(0),
        OwnedDatum::Uint8(u64::MAX),
      ],
    ),
    (
      "Int128Ext",
      &[
        OwnedDatum::Null,
        OwnedDatum::Int128(CompactI128::from_i128(i128::MIN)),
        OwnedDatum::Int128(CompactI128::from_i128(-1)),
        OwnedDatum::Int128(CompactI128::from_i128(0)),
        OwnedDatum::Int128(CompactI128::from_i128(i128::MAX)),
      ],
    ),
    (
      "Uint128Ext",
      &[
        OwnedDatum::Null,
        OwnedDatum::Uint128(CompactU128::from_u128(0)),
        OwnedDatum::Uint128(CompactU128::from_u128(u128::MAX)),
      ],
    ),
    (
      "TemporalExt",
      &[
        OwnedDatum::Null,
        OwnedDatum::Timestamp(i64::MIN),
        OwnedDatum::Timestamp(0),
        OwnedDatum::Timestamp(i64::MAX),
      ],
    ),
    (
      "DateExt",
      &[
        OwnedDatum::Null,
        OwnedDatum::Date(i32::MIN),
        OwnedDatum::Date(0),
        OwnedDatum::Date(i32::MAX),
      ],
    ),
    (
      "TimeExt",
      &[
        OwnedDatum::Null,
        OwnedDatum::Time(i64::MIN),
        OwnedDatum::Time(0),
        OwnedDatum::Time(i64::MAX),
      ],
    ),
    (
      "TimeTzExt",
      &[
        OwnedDatum::Null,
        OwnedDatum::TimeTz(i64::MIN, i32::MIN),
        OwnedDatum::TimeTz(i64::MIN, i32::MAX),
        OwnedDatum::TimeTz(i64::MAX, i32::MAX),
      ],
    ),
    (
      "IntervalExt",
      &[
        OwnedDatum::Null,
        OwnedDatum::Interval(SqlInterval {
          month: i32::MIN,
          day: i32::MIN,
          micro: i64::MIN,
        }),
        OwnedDatum::Interval(SqlInterval {
          month: 0,
          day: 0,
          micro: 0,
        }),
        OwnedDatum::Interval(SqlInterval {
          month: i32::MAX,
          day: i32::MAX,
          micro: i64::MAX,
        }),
      ],
    ),
    (
      "VarBytesExt",
      &[
        OwnedDatum::Null,
        OwnedDatum::Bytea(Box::from(&b""[..])),
        OwnedDatum::Bytea(Box::from(&b"\x00"[..])),
        OwnedDatum::Bytea(Box::from(&b"\x00\x00"[..])),
        OwnedDatum::Bytea(Box::from(&b"\x00\xff"[..])),
        OwnedDatum::Bytea(Box::from(&b"\xff"[..])),
      ],
    ),
    (
      "TextNullExt",
      &[
        OwnedDatum::Null,
        OwnedDatum::Text("".into()),
        OwnedDatum::Text("\0".into()),
        OwnedDatum::Text("\0\0".into()),
        OwnedDatum::Text("a".into()),
        OwnedDatum::Text("a\0".into()),
        OwnedDatum::Text("a\0b".into()),
        OwnedDatum::Text("ab".into()),
      ],
    ),
    (
      "JsonbNumericExt",
      &[
        OwnedDatum::Null,
        OwnedDatum::Jsonb(OwnedJsonb::from(vec![])),
        OwnedDatum::Jsonb(OwnedJsonb::from(vec![0])),
        OwnedDatum::Jsonb(OwnedJsonb::from(vec![0, 0xff])),
        OwnedDatum::Numeric(OwnedDecimal::from(vec![0x00])),
        OwnedDatum::Numeric(OwnedDecimal::from(vec![1, 0, 0x80])),
        OwnedDatum::Numeric(OwnedDecimal::from(vec![0xFE])),
        OwnedDatum::Numeric(OwnedDecimal::from(vec![0xFF])),
      ],
    ),
    (
      "UuidVecInetExt",
      &[
        OwnedDatum::Null,
        OwnedDatum::Uuid(UuidBytes::new([0; 16])),
        OwnedDatum::Uuid(UuidBytes::new([0xff; 16])),
        OwnedDatum::Vector(Box::from([])),
        OwnedDatum::Vector(Box::from([0.0_f32])),
        OwnedDatum::Vector(Box::from([0.0_f32, 1.0_f32])),
        OwnedDatum::Inet(InetAddr::V4 {
          addr: [0; 4],
          prefix: 0,
        }),
        OwnedDatum::Inet(InetAddr::V6 {
          addr: [0xff; 16],
          prefix: 128,
        }),
      ],
    ),
  ];
  for (label, vals) in boundary_groups {
    assert_strict_datum_order(label, vals)?;
  }

  // Verify independent byte representations for key tags, signed flips, IEEE-754 floats,
  // NUL-escaped strings/bytes, canonical `-0.0 == 0.0` vector encoding, and composite keys.
  let expected_vec_zero: &[u8] = &[
    0x16, 0x80, 0x00, 0xFF, 0x00, 0xFF, 0x00, 0xFF, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
  ];
  let fixed_byte_cases: &[(&[Datum<'_>], &[u8])] = &[
    (&[Datum::Null], &[0x00]),
    (&[Datum::Bool(true)], &[0x01, 0x01]),
    (&[Datum::Int1(i8::MIN)], &[0x02, 0x00]),
    (&[Datum::Int1(-1)], &[0x02, 0x7F]),
    (&[Datum::Int1(0)], &[0x02, 0x80]),
    (&[Datum::Float4(-0.0)], &[0x0C, 0x7F, 0xFF, 0xFF, 0xFF]),
    (&[Datum::Float4(0.0)], &[0x0C, 0x80, 0x00, 0x00, 0x00]),
    (
      &[Datum::Text("a\0b")],
      &[0x0E, b'a', 0x00, 0xFF, b'b', 0x00, 0x00],
    ),
    (
      &[Datum::Bytea(b"\x00\xff")],
      &[0x0F, 0x00, 0xFF, 0xFF, 0x00, 0x00],
    ),
    (&[Datum::Vector(&[-0.0_f32])], expected_vec_zero),
    (&[Datum::Vector(&[0.0_f32])], expected_vec_zero),
    (
      &[Datum::Text("a\0"), Datum::Null],
      &[0x0E, b'a', 0x00, 0xFF, 0x00, 0x00, 0x00],
    ),
    (
      &[Datum::Float8(0.0), Datum::Int8(i64::MIN)],
      &[
        0x0D, 0x80, 0, 0, 0, 0, 0, 0, 0, 0x08, 0, 0, 0, 0, 0, 0, 0, 0,
      ],
    ),
  ];
  for (datums, expected_bytes) in fixed_byte_cases {
    let mut encoded = Vec::new();
    try_encode_spi_key_col(datums, &mut encoded)?;
    assert_eq!(encoded.as_slice(), *expected_bytes);
  }

  for unsupported in [
    OwnedDatum::Array(OwnedArray::from(vec![])),
    OwnedDatum::Array(OwnedArray::from(vec![0, 1])),
    OwnedDatum::Numeric(OwnedDecimal::from(vec![])),
    OwnedDatum::Numeric(OwnedDecimal::from(vec![0, 1])),
    OwnedDatum::Vector(Box::from([0.0_f32, f32::NAN])),
    OwnedDatum::Vector(Box::from([f32::INFINITY])),
  ] {
    assert!(matches!(
      try_encode_spi_key_col(&[unsupported.as_datum()], &mut Vec::new()),
      Err(RelErr::TypeMismatch(_))
    ));
  }

  let composite_seq: Vec<Vec<OwnedDatum>> = vec![
    vec![OwnedDatum::Null, OwnedDatum::Null],
    vec![OwnedDatum::Null, OwnedDatum::Text("".into())],
    vec![OwnedDatum::Float8(-0.0), OwnedDatum::Int8(i64::MAX)],
    vec![OwnedDatum::Float8(0.0), OwnedDatum::Int8(i64::MIN)],
    vec![OwnedDatum::Text("".into()), OwnedDatum::Null],
    vec![OwnedDatum::Text("".into()), OwnedDatum::Text("".into())],
    vec![OwnedDatum::Text("".into()), OwnedDatum::Text("a".into())],
    vec![OwnedDatum::Text("\0".into()), OwnedDatum::Null],
    vec![OwnedDatum::Text("\0".into()), OwnedDatum::Text("a".into())],
    vec![OwnedDatum::Text("a".into()), OwnedDatum::Null],
    vec![OwnedDatum::Text("a".into()), OwnedDatum::Text("".into())],
    vec![OwnedDatum::Text("a".into()), OwnedDatum::Text("b".into())],
    vec![OwnedDatum::Text("a\0".into()), OwnedDatum::Null],
    vec![OwnedDatum::Text("a\0b".into()), OwnedDatum::Null],
    vec![OwnedDatum::Text("ab".into()), OwnedDatum::Null],
    vec![
      OwnedDatum::Bytea(Box::from(&b""[..])),
      OwnedDatum::Bytea(Box::from(&b"\x00"[..])),
    ],
    vec![
      OwnedDatum::Bytea(Box::from(&b"\x00"[..])),
      OwnedDatum::Bytea(Box::from(&b""[..])),
    ],
    vec![
      OwnedDatum::Vector(Box::from([0.0_f32])),
      OwnedDatum::Int4(-10),
    ],
    vec![
      OwnedDatum::Vector(Box::from([-0.0_f32])),
      OwnedDatum::Int4(10),
    ],
    vec![
      OwnedDatum::Vector(Box::from([0.0_f32, 1.0_f32])),
      OwnedDatum::Int4(i32::MIN),
    ],
  ];
  let mut prev_comp: Option<Vec<u8>> = None;
  for cols in &composite_seq {
    let borrowed: Vec<Datum<'_>> = cols.iter().map(OwnedDatum::as_datum).collect();
    let mut encoded = Vec::new();
    try_encode_spi_key_col(&borrowed, &mut encoded)?;
    if let Some(p) = prev_comp {
      assert!(p < encoded, "composite ordkey non-ascending at {cols:?}");
    }
    prev_comp = Some(encoded);
  }
  assert!(matches!(decode_kv_key(b""), Ok(None)));

  // Dual-engine parity on composite (Text, Text) index scans including NUL bytes.
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let comp_table_id = TableId::new(5002);
    let comp_idx_id = IndexId::new(1);
    let mut comp_meta = colocated_table_meta();
    comp_meta.table_id = comp_table_id;
    comp_meta.index_li = vec![IndexMeta::new(
      comp_idx_id,
      "idx_comp",
      vec![ColId::new(2), ColId::new(3)],
    )];
    let kv_engine = make_engine();
    kv_engine.register_table(comp_meta.clone());
    let mock_engine = MemRelEngine::new();
    mock_engine.register_database(db_meta());
    mock_engine.register_table(comp_meta);

    let shard = ShardKey::from_u64(89);
    let pairs = [
      (1_i64, "", ""),
      (2_i64, "", "a"),
      (3_i64, "\0", "a"),
      (4_i64, "a", ""),
      (5_i64, "a", "b"),
      (6_i64, "a\0", ""),
      (7_i64, "ab", ""),
    ];
    let mut kv_txn = kv_engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, comp_table_id)
      .await?;
    let mut mock_txn = mock_engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, comp_table_id)
      .await?;
    for &(id, k1, k2) in pairs.iter().rev() {
      let row = encode_spi_row(&[
        (ColId::new(1), OwnedDatum::Int8(id)),
        (ColId::new(2), OwnedDatum::Text(k1.into())),
        (ColId::new(3), OwnedDatum::Text(k2.into())),
      ])?;
      let h = Handle::from_i64(id);
      let bytes = RowBytes::new(h.as_slice(), &row);
      kv_txn
        .put(comp_table_id, &shard, bytes, PutMode::Insert)
        .await?;
      mock_txn
        .put(comp_table_id, &shard, bytes, PutMode::Insert)
        .await?;
    }
    let full_req = IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), usize::MAX);
    let expected_all: Vec<Handle> = (1_i64..=7).map(Handle::from_i64).collect();
    assert_eq!(
      kv_txn.range(comp_table_id, comp_idx_id, &full_req).await?,
      expected_all
    );
    assert_eq!(
      mock_txn
        .range(comp_table_id, comp_idx_id, &full_req)
        .await?,
      expected_all
    );

    let sub_req = IndexRange::forward(
      shard,
      vec![0x0E, 0x00, 0xFF, 0x00, 0x00, 0x0E, b'a', 0x00, 0x00],
      vec![0x0E, b'a', 0x00, 0xFF, 0x00, 0x00, 0x0E, 0x00, 0x00],
      usize::MAX,
    );
    let expected_sub = vec![
      Handle::from_i64(3),
      Handle::from_i64(4),
      Handle::from_i64(5),
    ];
    assert_eq!(
      kv_txn.range(comp_table_id, comp_idx_id, &sub_req).await?,
      expected_sub
    );
    assert_eq!(
      mock_txn.range(comp_table_id, comp_idx_id, &sub_req).await?,
      expected_sub
    );

    kv_txn.rollback().await?;
    mock_txn.rollback().await?;
    TestResult::Ok(())
  }))?;
  Ok(())
}

#[test]
fn rv6_07_decode_kv_key_rejects_corrupt_index_and_range_propagates_error() -> TestResult {
  let kv = MemKvStore::new();
  let engine = KvRelEngine::new(kv.clone());
  engine.register_database(db_meta());
  engine.register_table(colocated_table_meta());

  let shard = ShardKey::from_u64(77);
  let mut bad_non_unique = Vec::new();
  bad_non_unique.extend_from_slice(&[b's', 8]);
  bad_non_unique.extend_from_slice(&77_u64.to_be_bytes());
  bad_non_unique.extend_from_slice(&5000_u64.to_be_bytes());
  bad_non_unique.push(b'i');
  bad_non_unique.extend_from_slice(&2_u64.to_be_bytes());
  bad_non_unique.push(b'n');
  bad_non_unique.extend_from_slice(b"corrupt_payload_without_sep");
  bad_non_unique.extend_from_slice(&8_u32.to_be_bytes());

  assert!(
    matches!(
      decode_kv_key(&bad_non_unique),
      Err(RelErr::Internal(msg)) if msg.contains("separator")
    ),
    "malformed non-unique index key must fail closed instead of emitting empty handle"
  );

  assert_eq!(rel_colocated_domain_range(), (b"s".to_vec(), b"t".to_vec()));
  assert_eq!(
    rel_table_range(false, &[], UNCOLOCATED_TABLE_ID)?,
    (
      b"t\0\0\0\0\0\0\x13\x89".to_vec(),
      b"t\0\0\0\0\0\0\x13\x8a".to_vec()
    )
  );

  let mut bad_fixed8 = Vec::new();
  bad_fixed8.extend_from_slice(&[b's', 8]);
  bad_fixed8.extend_from_slice(&77_u64.to_be_bytes());
  bad_fixed8.extend_from_slice(&5000_u64.to_be_bytes());
  bad_fixed8.push(b'i');
  bad_fixed8.extend_from_slice(&2_u64.to_be_bytes());
  bad_fixed8.push(b'k');
  bad_fixed8.extend_from_slice(b"short");
  assert!(
    matches!(
      decode_kv_key(&bad_fixed8),
      Err(RelErr::Internal(msg)) if msg.contains("8-byte handle")
    ),
    "truncated fixed8 non-unique index key must fail closed"
  );

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut kv_txn = kv.begin(None).await?;
    kv_txn.put(bad_fixed8.clone(), vec![1, 2, 3])?;
    let fence = kv.shard_fence(&bad_fixed8)?;
    kv_txn.commit(&[fence], None).await?;

    let rel_txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    let range_res = rel_txn
      .range(
        TABLE_ID,
        NON_UNIQUE_IDX_ID,
        &IndexRange {
          shard: shard.clone(),
          start: Vec::new(),
          end: Vec::new(),
          reverse: false,
          limit: 16,
        },
      )
      .await;
    assert!(
      matches!(range_res, Err(RelErr::Internal(msg)) if msg.contains("8-byte handle")),
      "RelIndex::range must propagate corrupt non-unique index key errors"
    );

    let mut raw_row = vec![b's', 8];
    raw_row.extend_from_slice(&77_u64.to_be_bytes());
    raw_row.extend_from_slice(&5000_u64.to_be_bytes());
    raw_row.push(b'r');
    raw_row.extend_from_slice(b"h1");
    assert_eq!(
      decode_kv_key(&raw_row)?,
      Some(DecodedKey::Row {
        table: TABLE_ID,
        shard: &77_u64.to_be_bytes(),
        handle: b"h1",
      })
    );
    rel_txn.rollback().await?;
    Ok::<_, Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn rv33_02_unique_index_null_range_and_bounds_conformance() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = make_engine();
    let shard = ShardKey::from_u64(91);

    let mut txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    let rows: &[(i64, Option<&str>)] = &[
      (1, None),
      (2, None),
      (3, Some("a@ex.io")),
      (4, Some("b@ex.io")),
      (5, Some("c@ex.io")),
      (6, Some("d@ex.io")),
    ];
    for &(id, email) in rows {
      let row = encode_spi_row(&[
        (ColId::new(1), OwnedDatum::Int8(91)),
        (
          ColId::new(2),
          email.map_or(OwnedDatum::Null, |s| OwnedDatum::Text(s.into())),
        ),
        (ColId::new(3), OwnedDatum::Text("us".into())),
      ])?;
      let handle = Handle::from_i64(id);
      txn
        .put(
          TABLE_ID,
          &shard,
          RowBytes::new(handle.as_slice(), &row),
          PutMode::Insert,
        )
        .await?;
    }

    let expected_all = vec![
      Handle::from_i64(1),
      Handle::from_i64(2),
      Handle::from_i64(3),
      Handle::from_i64(4),
      Handle::from_i64(5),
      Handle::from_i64(6),
    ];
    let target = DatumOrderTarget {
      encode_key: try_encode_spi_key_col,
      table: TABLE_ID,
      index: UNIQUE_IDX_ID,
      pk_col: ColId::new(1),
      val_col: ColId::new(2),
      shard: &shard,
    };

    // Encoded keys must come from the very same transaction as their handles.
    let mut us = Vec::new();
    try_encode_spi_key_col(&[Datum::Text("us")], &mut us)?;
    let range = IndexRange::forward(shard.clone(), us.clone(), Vec::new(), 2);
    let indexed = txn
      .range_with_key(TABLE_ID, NON_UNIQUE_IDX_ID, &range)
      .await?;
    assert_eq!(
      indexed,
      vec![(us.clone(), Handle::from_i64(1)), (us, Handle::from_i64(2))]
    );
    let other = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    assert!(
      other
        .range_with_key(TABLE_ID, NON_UNIQUE_IDX_ID, &range)
        .await?
        .is_empty()
    );
    other.rollback().await?;

    // Uncommitted overlay merge parity first.
    verify_rel_unique_index_null_range(&txn, TABLE_ID, UNIQUE_IDX_ID, &shard, &expected_all)
      .await
      .map_err(String::from)?;
    verify_rel_unique_index_bounded_range(
      &txn,
      &target,
      &["a@ex.io", "b@ex.io", "c@ex.io", "d@ex.io"],
      &expected_all[2..],
    )
    .await
    .map_err(String::from)?;
    txn.commit().await?;

    // Committed store scan parity.
    let rtxn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    verify_rel_unique_index_null_range(&rtxn, TABLE_ID, UNIQUE_IDX_ID, &shard, &expected_all)
      .await
      .map_err(String::from)?;
    verify_rel_unique_index_bounded_range(
      &rtxn,
      &target,
      &["a@ex.io", "b@ex.io", "c@ex.io", "d@ex.io"],
      &expected_all[2..],
    )
    .await
    .map_err(String::from)?;
    rtxn.rollback().await?;
    Ok(())
  }))
}
