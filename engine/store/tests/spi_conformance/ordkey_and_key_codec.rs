use anydb_mock_kv::MemKvStore;
use anydb_mock_rel::{
  MemRelEngine,
  conformance::{
    DatumOrderTarget, all_datum_ordered_groups, verify_rel_index_all_datum_range_order,
    verify_rel_unique_index_bounded_range, verify_rel_unique_index_null_range,
  },
  try_encode_key_col,
};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_rel::{Handle, IndexRange, PutMode, RelErr, RelIndex, RelTxn, RowBytes, ShardKey};
use anydb_spi_type::{
  ColId, CompactI128, CompactU128, Datum, InetAddr, OwnedArray, OwnedDatum, OwnedDecimal,
  OwnedJsonb, SqlInterval, TenantId, UuidBytes,
};
use anydb_store::{
  DecodedKey, KvRelEngine, decode_kv_key, encode_spi_row, rel_colocated_domain_range,
  rel_table_range, try_encode_spi_key_col,
};
use hio::MockRuntime;

use super::*;

#[test]
fn mock_and_kv_rel_index_all_datum_ordkey_parity() -> TestResult {
  for (label, val_li) in all_datum_ordered_groups() {
    let mut prev: Option<Vec<u8>> = None;
    for val in val_li {
      let mut mock_bytes = Vec::new();
      let mut kv_bytes = Vec::new();
      try_encode_key_col(&[val.as_datum()], &mut mock_bytes)?;
      try_encode_spi_key_col(&[val.as_datum()], &mut kv_bytes)?;
      assert_eq!(mock_bytes, kv_bytes, "ordkey mismatch for Datum::{label}");
      if let Some(p) = prev {
        assert!(
          p < kv_bytes,
          "non-ascending ordkey bytes for Datum::{label}"
        );
      }
      prev = Some(kv_bytes);
    }
  }

  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
      &kv_engine,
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
      &mock_engine,
      &DatumOrderTarget {
        encode_key: try_encode_key_col,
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
  })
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
    let mut mock_b = Vec::new();
    let mut kv_b = Vec::new();
    try_encode_key_col(&[Datum::Float4(val)], &mut mock_b)?;
    try_encode_spi_key_col(&[Datum::Float4(val)], &mut kv_b)?;
    assert_eq!(
      mock_b,
      kv_b,
      "Float4 ordkey parity mismatch for bits {:#010x}",
      val.to_bits()
    );
    if let Some(p) = prev_f4 {
      assert!(
        p < kv_b,
        "Float4 non-strict order at bits {:#010x}",
        val.to_bits()
      );
    }
    prev_f4 = Some(kv_b);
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
    let mut mock_b = Vec::new();
    let mut kv_b = Vec::new();
    try_encode_key_col(&[Datum::Float8(val)], &mut mock_b)?;
    try_encode_spi_key_col(&[Datum::Float8(val)], &mut kv_b)?;
    assert_eq!(
      mock_b,
      kv_b,
      "Float8 ordkey parity mismatch for bits {:#018x}",
      val.to_bits()
    );
    if let Some(p) = prev_f8 {
      assert!(
        p < kv_b,
        "Float8 non-strict order at bits {:#018x}",
        val.to_bits()
      );
    }
    prev_f8 = Some(kv_b);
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
    let mut prev: Option<Vec<u8>> = None;
    for val in *vals {
      let mut mock_b = Vec::new();
      let mut kv_b = Vec::new();
      try_encode_key_col(&[val.as_datum()], &mut mock_b)?;
      try_encode_spi_key_col(&[val.as_datum()], &mut kv_b)?;
      assert_eq!(mock_b, kv_b, "parity mismatch in {label}");
      if let Some(p) = prev {
        assert!(p < kv_b, "non-strict ascending order in {label}");
      }
      prev = Some(kv_b);
    }
  }

  // Verify canonical `-0.0 == 0.0` vector normalization and explicit rejection of
  // `Array`, malformed `Numeric`, and non-finite vector elements.
  let mut neg_zero_mock = Vec::new();
  let mut pos_zero_mock = Vec::new();
  let mut neg_zero_kv = Vec::new();
  let mut pos_zero_kv = Vec::new();
  try_encode_key_col(&[Datum::Vector(&[-0.0_f32])], &mut neg_zero_mock)?;
  try_encode_key_col(&[Datum::Vector(&[0.0_f32])], &mut pos_zero_mock)?;
  try_encode_spi_key_col(&[Datum::Vector(&[-0.0_f32])], &mut neg_zero_kv)?;
  try_encode_spi_key_col(&[Datum::Vector(&[0.0_f32])], &mut pos_zero_kv)?;
  assert_eq!(neg_zero_mock, pos_zero_mock);
  assert_eq!(neg_zero_kv, pos_zero_kv);
  assert_eq!(neg_zero_mock, neg_zero_kv);

  for unsupported in [
    OwnedDatum::Array(OwnedArray::from(vec![])),
    OwnedDatum::Array(OwnedArray::from(vec![0, 1])),
    OwnedDatum::Numeric(OwnedDecimal::from(vec![])),
    OwnedDatum::Numeric(OwnedDecimal::from(vec![0, 1])),
    OwnedDatum::Vector(Box::from([0.0_f32, f32::NAN])),
    OwnedDatum::Vector(Box::from([f32::INFINITY])),
  ] {
    assert!(matches!(
      try_encode_key_col(&[unsupported.as_datum()], &mut Vec::new()),
      Err(RelErr::TypeMismatch(_))
    ));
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
    let mut mock_b = Vec::new();
    let mut kv_b = Vec::new();
    try_encode_key_col(&borrowed, &mut mock_b)?;
    try_encode_spi_key_col(&borrowed, &mut kv_b)?;
    assert_eq!(
      mock_b, kv_b,
      "composite ordkey parity mismatch for {cols:?}"
    );
    if let Some(p) = prev_comp {
      assert!(p < kv_b, "composite ordkey non-ascending at {cols:?}");
    }
    prev_comp = Some(kv_b);
  }
  assert!(matches!(decode_kv_key(b""), Ok(None)));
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
  rt.block_on(async {
    let mut kv_txn = kv.begin(None).await?;
    kv_txn.put(bad_fixed8.clone(), vec![1, 2, 3])?;
    let fence = kv.shard_fence(&bad_fixed8)?;
    kv_txn.commit(&[fence], None).await?;

    let rel_txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TABLE_ID)
      .await?;
    let range_res = engine
      .range(
        &rel_txn,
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
  })?;
  Ok(())
}

#[test]
fn rv33_02_unique_index_null_range_and_bounds_conformance() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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

    // Uncommitted overlay merge parity first.
    verify_rel_unique_index_null_range(
      &engine,
      &txn,
      TABLE_ID,
      UNIQUE_IDX_ID,
      &shard,
      &expected_all,
    )
    .await
    .map_err(String::from)?;
    verify_rel_unique_index_bounded_range(
      &engine,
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
    verify_rel_unique_index_null_range(
      &engine,
      &rtxn,
      TABLE_ID,
      UNIQUE_IDX_ID,
      &shard,
      &expected_all,
    )
    .await
    .map_err(String::from)?;
    verify_rel_unique_index_bounded_range(
      &engine,
      &rtxn,
      &target,
      &["a@ex.io", "b@ex.io", "c@ex.io", "d@ex.io"],
      &expected_all[2..],
    )
    .await
    .map_err(String::from)?;
    rtxn.rollback().await?;
    Ok(())
  })
}
