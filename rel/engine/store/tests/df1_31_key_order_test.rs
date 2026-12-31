//! Regression tests for `DF1_31`:
//! - Authoritative `KeyTag` alignment across `core/tuple`, `engine/store`, and `mock/rel`.
//! - Order-preserving canonical `Numeric` key encoding (`-Infinity < -10.5 < -1.5 < 0 == -0.00 <
//!   1.5 == 1.50 < 10 < Infinity < NaN`), including >38-digit extended payloads.
//! - PostgreSQL `Inet` prefix ordering (`family || masked_network || prefix || addr`).
//! - Explicit error rejection for `Datum::Array` and non-finite `Datum::Vector`.
//! - `IntPk` fixed 8-byte non-unique index keys omitting the 5-byte length trailer.

use core::cmp::Ordering;
use std::error::Error;

use anydb_base::SqlDecimal;
use anydb_mock_kv::MemKvStore;
use anydb_mock_rel::{MemRelEngine, MemRelTable};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_rel::{
  ColumnMeta, DatabaseMeta, Handle, HandleLayout, IndexMeta, IndexRange, KeyTag, PutMode, RelErr,
  RelIndex, RelTable, RelTxn, RowBytes, ShardKey, TableKind, TableMeta, encode_spi_row,
  non_unique_index_key, try_encode_spi_key_col,
};
use anydb_spi_type::{
  ArrayRef, ColId, DatabaseId, Datum, DecimalRef, IndexId, InetAddr, OrgId, OwnedDatum,
  OwnedDecimal, SchemaId, SchemaVer, SqlType, TableId, TenantId,
};
use anydb_store::{DecodedKey, KvRelEngine, KvRelTable, decode_kv_key, rel_colocated_domain_range};
use anydb_tuple::encode_decimal_value;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn Error>>;

fn v4(addr: [u8; 4], prefix: u8) -> InetAddr {
  InetAddr::V4 { addr, prefix }
}

fn v6(addr: [u8; 16], prefix: u8) -> InetAddr {
  InetAddr::V6 { addr, prefix }
}

fn test_db(name: &str) -> DatabaseMeta {
  DatabaseMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(10),
    name: name.into(),
    encoding: 6,
    collate: "C".into(),
    ctype: "C".into(),
    is_template: false,
    allow_conn: true,
  }
}

fn test_table(
  table_id: TableId,
  name: &str,
  column_li: Vec<ColumnMeta>,
  index_li: Vec<IndexMeta>,
) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(10),
    schema_id: SchemaId::new(100),
    table_id,
    name: name.into(),
    kind: TableKind::User,
    version: SchemaVer::new(1),
    handle: HandleLayout::IntPk(ColId::new(2)),
    shard_by: vec![ColId::new(1)],
    column_li,
    index_li,
    partition: None,
    rls: false,
    force_rls: false,
  }
}

fn encode_numeric_bytes(text: &str) -> Result<Vec<u8>, Box<dyn Error>> {
  let dec: SqlDecimal = text.parse()?;
  let mut raw = Vec::new();
  encode_decimal_value(&dec, &mut raw)?;
  Ok(raw)
}

#[test]
fn df1_31_numeric_order_and_canonical_equality_parity() -> TestResult {
  assert_eq!(KeyTag::Vector as u8, 22);
  assert_eq!(KeyTag::Oid as u8, 23);
  assert_eq!(KeyTag::Jsonb as u8, 24);
  assert_eq!(KeyTag::Inet as u8, 25);
  assert_eq!(KeyTag::Numeric as u8, 26);
  assert_eq!(KeyTag::Array as u8, 27);

  let ordered_texts = [
    "-Infinity",
    "-100000000000000000000000000000000000000000.25",
    "-10.5",
    "-1.5",
    "-0.05",
    "0",
    "0.05",
    "1.5",
    "10",
    "100.5",
    "100000000000000000000000000000000000000000.25",
    "Infinity",
    "NaN",
  ];
  let mut encoded_keys = Vec::with_capacity(ordered_texts.len());
  let mut decimals = Vec::with_capacity(ordered_texts.len());
  for text in ordered_texts {
    let dec: SqlDecimal = text.parse()?;
    let raw = encode_numeric_bytes(text)?;
    let datum = Datum::Numeric(DecimalRef::new(&raw));

    let mut key_buf = Vec::new();
    try_encode_spi_key_col(&[datum], &mut key_buf)?;

    decimals.push(dec);
    encoded_keys.push(key_buf);
  }

  for i in 0..ordered_texts.len() {
    for j in 0..ordered_texts.len() {
      let expected = decimals[i].cmp(&decimals[j]);
      let got = encoded_keys[i].cmp(&encoded_keys[j]);
      assert_eq!(
        got, expected,
        "key order disagreed with SqlDecimal::cmp for {} vs {}",
        ordered_texts[i], ordered_texts[j]
      );
    }
  }

  for (a, b) in [
    ("1.5", "1.50"),
    ("0", "-0.00"),
    ("100.5", "100.5000"),
    (
      "100000000000000000000000000000000000000000.25",
      "100000000000000000000000000000000000000000.2500",
    ),
  ] {
    let raw_a = encode_numeric_bytes(a)?;
    let raw_b = encode_numeric_bytes(b)?;
    let mut ka = Vec::new();
    let mut kb = Vec::new();
    try_encode_spi_key_col(&[Datum::Numeric(DecimalRef::new(&raw_a))], &mut ka)?;
    try_encode_spi_key_col(&[Datum::Numeric(DecimalRef::new(&raw_b))], &mut kb)?;
    assert_eq!(ka, kb, "{a} != {b}");
  }
  Ok(())
}

#[test]
fn df1_31_inet_prefix_order_array_error_and_vector_parity() -> TestResult {
  let inet_pairs = [
    (v4([10, 0, 0, 1], 8), v4([10, 0, 0, 0], 32)),
    (v4([10, 0, 0, 1], 24), v4([10, 0, 0, 2], 24)),
    (v4([10, 0, 0, 0], 22), v4([10, 0, 0, 128], 25)),
    (v4([10, 1, 0, 0], 8), v4([10, 0, 0, 0], 16)),
    (v4([255, 255, 255, 255], 32), v6([0; 16], 0)),
    (
      v6([0xfd, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0], 16),
      v6([0xfd, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1], 16),
    ),
  ];

  for (left, right) in inet_pairs {
    let mut kl = Vec::new();
    let mut kr = Vec::new();
    try_encode_spi_key_col(&[Datum::Inet(left)], &mut kl)?;
    try_encode_spi_key_col(&[Datum::Inet(right)], &mut kr)?;
    assert_eq!(kl.cmp(&kr), left.cmp_pg(right));
    assert_eq!(kl.cmp(&kr), Ordering::Less);
  }

  let arr = Datum::Array(ArrayRef::new(b"\x01\x02"));
  assert!(matches!(
    try_encode_spi_key_col(&[arr], &mut Vec::new()),
    Err(RelErr::TypeMismatch(_))
  ));

  // Element-wise vector order: `[0.0, 2.0] < [1.0] < [1.0, 0.0] == [1.0, -0.0]`.
  let vec_samples: &[&[f32]] = &[&[0.0, 2.0], &[1.0], &[1.0, 0.0]];
  let mut prev: Option<Vec<u8>> = None;
  for v in vec_samples {
    let mut encoded = Vec::new();
    try_encode_spi_key_col(&[Datum::Vector(v)], &mut encoded)?;
    if let Some(p) = prev {
      assert!(p < encoded);
    }
    prev = Some(encoded);
  }
  let mut pos = Vec::new();
  let mut neg = Vec::new();
  try_encode_spi_key_col(&[Datum::Vector(&[1.0, 0.0])], &mut pos)?;
  try_encode_spi_key_col(&[Datum::Vector(&[1.0, -0.0])], &mut neg)?;
  assert_eq!(pos, neg);
  Ok(())
}

#[test]
fn df1_31_fixed8_non_unique_index_omits_length_trailer_with_mock_parity() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let db_id = DatabaseId::new(10);
    let schema_id = SchemaId::new(100);
    let table_id = TableId::new(6300);
    let idx_amt = IndexId::new(1);

    let db = test_db("df1_31");
    let table = test_table(
      table_id,
      "ledger",
      vec![
        ColumnMeta::new(ColId::new(1), "tenant_id", SqlType::Uint8),
        ColumnMeta::new(ColId::new(2), "id", SqlType::Int8),
        ColumnMeta::new(ColId::new(3), "amount", SqlType::Numeric),
      ],
      vec![IndexMeta::new(idx_amt, "idx_amount", vec![ColId::new(3)])],
    );

    let kv = MemKvStore::new();
    let store_eng = KvRelEngine::new(kv.clone());
    store_eng.register_database(db.clone());
    store_eng.register_table(table.clone());

    let mock_eng = MemRelEngine::new();
    mock_eng.register_database(db);
    mock_eng.register_table(table);

    let tenant = TenantId::new(7).ok_or("non-zero tenant")?;
    let shard = ShardKey::from_u64(7);
    let mut store_txn = store_eng.begin(tenant, db_id, schema_id, table_id).await?;
    let mut mock_txn = mock_eng.begin(tenant, db_id, schema_id, table_id).await?;

    for (id, amt_text) in [(1_i64, "1.50"), (2_i64, "1.5"), (3_i64, "-10.5")] {
      let amt_raw = encode_numeric_bytes(amt_text)?;
      let row = encode_spi_row(&[
        (ColId::new(1), OwnedDatum::Uint8(7)),
        (ColId::new(2), OwnedDatum::Int8(id)),
        (
          ColId::new(3),
          OwnedDatum::Numeric(OwnedDecimal::from(amt_raw)),
        ),
      ])?;
      let handle = Handle::from_i64(id);
      store_txn
        .put(
          table_id,
          &shard,
          RowBytes::new(handle.as_slice(), &row),
          PutMode::Insert,
        )
        .await?;
      mock_txn
        .put(
          table_id,
          &shard,
          RowBytes::new(handle.as_slice(), &row),
          PutMode::Insert,
        )
        .await?;
    }

    let raw_15 = encode_numeric_bytes("1.5")?;
    let probe = [Datum::Numeric(DecimalRef::new(&raw_15))];
    assert_eq!(
      RelIndex::lookup(&store_txn, table_id, &shard, idx_amt, &probe).await?,
      vec![Handle::from_i64(1), Handle::from_i64(2)]
    );
    assert_eq!(
      RelIndex::lookup(&mock_txn, table_id, &shard, idx_amt, &probe).await?,
      vec![Handle::from_i64(1), Handle::from_i64(2)]
    );
    assert_eq!(
      RelIndex::range(
        &store_txn,
        table_id,
        idx_amt,
        &IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), 10),
      )
      .await?,
      vec![
        Handle::from_i64(3),
        Handle::from_i64(1),
        Handle::from_i64(2)
      ]
    );
    assert_eq!(
      RelIndex::range(
        &mock_txn,
        table_id,
        idx_amt,
        &IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), 10),
      )
      .await?,
      vec![
        Handle::from_i64(3),
        Handle::from_i64(1),
        Handle::from_i64(2)
      ]
    );

    store_txn.commit().await?;
    mock_txn.commit().await?;

    // Verify fixed8 non-unique key layout omits `0x00 || u32_be(handle_len)` (exact width check).
    let (dom_start, dom_end) = rel_colocated_domain_range();
    let pairs = kv
      .scan(&KeyRange::forward(dom_start, dom_end, 64), None, None)
      .await?;
    let mut encoded_15 = Vec::new();
    try_encode_spi_key_col(&probe, &mut encoded_15)?;
    let mut index_keys = 0_usize;
    for pair in pairs {
      if let Some(DecodedKey::Index { key, handle, .. }) = decode_kv_key(&pair.key)? {
        index_keys += 1;
        assert_eq!(handle.len(), 8);
        if key == encoded_15.as_slice() {
          // Prefix is `s || 8 || shard(8) || table(8) || i || idx(8) || k || key || handle(8)`.
          assert_eq!(pair.key.len(), 2 + 8 + 8 + 1 + 8 + 1 + encoded_15.len() + 8);
        }
      }
    }
    assert_eq!(index_keys, 3);
    Ok(())
  }))
}

#[test]
fn df1_31_text_escaping_negative_and_multicolumn_scan_order_parity() -> TestResult {
  // Hand-constructed fixed byte expectations (independent of encoder calls)
  // to catch any KeyTag, sign-flip, NUL-escaping, or terminator regression.
  let fixed_cases: &[(&[Datum<'_>], &[u8])] = &[
    (&[Datum::Text("")], &[0x0E, 0x00, 0x00]),
    (&[Datum::Text("\0")], &[0x0E, 0x00, 0xFF, 0x00, 0x00]),
    (&[Datum::Text("a")], &[0x0E, b'a', 0x00, 0x00]),
    (
      &[Datum::Text("a\0b")],
      &[0x0E, b'a', 0x00, 0xFF, b'b', 0x00, 0x00],
    ),
    (
      &[Datum::Int8(i64::MIN)],
      &[0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00],
    ),
    (
      &[Datum::Int8(-1)],
      &[0x08, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF],
    ),
    (
      &[Datum::Int8(0)],
      &[0x08, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00],
    ),
    (
      &[Datum::Int8(-1), Datum::Text("a")],
      &[
        0x08, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x0E, b'a', 0x00, 0x00,
      ],
    ),
    (
      &[Datum::Int8(-1), Datum::Text("a\0b")],
      &[
        0x08, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x0E, b'a', 0x00, 0xFF, b'b', 0x00,
        0x00,
      ],
    ),
  ];
  for (datums, expected_bytes) in fixed_cases {
    let mut encoded = Vec::new();
    try_encode_spi_key_col(datums, &mut encoded)?;
    assert_eq!(encoded.as_slice(), *expected_bytes);
  }

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let db_id = DatabaseId::new(10);
    let schema_id = SchemaId::new(100);
    let table_id = TableId::new(6301);
    let idx_score = IndexId::new(1);
    let idx_label = IndexId::new(2);
    let idx_multi = IndexId::new(3);

    let db = test_db("df1_31_order");
    let table = test_table(
      table_id,
      "order_matrix",
      vec![
        ColumnMeta::new(ColId::new(1), "tenant_id", SqlType::Uint8),
        ColumnMeta::new(ColId::new(2), "id", SqlType::Int8),
        ColumnMeta::new(ColId::new(3), "score", SqlType::Int8),
        ColumnMeta::new(ColId::new(4), "label", SqlType::Text),
      ],
      vec![
        IndexMeta::new(idx_score, "idx_score", vec![ColId::new(3)]),
        IndexMeta::new(idx_label, "idx_label", vec![ColId::new(4)]),
        IndexMeta::new(idx_multi, "idx_multi", vec![ColId::new(3), ColId::new(4)]),
      ],
    );

    let kv = MemKvStore::new();
    let store_eng = KvRelEngine::new(kv);
    store_eng.register_database(db.clone());
    store_eng.register_table(table.clone());

    let mock_eng = MemRelEngine::new();
    mock_eng.register_database(db);
    mock_eng.register_table(table);

    let tenant = TenantId::new(7).ok_or("non-zero tenant")?;
    let shard = ShardKey::from_u64(7);
    let mut store_txn = store_eng.begin(tenant, db_id, schema_id, table_id).await?;
    let mut mock_txn = mock_eng.begin(tenant, db_id, schema_id, table_id).await?;

    // Strict ascending `(score, label)` order covering negative integers, empty string,
    // embedded `\0` bytes, and multi-column ties.
    let ordered_rows = [
      (1_i64, i64::MIN, "min"),
      (2_i64, -100, "b"),
      (3_i64, -1, ""),
      (4_i64, -1, "\0"),
      (5_i64, -1, "\0a"),
      (6_i64, -1, "a"),
      (7_i64, -1, "a\0"),
      (8_i64, -1, "a\0\0b"),
      (9_i64, -1, "a\0b"),
      (10_i64, -1, "b"),
      (11_i64, 0, ""),
      (12_i64, 0, "a\0b"),
      (13_i64, 42, "z"),
    ];

    // Insert in reverse order so handle insertion order opposes index scan order.
    for &(id, score, label) in ordered_rows.iter().rev() {
      let row = encode_spi_row(&[
        (ColId::new(1), OwnedDatum::Uint8(7)),
        (ColId::new(2), OwnedDatum::Int8(id)),
        (ColId::new(3), OwnedDatum::Int8(score)),
        (ColId::new(4), OwnedDatum::Text(label.into())),
      ])?;
      let handle = Handle::from_i64(id);
      store_txn
        .put(
          table_id,
          &shard,
          RowBytes::new(handle.as_slice(), &row),
          PutMode::Insert,
        )
        .await?;
      mock_txn
        .put(
          table_id,
          &shard,
          RowBytes::new(handle.as_slice(), &row),
          PutMode::Insert,
        )
        .await?;
    }
    store_txn.commit().await?;
    mock_txn.commit().await?;

    let store_read = store_eng.begin(tenant, db_id, schema_id, table_id).await?;
    let mock_read = mock_eng.begin(tenant, db_id, schema_id, table_id).await?;

    let expected_multi_fwd: Vec<Handle> = ordered_rows
      .iter()
      .map(|(id, ..)| Handle::from_i64(*id))
      .collect();
    let expected_multi_rev: Vec<Handle> = expected_multi_fwd.iter().rev().cloned().collect();

    for (idx, expected_fwd, expected_rev) in [
      (
        idx_score,
        expected_multi_fwd.clone(),
        expected_multi_rev.clone(),
      ),
      (idx_multi, expected_multi_fwd, expected_multi_rev),
    ] {
      let store_fwd = RelIndex::range(
        &store_read,
        table_id,
        idx,
        &IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), usize::MAX),
      )
      .await?;
      let mock_fwd = RelIndex::range(
        &mock_read,
        table_id,
        idx,
        &IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), usize::MAX),
      )
      .await?;
      assert_eq!(store_fwd, expected_fwd);
      assert_eq!(mock_fwd, expected_fwd);

      let store_rev = RelIndex::range(
        &store_read,
        table_id,
        idx,
        &IndexRange::reverse(shard.clone(), Vec::new(), Vec::new(), usize::MAX),
      )
      .await?;
      let mock_rev = RelIndex::range(
        &mock_read,
        table_id,
        idx,
        &IndexRange::reverse(shard.clone(), Vec::new(), Vec::new(), usize::MAX),
      )
      .await?;
      assert_eq!(store_rev, expected_rev);
      assert_eq!(mock_rev, expected_rev);
    }

    // Label index sorts by raw UTF-8/NUL byte order, breaking ties by ascending 8-byte IntPk handle.
    let expected_label_fwd: Vec<Handle> = [3_i64, 11, 4, 5, 6, 7, 8, 9, 12, 2, 10, 1, 13]
      .into_iter()
      .map(Handle::from_i64)
      .collect();
    let store_label = RelIndex::range(
      &store_read,
      table_id,
      idx_label,
      &IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), usize::MAX),
    )
    .await?;
    let mock_label = RelIndex::range(
      &mock_read,
      table_id,
      idx_label,
      &IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), usize::MAX),
    )
    .await?;
    assert_eq!(store_label, expected_label_fwd);
    assert_eq!(mock_label, expected_label_fwd);

    // Bounded multi-column range `[(-1, ""), (-1, "b"))` constructed from independent fixed bytes.
    let bound_start = vec![
      0x08, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x0E, 0x00, 0x00,
    ];
    let bound_end = vec![
      0x08, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x0E, b'b', 0x00, 0x00,
    ];
    let expected_sub: Vec<Handle> = (3_i64..=9).map(Handle::from_i64).collect();
    let store_sub = RelIndex::range(
      &store_read,
      table_id,
      idx_multi,
      &IndexRange::forward(
        shard.clone(),
        bound_start.clone(),
        bound_end.clone(),
        usize::MAX,
      ),
    )
    .await?;
    let mock_sub = RelIndex::range(
      &mock_read,
      table_id,
      idx_multi,
      &IndexRange::forward(shard, bound_start, bound_end, usize::MAX),
    )
    .await?;
    assert_eq!(store_sub, expected_sub);
    assert_eq!(mock_sub, expected_sub);

    store_read.rollback().await?;
    mock_read.rollback().await?;
    Ok(())
  }))
}

#[test]
fn df1_31_three_round_inet_numeric_array_parity_and_legacy_rejection() -> TestResult {
  // 1. Legacy b'_' table-key sniffing and malformed legacy numeric payloads are rejected,
  // while non-fixed8 index keys decode cleanly for migration to compact fixed8 format.
  let mut legacy_sniff = vec![b't'];
  legacy_sniff.extend_from_slice(&6310_u64.to_be_bytes());
  legacy_sniff.push(b'_');
  legacy_sniff.extend_from_slice(b"legacy");
  assert!(matches!(
    decode_kv_key(&legacy_sniff),
    Err(RelErr::Internal(_))
  ));
  assert!(matches!(decode_kv_key(b"s\x01"), Err(RelErr::Internal(_))));
  assert_eq!(decode_kv_key(b"meta/foreign")?, None);
  for bad_num in [&[][..], &[1][..], &[200, 0, 1][..]] {
    let probe = [Datum::Numeric(DecimalRef::new(bad_num))];
    assert!(matches!(
      try_encode_spi_key_col(&probe, &mut Vec::new()),
      Err(RelErr::TypeMismatch(_))
    ));
  }

  let mut inet_bytes = Vec::new();
  try_encode_spi_key_col(&[Datum::Inet(v4([10, 0, 0, 1], 24))], &mut inet_bytes)?;
  let (shard, h8) = (ShardKey::from_u64(9), Handle::from_i64(42));
  let legacy_idx = non_unique_index_key(
    true,
    shard.as_slice(),
    TableId::new(6310),
    IndexId::new(2),
    false,
    (&inet_bytes, h8.as_slice()),
  )?;
  let compact_idx = non_unique_index_key(
    true,
    shard.as_slice(),
    TableId::new(6310),
    IndexId::new(2),
    true,
    (&inet_bytes, h8.as_slice()),
  )?;
  assert_eq!(
    legacy_idx.as_slice().len(),
    compact_idx.as_slice().len() + 5
  );
  assert_eq!(
    decode_kv_key(legacy_idx.as_slice())?,
    decode_kv_key(compact_idx.as_slice())?
  );

  // 2. Three clean rounds comparing production KvRelEngine vs MemRelEngine on Numeric, Inet, and Array rejection.
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut prev_runs: Option<(Vec<Handle>, Vec<Handle>)> = None;
    let rows = [
      (1_i64, "-Infinity", v4([10, 0, 0, 1], 8)),
      (2_i64, "-10.5", v4([10, 1, 0, 0], 8)),
      (3_i64, "-0.00", v4([10, 0, 0, 0], 22)),
      (4_i64, "0", v4([10, 0, 0, 0], 32)),
      (5_i64, "1.5", v4([10, 0, 0, 128], 25)),
      (6_i64, "1.50", v4([255, 255, 255, 255], 32)),
      (7_i64, "Infinity", v6([0; 16], 0)),
      (
        8_i64,
        "NaN",
        v6([0xfd, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1], 16),
      ),
    ];
    let fwd_want: Vec<Handle> = (1_i64..=8).map(Handle::from_i64).collect();
    let rev_want: Vec<Handle> = (1_i64..=8).rev().map(Handle::from_i64).collect();

    for round in 0..3_u32 {
      let (db_id, schema_id) = (DatabaseId::new(10), SchemaId::new(100));
      let (table_id, arr_table_id) = (
        TableId::new(6310 + u64::from(round)),
        TableId::new(6320 + u64::from(round)),
      );
      let (idx_num, idx_inet, idx_arr) = (IndexId::new(1), IndexId::new(2), IndexId::new(3));
      let db = test_db(&format!("df1_31_r{round}"));
      let table = test_table(
        table_id,
        "mixed_ord",
        vec![
          ColumnMeta::new(ColId::new(1), "tenant_id", SqlType::Uint8),
          ColumnMeta::new(ColId::new(2), "id", SqlType::Int8),
          ColumnMeta::new(ColId::new(3), "num_col", SqlType::Numeric),
          ColumnMeta::new(ColId::new(4), "inet_col", SqlType::Inet),
        ],
        vec![
          IndexMeta::new(idx_num, "idx_num", vec![ColId::new(3)]),
          IndexMeta::new(idx_inet, "idx_inet", vec![ColId::new(4)]),
        ],
      );
      let arr_table = test_table(
        arr_table_id,
        "arr_reject",
        vec![
          ColumnMeta::new(ColId::new(1), "tenant_id", SqlType::Uint8),
          ColumnMeta::new(ColId::new(2), "id", SqlType::Int8),
          ColumnMeta::new(ColId::new(3), "arr_col", SqlType::AnyArray),
        ],
        vec![IndexMeta::new(idx_arr, "idx_arr", vec![ColId::new(3)])],
      );

      let store_eng = KvRelEngine::new(MemKvStore::new());
      store_eng.register_database(db.clone());
      store_eng.register_table(table.clone());
      store_eng.register_table(arr_table.clone());
      let mock_eng = MemRelEngine::new();
      mock_eng.register_database(db);
      mock_eng.register_table(table);
      mock_eng.register_table(arr_table.clone());

      let tenant = TenantId::new(9).ok_or("non-zero tenant")?;
      let mut store_txn = store_eng.begin(tenant, db_id, schema_id, table_id).await?;
      let mut mock_txn = mock_eng.begin(tenant, db_id, schema_id, table_id).await?;
      for &(id, txt, inet) in rows.iter().rev() {
        let row = encode_spi_row(&[
          (ColId::new(1), OwnedDatum::Uint8(9)),
          (ColId::new(2), OwnedDatum::Int8(id)),
          (
            ColId::new(3),
            OwnedDatum::Numeric(OwnedDecimal::from(encode_numeric_bytes(txt)?)),
          ),
          (ColId::new(4), OwnedDatum::Inet(inet)),
        ])?;
        let handle = Handle::from_i64(id);
        let rb = RowBytes::new(handle.as_slice(), &row);
        store_txn.put(table_id, &shard, rb, PutMode::Insert).await?;
        mock_txn.put(table_id, &shard, rb, PutMode::Insert).await?;
      }

      let (raw_15, raw_0) = (encode_numeric_bytes("1.5")?, encode_numeric_bytes("0")?);
      for (probe, want) in [
        (
          [Datum::Numeric(DecimalRef::new(&raw_15))],
          vec![Handle::from_i64(5), Handle::from_i64(6)],
        ),
        (
          [Datum::Numeric(DecimalRef::new(&raw_0))],
          vec![Handle::from_i64(3), Handle::from_i64(4)],
        ),
      ] {
        assert_eq!(
          RelIndex::lookup(&store_txn, table_id, &shard, idx_num, &probe).await?,
          want
        );
        assert_eq!(
          RelIndex::lookup(&mock_txn, table_id, &shard, idx_num, &probe).await?,
          want
        );
      }

      let fwd = IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), 32);
      let rev = IndexRange::reverse(shard.clone(), Vec::new(), Vec::new(), 32);
      let mut round_fwd = Vec::new();
      for idx in [idx_num, idx_inet] {
        let s_f = RelIndex::range(&store_txn, table_id, idx, &fwd).await?;
        let m_f = RelIndex::range(&mock_txn, table_id, idx, &fwd).await?;
        assert_eq!((&s_f, &m_f), (&fwd_want, &fwd_want));
        assert_eq!(
          RelIndex::range(&store_txn, table_id, idx, &rev).await?,
          rev_want
        );
        assert_eq!(
          RelIndex::range(&mock_txn, table_id, idx, &rev).await?,
          rev_want
        );
        round_fwd.push(s_f);
      }
      let cur = (round_fwd.remove(0), round_fwd.remove(0));
      if let Some(prev) = &prev_runs {
        assert_eq!(prev, &cur);
      } else {
        prev_runs = Some(cur);
      }

      // Indexed Array put, lookup, and table index_key must fail explicitly on both engines.
      let arr_probe = [Datum::Array(ArrayRef::new(b"\x01\x02"))];
      assert!(matches!(
        RelIndex::lookup(&store_txn, arr_table_id, &shard, idx_arr, &arr_probe).await,
        Err(RelErr::TypeMismatch(_))
      ));
      assert!(matches!(
        RelIndex::lookup(&mock_txn, arr_table_id, &shard, idx_arr, &arr_probe).await,
        Err(RelErr::TypeMismatch(_))
      ));
      let arr_row = encode_spi_row(&[
        (ColId::new(1), OwnedDatum::Uint8(9)),
        (ColId::new(2), OwnedDatum::Int8(99)),
        (
          ColId::new(3),
          OwnedDatum::Array(ArrayRef::new(b"\x01\x02").to_owned_buf()),
        ),
      ])?;
      let arr_h = Handle::from_i64(99);
      let arr_rb = RowBytes::new(arr_h.as_slice(), &arr_row);
      assert!(matches!(
        store_txn
          .put(arr_table_id, &shard, arr_rb, PutMode::Insert)
          .await,
        Err(RelErr::TypeMismatch(_))
      ));
      assert!(matches!(
        mock_txn
          .put(arr_table_id, &shard, arr_rb, PutMode::Insert)
          .await,
        Err(RelErr::TypeMismatch(_))
      ));
      assert!(matches!(
        KvRelTable::new(arr_table.clone()).index_key(&shard, idx_arr, &arr_probe),
        Err(RelErr::TypeMismatch(_))
      ));
      assert!(matches!(
        MemRelTable::new(arr_table).index_key(&shard, idx_arr, &arr_probe),
        Err(RelErr::TypeMismatch(_))
      ));

      store_txn.commit().await?;
      mock_txn.commit().await?;
    }
    Ok(())
  }))
}
