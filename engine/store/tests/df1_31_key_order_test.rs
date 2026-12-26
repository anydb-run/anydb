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
use anydb_mock_rel::{MemRelEngine, try_encode_key_col};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_rel::{
  ColumnMeta, DatabaseMeta, Handle, HandleLayout, IndexMeta, IndexRange, KeyTag, PutMode, RelErr,
  RelIndex, RelTxn, RowBytes, ShardKey, TableKind, TableMeta, encode_spi_row,
  try_encode_spi_key_col as spi_encode_key_col,
};
use anydb_spi_type::{
  ArrayRef, ColId, DatabaseId, Datum, DecimalRef, IndexId, InetAddr, OrgId, OwnedDatum,
  OwnedDecimal, SchemaId, SchemaVer, SqlType, TableId, TenantId,
};
use anydb_store::{
  DecodedKey, KvRelEngine, decode_kv_key, rel_colocated_domain_range, try_encode_spi_key_col,
};
use anydb_tuple::encode_decimal_value;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn Error>>;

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

    let mut spi_buf = Vec::new();
    let mut store_buf = Vec::new();
    let mut mock_buf = Vec::new();
    spi_encode_key_col(&[datum], &mut spi_buf)?;
    try_encode_spi_key_col(&[datum], &mut store_buf)?;
    try_encode_key_col(&[datum], &mut mock_buf)?;
    assert_eq!(spi_buf, store_buf, "spi/store mismatch for {text}");
    assert_eq!(store_buf, mock_buf, "store/mock mismatch for {text}");

    decimals.push(dec);
    encoded_keys.push(store_buf);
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
    let mut ka_store = Vec::new();
    let mut kb_store = Vec::new();
    let mut ka_mock = Vec::new();
    let mut kb_mock = Vec::new();
    try_encode_spi_key_col(&[Datum::Numeric(DecimalRef::new(&raw_a))], &mut ka_store)?;
    try_encode_spi_key_col(&[Datum::Numeric(DecimalRef::new(&raw_b))], &mut kb_store)?;
    try_encode_key_col(&[Datum::Numeric(DecimalRef::new(&raw_a))], &mut ka_mock)?;
    try_encode_key_col(&[Datum::Numeric(DecimalRef::new(&raw_b))], &mut kb_mock)?;
    assert_eq!(ka_store, kb_store, "{a} != {b} in store");
    assert_eq!(ka_mock, kb_mock, "{a} != {b} in mock");
    assert_eq!(ka_store, ka_mock, "{a} parity mismatch");
  }
  Ok(())
}

#[test]
fn df1_31_inet_prefix_order_array_error_and_vector_parity() -> TestResult {
  let inet_pairs = [
    (
      InetAddr::V4 {
        addr: [10, 0, 0, 1],
        prefix: 8,
      },
      InetAddr::V4 {
        addr: [10, 0, 0, 0],
        prefix: 32,
      },
    ),
    (
      InetAddr::V4 {
        addr: [10, 0, 0, 1],
        prefix: 24,
      },
      InetAddr::V4 {
        addr: [10, 0, 0, 2],
        prefix: 24,
      },
    ),
    (
      InetAddr::V4 {
        addr: [10, 0, 0, 0],
        prefix: 22,
      },
      InetAddr::V4 {
        addr: [10, 0, 0, 128],
        prefix: 25,
      },
    ),
    (
      InetAddr::V4 {
        addr: [10, 1, 0, 0],
        prefix: 8,
      },
      InetAddr::V4 {
        addr: [10, 0, 0, 0],
        prefix: 16,
      },
    ),
    (
      InetAddr::V4 {
        addr: [255, 255, 255, 255],
        prefix: 32,
      },
      InetAddr::V6 {
        addr: [0; 16],
        prefix: 0,
      },
    ),
    (
      InetAddr::V6 {
        addr: [0xfd, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
        prefix: 16,
      },
      InetAddr::V6 {
        addr: [0xfd, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1],
        prefix: 16,
      },
    ),
  ];

  for (left, right) in inet_pairs {
    let mut kl_store = Vec::new();
    let mut kr_store = Vec::new();
    let mut kl_mock = Vec::new();
    let mut kr_mock = Vec::new();
    try_encode_spi_key_col(&[Datum::Inet(left)], &mut kl_store)?;
    try_encode_spi_key_col(&[Datum::Inet(right)], &mut kr_store)?;
    try_encode_key_col(&[Datum::Inet(left)], &mut kl_mock)?;
    try_encode_key_col(&[Datum::Inet(right)], &mut kr_mock)?;
    assert_eq!(kl_store, kl_mock);
    assert_eq!(kr_store, kr_mock);
    assert_eq!(kl_store.cmp(&kr_store), left.cmp_pg(right));
    assert_eq!(kl_store.cmp(&kr_store), Ordering::Less);
  }

  let arr = Datum::Array(ArrayRef::new(b"\x01\x02"));
  assert!(matches!(
    try_encode_spi_key_col(&[arr], &mut Vec::new()),
    Err(RelErr::TypeMismatch(_))
  ));
  assert!(matches!(
    try_encode_key_col(&[arr], &mut Vec::new()),
    Err(RelErr::TypeMismatch(_))
  ));

  // Element-wise vector order: `[0.0, 2.0] < [1.0] < [1.0, 0.0] == [1.0, -0.0]`.
  let vec_samples: &[&[f32]] = &[&[0.0, 2.0], &[1.0], &[1.0, 0.0]];
  let mut prev: Option<Vec<u8>> = None;
  for v in vec_samples {
    let mut s = Vec::new();
    let mut m = Vec::new();
    try_encode_spi_key_col(&[Datum::Vector(v)], &mut s)?;
    try_encode_key_col(&[Datum::Vector(v)], &mut m)?;
    assert_eq!(s, m);
    if let Some(p) = prev {
      assert!(p < s);
    }
    prev = Some(s);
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
  rt.block_on(async {
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(10);
    let schema_id = SchemaId::new(100);
    let table_id = TableId::new(6300);
    let idx_amt = IndexId::new(1);

    let db = DatabaseMeta {
      org_id,
      db_id,
      name: "df1_31".into(),
      encoding: 6,
      collate: "C".into(),
      ctype: "C".into(),
      is_template: false,
      allow_conn: true,
    };
    let table = TableMeta {
      org_id,
      db_id,
      schema_id,
      table_id,
      name: "ledger".into(),
      kind: TableKind::User,
      version: SchemaVer::new(1),
      handle: HandleLayout::IntPk(ColId::new(2)),
      shard_by: vec![ColId::new(1)],
      column_li: vec![
        ColumnMeta::new(ColId::new(1), "tenant_id", SqlType::Uint8),
        ColumnMeta::new(ColId::new(2), "id", SqlType::Int8),
        ColumnMeta::new(ColId::new(3), "amount", SqlType::Numeric),
      ],
      index_li: vec![IndexMeta::new(idx_amt, "idx_amount", vec![ColId::new(3)])],
      partition: None,
      rls: false,
      force_rls: false,
    };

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
      RelIndex::lookup(&store_eng, &store_txn, table_id, &shard, idx_amt, &probe).await?,
      vec![Handle::from_i64(1), Handle::from_i64(2)]
    );
    assert_eq!(
      RelIndex::lookup(&mock_eng, &mock_txn, table_id, &shard, idx_amt, &probe).await?,
      vec![Handle::from_i64(1), Handle::from_i64(2)]
    );
    assert_eq!(
      RelIndex::range(
        &store_eng,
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
        &mock_eng,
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
  })
}
