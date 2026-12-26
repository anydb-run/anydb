mod common;

use anydb_mock_rel::{MemRelEngine, conformance, encode_row, try_encode_key_col};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_rel::{
  ColumnMeta, IndexKind, IndexMeta, IndexRange, PutMode, RelAutoId, RelCatalog, RelErr, RelIndex,
  RelTable, RelTxn, RowBytes, ShardKey,
};
use anydb_spi_type::{
  ColId, DatabaseId, Datum, IndexId, OwnedDatum, SchemaId, SqlType, TableId, TenantId,
};
use common::{block_on, user_table_meta};

#[test]
fn if28_if68_if71_autoid_max_put_modes_and_corrupt_static_rows() {
  let engine = MemRelEngine::new();
  let table = TableId::new(4102);
  engine.register_table(user_table_meta(table, vec![ColId::new(1)]));
  engine.set_autoid_cap(table, ColId::new(1), i64::MAX, i64::MAX);
  let shard = ShardKey::from_u64(55);
  let idx_email = IndexId::new(1);
  let idx_tag = IndexId::new(2);

  block_on(async {
    // IF28: i64::MAX + 0 succeeds without advancing, i64::MAX + 1 exhausts.
    let mut txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin autoid");
    let z = engine
      .fetch_range(&mut txn, table, ColId::new(1), 0)
      .await
      .expect("zero at MAX");
    assert_eq!((z.start(), z.end(), z.len()), (i64::MAX, i64::MAX, 0));
    assert_eq!(
      engine.fetch_range(&mut txn, table, ColId::new(1), 1).await,
      Err(RelErr::AutoIdExhausted)
    );
    let z2 = engine
      .fetch_range(&mut txn, table, ColId::new(1), 0)
      .await
      .expect("watermark unchanged");
    assert_eq!(z2.start(), i64::MAX);
    txn.rollback().await.expect("rb");

    // IF68: PutMode Insert/Update/Upsert, same-txn read-your-writes, unique rollback.
    let mut wtxn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin put modes");
    let h1 = anydb_spi_rel::Handle::from_i64(1);
    let h2 = anydb_spi_rel::Handle::from_i64(2);
    let r1 = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("one@ex.io".into())),
      (ColId::new(3), OwnedDatum::Text("t1".into())),
    ])
    .expect("encode r1");
    let r1_upd = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("one_new@ex.io".into())),
      (ColId::new(3), OwnedDatum::Text("t1_new".into())),
    ])
    .expect("encode r1_upd");
    let r2 = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(2)),
      (ColId::new(2), OwnedDatum::Text("two@ex.io".into())),
      (ColId::new(3), OwnedDatum::Text("t2".into())),
    ])
    .expect("encode r2");

    assert!(matches!(
      wtxn
        .put(
          table,
          &shard,
          RowBytes::new(h1.as_slice(), &r1),
          PutMode::Update
        )
        .await,
      Err(RelErr::NotFound(_))
    ));
    wtxn
      .put(
        table,
        &shard,
        RowBytes::new(h1.as_slice(), &r1),
        PutMode::Upsert,
      )
      .await
      .expect("upsert insert");
    assert!(matches!(
      wtxn
        .put(
          table,
          &shard,
          RowBytes::new(h1.as_slice(), &r1),
          PutMode::Insert
        )
        .await,
      Err(RelErr::AlreadyExists(_))
    ));
    wtxn
      .put(
        table,
        &shard,
        RowBytes::new(h1.as_slice(), &r1_upd),
        PutMode::Upsert,
      )
      .await
      .expect("upsert replace same txn");
    assert!(
      RelIndex::lookup(
        &engine,
        &wtxn,
        table,
        &shard,
        idx_email,
        &[Datum::Text("one@ex.io")]
      )
      .await
      .expect("old email gone")
      .is_empty()
    );
    assert_eq!(
      RelIndex::lookup(
        &engine,
        &wtxn,
        table,
        &shard,
        idx_email,
        &[Datum::Text("one_new@ex.io")]
      )
      .await
      .expect("new email visible"),
      vec![h1.clone()]
    );
    wtxn
      .put(
        table,
        &shard,
        RowBytes::new(h2.as_slice(), &r2),
        PutMode::Insert,
      )
      .await
      .expect("insert h2");
    let conflict = wtxn
      .put(
        table,
        &shard,
        RowBytes::new(h1.as_slice(), &r2),
        PutMode::Upsert,
      )
      .await;
    assert_eq!(conflict, Err(RelErr::UniqueViolation { index: idx_email }));
    wtxn.rollback().await.expect("rollback conflict");

    // Seed clean row for IF71 tests.
    let mut seed = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin seed");
    seed
      .put(
        table,
        &shard,
        RowBytes::new(h1.as_slice(), &r1),
        PutMode::Insert,
      )
      .await
      .expect("seed h1");
    seed.commit().await.expect("commit seed");

    let mut ctxn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin corrupt write");
    conformance::verify_rel_corrupt_static_row_write(
      &mut ctxn,
      &engine,
      &conformance::CorruptRowTarget {
        table,
        unique_idx: idx_email,
        non_unique_idx: idx_tag,
        shard: &shard,
        existing_handle: &h1,
        existing_unique: Datum::Text("one@ex.io"),
        existing_tag: Datum::Text("t1"),
        missing_handle: &h2,
        expected_val: &r1,
      },
    )
    .await
    .expect("corrupt write rejected");
    ctxn.rollback().await.expect("rb");

    let tbl = engine.table_handle(table).expect("table handle");
    let bad_handle = anydb_spi_rel::Handle::from_i64(99);
    let raw_key = tbl.row_key(&shard, &bad_handle).expect("bad row_key");
    let fence = engine.kv().shard_fence(raw_key.as_slice()).expect("fence");
    let mut kv_txn = engine.kv().begin(None).await.expect("kv begin");
    kv_txn
      .put(raw_key.into_vec(), conformance::CORRUPT_SROW_BYTES.to_vec())
      .expect("kv put");
    kv_txn
      .put(b"opaque/key".to_vec(), b"opaque-val".to_vec())
      .expect("kv opaque put");
    kv_txn.commit(&[fence], None).await.expect("kv commit");
    assert_eq!(
      engine
        .kv()
        .get(b"opaque/key", None, None)
        .await
        .expect("kv opaque get"),
      Some(b"opaque-val".to_vec())
    );

    let mut bad_txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin bad existing");
    conformance::verify_rel_corrupt_existing_row(&mut bad_txn, table, &shard, &bad_handle, &r1)
      .await
      .expect("corrupt existing rejected");
    bad_txn.rollback().await.expect("rb");
  });
}

#[test]
fn rv13_01_unique_index_bounded_range_not_found_and_bounded_kv_limit() {
  block_on(async {
    let engine = MemRelEngine::new();
    let table = TableId::new(92);
    let idx_email = IndexId::new(1);
    let shard = ShardKey::new(b"s1");
    let meta = user_table_meta(table, vec![ColId::new(1)]);
    engine.register_table(meta);

    // 1. Bounded forward and reverse range scans on a 10-row unique index.
    let mut txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin seed");
    let keys: Vec<String> = (0..10_u8).map(|i| format!("u{i:02}@ex.io")).collect();
    let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    let mut handles = Vec::with_capacity(10);
    for (idx, email) in keys.iter().enumerate() {
      let id = (idx as i64) + 1;
      let h = anydb_spi_rel::Handle::from_i64(id);
      handles.push(h.clone());
      let row = encode_row(&[
        (ColId::new(1), OwnedDatum::Int8(id)),
        (ColId::new(2), OwnedDatum::Text(email.clone().into())),
        (ColId::new(3), OwnedDatum::Text("t".into())),
      ])
      .expect("encode row");
      txn
        .put(
          table,
          &shard,
          RowBytes::new(h.as_slice(), &row),
          PutMode::Insert,
        )
        .await
        .expect("insert unique row");
    }
    conformance::verify_rel_unique_index_bounded_range(
      &engine,
      &txn,
      &conformance::DatumOrderTarget {
        encode_key: try_encode_key_col,
        table,
        index: idx_email,
        pk_col: ColId::new(1),
        val_col: ColId::new(2),
        shard: &shard,
      },
      &key_refs,
      &handles,
    )
    .await
    .expect("unique bounded forward/reverse");
    txn.commit().await.expect("commit 10");

    // 2. Non-existent IndexId returns RelErr::NotFound.
    let rtxn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin read");
    let missing_err = engine
      .range(
        &rtxn,
        table,
        IndexId::new(999),
        &IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), 10),
      )
      .await
      .expect_err("missing index must error");
    assert!(matches!(missing_err, RelErr::NotFound(_)));
    rtxn.rollback().await.expect("rb");

    // 3. With 10_000 index entries and no overlay, limit=10 passes 10 directly to kv.scan.
    let mut big_txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin 10k");
    for idx in 10..10_000_i64 {
      let h = anydb_spi_rel::Handle::from_i64(idx + 1);
      let row = encode_row(&[
        (ColId::new(1), OwnedDatum::Int8(idx + 1)),
        (
          ColId::new(2),
          OwnedDatum::Text(format!("z{idx:05}@ex.io").into()),
        ),
        (ColId::new(3), OwnedDatum::Text("bulk".into())),
      ])
      .expect("encode bulk");
      big_txn
        .put(
          table,
          &shard,
          RowBytes::new(h.as_slice(), &row),
          PutMode::Insert,
        )
        .await
        .expect("insert bulk");
    }
    big_txn.commit().await.expect("commit 10k");

    let qtxn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin query");
    let before_len = engine.kv().scan_limit_li().len();
    let got = engine
      .range(
        &qtxn,
        table,
        idx_email,
        &IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), 10),
      )
      .await
      .expect("bounded limit=10");
    assert_eq!(got, handles);
    let limits_after = engine.kv().scan_limit_li();
    // Both unique (`b'u'`) and NULL (`b'n'`) bands are scanned with bounded limit=10.
    assert_eq!(limits_after[before_len..], vec![10_u32, 10_u32]);

    // 4. Overlay delete + put merges correctly with bounded fetch_limit = limit + deletes.
    let mut ov_txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin overlay");
    ov_txn
      .delete(table, &shard, &handles[0])
      .await
      .expect("del 0");
    ov_txn
      .delete(table, &shard, &handles[1])
      .await
      .expect("del 1");
    let merged_hits = engine
      .range(
        &ov_txn,
        table,
        idx_email,
        &IndexRange::forward(shard, Vec::new(), Vec::new(), 3),
      )
      .await
      .expect("overlay limit=3");
    assert_eq!(merged_hits, handles[2..5]);
    ov_txn.rollback().await.expect("rb overlay");
    qtxn.rollback().await.expect("rb q");
  });
}

#[test]
fn rv23_01_single_byte_physical_tags_and_fts_zero_byte_escaping() {
  let engine = MemRelEngine::new();
  let table = TableId::new(5010);
  let idx_email = IndexId::new(1);
  let idx_fts = IndexId::new(3);
  let fts_idx = IndexMeta::new(idx_fts, "idx_bio_fts", vec![ColId::new(4)])
    .with_kind(IndexKind::Gin { raw: Vec::new() });
  let mut meta = user_table_meta(table, vec![ColId::new(1)]);
  meta.index_li.push(fts_idx);
  engine.register_table(meta);

  let tbl = engine.table_handle(table).expect("table handle");
  let shard = ShardKey::from_u64(77);
  let handle = anydb_spi_rel::Handle::from_i64(9);

  // Physical row and index keys use single-byte `b'r'` and `b'i'` separators.
  let rkey = tbl.row_key(&shard, &handle).expect("row key");
  let mut expected_prefix = vec![b's', 8];
  expected_prefix.extend_from_slice(&77_u64.to_be_bytes());
  expected_prefix.extend_from_slice(&5010_u64.to_be_bytes());
  assert_eq!(&rkey.as_slice()[..expected_prefix.len()], expected_prefix);
  assert_eq!(rkey.as_slice()[expected_prefix.len()], b'r');
  assert_eq!(
    &rkey.as_slice()[expected_prefix.len() + 1..],
    handle.as_slice()
  );

  let ikey = tbl
    .index_key(&shard, idx_email, &[Datum::Text("alpha")])
    .expect("index key");
  assert_eq!(ikey.as_slice()[expected_prefix.len()], b'i');
  assert_eq!(
    &ikey.as_slice()[expected_prefix.len() + 1..expected_prefix.len() + 9],
    &1_u64.to_be_bytes()
  );
  assert_eq!(ikey.as_slice()[expected_prefix.len() + 9], b'u');

  // Text escaping preserves ordkey prefix-freedom around embedded NUL bytes.
  let mut key_a = Vec::new();
  let mut key_a_nul_b = Vec::new();
  try_encode_key_col(&[Datum::Text("a")], &mut key_a).expect("encode a");
  try_encode_key_col(&[Datum::Text("a\0b")], &mut key_a_nul_b).expect("encode a_nul_b");
  assert!(!key_a_nul_b.starts_with(&key_a));
  assert!(!key_a.starts_with(&key_a_nul_b));

  // GIN FTS posting uses single-byte `b'f'` separator and `\0\0`-terminated token encoding.
  block_on(async {
    let mut txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin");
    let row = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(9)),
      (ColId::new(2), OwnedDatum::Text("fts@ex.io".into())),
      (ColId::new(3), OwnedDatum::Text("tag".into())),
      (ColId::new(4), OwnedDatum::Text("kernel".into())),
    ])
    .expect("encode");
    txn
      .put(
        table,
        &shard,
        RowBytes::new(handle.as_slice(), &row),
        PutMode::Insert,
      )
      .await
      .expect("put");
    txn.commit().await.expect("commit");

    let mut fts_start = expected_prefix.clone();
    fts_start.push(b'f');
    fts_start.extend_from_slice(&idx_fts.get().to_be_bytes());
    let mut fts_end = fts_start.clone();
    *fts_end.last_mut().unwrap() += 1;
    let pairs = engine
      .kv()
      .scan(
        &KeyRange::forward(fts_start.clone(), fts_end, 16),
        None,
        None,
      )
      .await
      .expect("kv scan fts");
    assert_eq!(pairs.len(), 1);
    let expected_tok_suffix = [b"kernel".as_slice(), &[0, 0], handle.as_slice()].concat();
    assert_eq!(
      &pairs[0].key[fts_start.len()..],
      expected_tok_suffix.as_slice()
    );
  });
}

#[test]
fn r5l3_04_cross_db_table_meta_and_gin_two_pointer_diff() {
  let engine = MemRelEngine::new();
  let db1 = DatabaseId::new(1);
  let db2 = DatabaseId::new(2);
  let table = TableId::new(5014);
  let idx_fts = IndexId::new(3);
  let mut meta = user_table_meta(table, vec![ColId::new(1)]);
  meta
    .column_li
    .push(ColumnMeta::new(ColId::new(4), "bio", SqlType::Text));
  meta.index_li.push(
    IndexMeta::new(idx_fts, "idx_bio_fts", vec![ColId::new(4)])
      .with_kind(IndexKind::Gin { raw: Vec::new() }),
  );
  engine.register_table(meta);

  block_on(async {
    assert_eq!(
      engine
        .table_meta(db1, table)
        .await
        .expect("db1 table")
        .db_id,
      db1
    );
    assert!(matches!(
      engine.table_meta(db2, table).await,
      Err(RelErr::NotFound(_))
    ));

    let shard = ShardKey::from_u64(17);
    let handle = anydb_spi_rel::Handle::from_i64(1);
    let mut txn = engine
      .begin(TenantId::ROOT, db1, SchemaId::new(1), table)
      .await
      .expect("begin");
    let row_old = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("gin@ex.io".into())),
      (ColId::new(3), OwnedDatum::Text("tag".into())),
      (
        ColId::new(4),
        OwnedDatum::Text("alpha gamma epsilon".into()),
      ),
    ])
    .expect("encode old");
    txn
      .put(
        table,
        &shard,
        RowBytes::new(handle.as_slice(), &row_old),
        PutMode::Insert,
      )
      .await
      .expect("insert");
    let row_new = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("gin@ex.io".into())),
      (ColId::new(3), OwnedDatum::Text("tag".into())),
      (ColId::new(4), OwnedDatum::Text("beta gamma zeta".into())),
    ])
    .expect("encode new");
    txn
      .put(
        table,
        &shard,
        RowBytes::new(handle.as_slice(), &row_new),
        PutMode::Update,
      )
      .await
      .expect("update");
    txn.commit().await.expect("commit");

    let mut fts_start = vec![b's', 8];
    fts_start.extend_from_slice(&17_u64.to_be_bytes());
    fts_start.extend_from_slice(&table.get().to_be_bytes());
    fts_start.push(b'f');
    fts_start.extend_from_slice(&idx_fts.get().to_be_bytes());
    let mut fts_end = fts_start.clone();
    *fts_end.last_mut().unwrap() += 1;
    let pairs = engine
      .kv()
      .scan(
        &KeyRange::forward(fts_start.clone(), fts_end, 16),
        None,
        None,
      )
      .await
      .expect("scan fts");
    let suffix_li: Vec<&[u8]> = pairs.iter().map(|p| &p.key[fts_start.len()..]).collect();
    let expected: Vec<Vec<u8>> = ["beta", "gamma", "zeta"]
      .into_iter()
      .map(|tok| [tok.as_bytes(), &[0, 0], handle.as_slice()].concat())
      .collect();
    let expected_refs: Vec<&[u8]> = expected.iter().map(Vec::as_slice).collect();
    assert_eq!(suffix_li, expected_refs);
  });
}
