use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_rel::{MemRelEngine, conformance, encode_key_col, encode_row};
use anydb_spi_kv::{CdcCursor, CdcSource, KeyRange, KvErr, KvStore, KvTxn};
use anydb_spi_rel::{
  CdcBuf, ColumnMeta, Handle, HandleLayout, IndexKind, IndexMeta, IndexRange, PutMode, RelAutoId,
  RelCdc, RelErr, RelIndex, RelScan, RelTable, RelTxn, RowBatch, RowBytes, RowRange, ShardKey,
  TableKind, TableMeta,
};
use anydb_spi_type::{
  ColId, DatabaseId, Datum, IndexId, OrgId, OwnedDatum, SchemaId, SchemaVer, SqlType, TableId,
  TenantId,
};

fn block_on<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(val) => val,
    Poll::Pending => panic!("mock future unexpectedly returned Pending"),
  }
}

fn user_table_meta(table_id: TableId, shard_by: Vec<ColId>) -> TableMeta {
  let email_idx =
    IndexMeta::new(IndexId::new(1), "idx_email", vec![ColId::new(2)]).with_unique(true);
  let tag_idx = IndexMeta::new(IndexId::new(2), "idx_tag", vec![ColId::new(3)]);
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id,
    name: "account".into(),
    kind: TableKind::User,
    version: SchemaVer::new(1),
    handle: HandleLayout::IntPk(ColId::new(1)),
    shard_by,
    colocation_group: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "email", SqlType::Text),
      ColumnMeta::new(ColId::new(3), "tag", SqlType::Text),
    ],
    index_li: vec![email_idx, tag_idx],
    partition: None,
    rls: false,
    force_rls: false,
  }
}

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
    let h1 = Handle::from_i64(1);
    let h2 = Handle::from_i64(2);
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
    let bad_handle = Handle::from_i64(99);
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
  use anydb_mock_rel::encode_key_col;
  use anydb_spi_rel::IndexRange;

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
      let h = Handle::from_i64(id);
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
        encode_key: encode_key_col,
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
      let h = Handle::from_i64(idx + 1);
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
  let handle = Handle::from_i64(9);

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
  encode_key_col(&[Datum::Text("a")], &mut key_a);
  encode_key_col(&[Datum::Text("a\0b")], &mut key_a_nul_b);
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
fn rv23_02_large_overlay_btree_range_order_and_bounds() {
  let engine = MemRelEngine::new();
  let table = TableId::new(5011);
  let idx_email = IndexId::new(1);
  let idx_tag = IndexId::new(2);
  let shard = ShardKey::from_u64(88);
  engine.register_table(user_table_meta(table, vec![ColId::new(1)]));

  block_on(async {
    // Commit two baseline rows before opening the large uncommitted overlay transaction.
    let h_base_del = Handle::from_i64(1);
    let h_base_keep = Handle::from_i64(2);
    let mut seed = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin seed");
    for (h, email, tag) in [
      (&h_base_del, "k00001@ex.io", "shared"),
      (&h_base_keep, "k00002@ex.io", "shared"),
    ] {
      let row = encode_row(&[
        (ColId::new(1), OwnedDatum::Int8(1)),
        (ColId::new(2), OwnedDatum::Text(email.into())),
        (ColId::new(3), OwnedDatum::Text(tag.into())),
      ])
      .expect("encode seed");
      seed
        .put(
          table,
          &shard,
          RowBytes::new(h.as_slice(), &row),
          PutMode::Insert,
        )
        .await
        .expect("put seed");
    }
    seed.commit().await.expect("commit seed");

    let mut txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin large overlay");
    txn
      .delete(table, &shard, &h_base_del)
      .await
      .expect("del base");

    for idx in 10..10_010_i64 {
      let h = Handle::from_i64(idx);
      let tag = if idx == 5_000 { "target" } else { "bulk" };
      let row = encode_row(&[
        (ColId::new(1), OwnedDatum::Int8(idx)),
        (
          ColId::new(2),
          OwnedDatum::Text(format!("k{idx:05}@ex.io").into()),
        ),
        (ColId::new(3), OwnedDatum::Text(tag.into())),
      ])
      .expect("encode overlay row");
      txn
        .put(
          table,
          &shard,
          RowBytes::new(h.as_slice(), &row),
          PutMode::Insert,
        )
        .await
        .expect("put overlay");
    }

    // Lookup inside uncommitted 10k overlay finds the exact matching handles.
    let target_hits = engine
      .lookup(&txn, table, idx_tag, &[Datum::Text("target")])
      .await
      .expect("lookup target");
    assert_eq!(target_hits, vec![Handle::from_i64(5_000)]);

    let shared_hits = engine
      .lookup(&txn, table, idx_tag, &[Datum::Text("shared")])
      .await
      .expect("lookup shared");
    assert_eq!(shared_hits, vec![h_base_keep]);

    // Bounded forward, reverse, unbounded upper bound, and inverted empty range checks.
    let mut start = Vec::new();
    let mut end = Vec::new();
    encode_key_col(&[Datum::Text("k05000@ex.io")], &mut start);
    encode_key_col(&[Datum::Text("k05004@ex.io")], &mut end);

    let fwd = engine
      .range(
        &txn,
        table,
        idx_email,
        &IndexRange::forward(shard.clone(), start.clone(), end.clone(), 10),
      )
      .await
      .expect("forward range");
    assert_eq!(
      fwd,
      vec![
        Handle::from_i64(5_000),
        Handle::from_i64(5_001),
        Handle::from_i64(5_002),
        Handle::from_i64(5_003),
      ]
    );

    let rev = engine
      .range(
        &txn,
        table,
        idx_email,
        &IndexRange::reverse(shard.clone(), start.clone(), end.clone(), 2),
      )
      .await
      .expect("reverse range");
    assert_eq!(rev, vec![Handle::from_i64(5_003), Handle::from_i64(5_002)]);

    let mut tail_start = Vec::new();
    encode_key_col(&[Datum::Text("k10008@ex.io")], &mut tail_start);
    let unbounded = engine
      .range(
        &txn,
        table,
        idx_email,
        &IndexRange::forward(shard.clone(), tail_start, Vec::new(), 10),
      )
      .await
      .expect("unbounded upper");
    assert_eq!(
      unbounded,
      vec![Handle::from_i64(10_008), Handle::from_i64(10_009)]
    );

    let equal = engine
      .range(
        &txn,
        table,
        idx_email,
        &IndexRange::forward(shard.clone(), start.clone(), start.clone(), 10),
      )
      .await
      .expect("equal start == end empty range");
    assert!(equal.is_empty());

    let inv_err = engine
      .range(
        &txn,
        table,
        idx_email,
        &IndexRange::forward(shard, end, start, 10),
      )
      .await
      .expect_err("inverted start > end must return InvalidRange");
    assert!(matches!(inv_err, RelErr::Kv(err) if matches!(err.as_ref(), KvErr::InvalidRange)));

    txn.rollback().await.expect("rollback");
  });
}

#[test]
fn rv33_02_unique_range_includes_nulls_and_rollback_does_not_leak_shards() {
  let engine = MemRelEngine::new();
  let table = TableId::new(5012);
  let idx_email = IndexId::new(1);
  let shard = ShardKey::from_u64(11);
  let rolled_back_shard = ShardKey::from_u64(999);
  engine.register_table(user_table_meta(table, vec![ColId::new(1)]));

  block_on(async {
    // Seed NULL + non-NULL rows on unique(null_not_distinct = false) index.
    let mut txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin seed");
    let h_null1 = Handle::from_i64(1);
    let h_null2 = Handle::from_i64(2);
    let h_alpha = Handle::from_i64(3);
    let h_beta = Handle::from_i64(4);
    for (h, id, email) in [
      (&h_null1, 1_i64, OwnedDatum::Null),
      (&h_null2, 2_i64, OwnedDatum::Null),
      (&h_alpha, 3_i64, OwnedDatum::Text("a@ex.io".into())),
      (&h_beta, 4_i64, OwnedDatum::Text("b@ex.io".into())),
    ] {
      let row = encode_row(&[
        (ColId::new(1), OwnedDatum::Int8(id)),
        (ColId::new(2), email),
        (ColId::new(3), OwnedDatum::Text("tag".into())),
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
        .expect("put row");
    }
    txn.commit().await.expect("commit");

    // Rolled-back transaction on a brand new shard must not leak into lookup shard list.
    let mut rb_txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin rb");
    let h_rb = Handle::from_i64(99);
    let rb_row = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(99)),
      (ColId::new(2), OwnedDatum::Text("ghost@ex.io".into())),
      (ColId::new(3), OwnedDatum::Text("ghost_tag".into())),
    ])
    .expect("encode rb");
    rb_txn
      .put(
        table,
        &rolled_back_shard,
        RowBytes::new(h_rb.as_slice(), &rb_row),
        PutMode::Insert,
      )
      .await
      .expect("put rb");
    // Same uncommitted transaction still sees its staged shard before rollback.
    assert_eq!(
      engine
        .lookup(&rb_txn, table, idx_email, &[Datum::Text("ghost@ex.io")])
        .await
        .expect("uncommitted lookup"),
      vec![h_rb.clone()]
    );
    rb_txn.rollback().await.expect("rollback rb");

    // After rollback, unique index range includes NULLs first (KEY_TAG_NULL < KEY_TAG_TEXT)
    // followed by non-NULLs, and rolled-back ghost key is gone.
    let rtxn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin read");
    conformance::verify_rel_unique_index_null_range(
      &engine,
      &rtxn,
      table,
      idx_email,
      &shard,
      &[h_null1.clone(), h_null2.clone(), h_alpha, h_beta],
    )
    .await
    .expect("null-inclusive unique range conformance");
    assert!(
      engine
        .lookup(&rtxn, table, idx_email, &[Datum::Text("ghost@ex.io")])
        .await
        .expect("post-rollback lookup")
        .is_empty()
    );
    rtxn.rollback().await.expect("rb read");

    // Uncommitted new-shard write inserted cleanly in a separate check via KV scan after rollback:
    // verify KV has zero keys for rolled_back_shard and table_shard_map was not polluted.
    let mut rb_prefix = vec![b's', 8];
    rb_prefix.extend_from_slice(&999_u64.to_be_bytes());
    let mut rb_end = rb_prefix.clone();
    *rb_end.last_mut().unwrap() += 1;
    let leaked = engine
      .kv()
      .scan(&KeyRange::forward(rb_prefix, rb_end, 16), None, None)
      .await
      .expect("kv scan");
    assert!(leaked.is_empty());
  });
}

#[test]
fn rl3_03_streaming_scan_and_skip_unchanged_index_updates() {
  let engine = MemRelEngine::new();
  let table = TableId::new(5013);
  let idx_email = IndexId::new(1);
  let idx_tag = IndexId::new(2);
  let idx_fts = IndexId::new(3);
  let mut meta = user_table_meta(table, vec![ColId::new(1)]);
  meta
    .column_li
    .push(ColumnMeta::new(ColId::new(4), "bio", SqlType::Text));
  meta
    .column_li
    .push(ColumnMeta::new(ColId::new(5), "note", SqlType::Text));
  meta.index_li.push(
    IndexMeta::new(idx_fts, "idx_bio_fts", vec![ColId::new(4)])
      .with_kind(IndexKind::Gin { raw: Vec::new() }),
  );
  engine.register_table(meta);

  let shard = ShardKey::from_u64(55);
  block_on(async {
    // 1. Seed 10_000 rows, then scan with RowRange(limit = usize::MAX) in 16-row batches:
    // each batch issues bounded KV scan(<=16) rather than materializing all 10_000 rows upfront.
    let mut seed = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin seed");
    for idx in 0..10_000_i64 {
      let h = Handle::from_i64(idx);
      let row = encode_row(&[
        (ColId::new(1), OwnedDatum::Int8(idx)),
        (
          ColId::new(2),
          OwnedDatum::Text(format!("m{idx:05}@ex.io").into()),
        ),
        (ColId::new(3), OwnedDatum::Text("common".into())),
        (ColId::new(4), OwnedDatum::Text("kernel storage".into())),
        (ColId::new(5), OwnedDatum::Text("init".into())),
      ])
      .expect("encode seed");
      seed
        .put(
          table,
          &shard,
          RowBytes::new(h.as_slice(), &row),
          PutMode::Insert,
        )
        .await
        .expect("insert");
    }
    seed.commit().await.expect("commit 10k");

    let mut cursor = CdcCursor::ZERO;
    loop {
      let page = engine
        .kv()
        .poll_cdc(cursor, 1024, None)
        .await
        .expect("drain cdc");
      cursor = page.next_cursor;
      if !page.has_more {
        break;
      }
    }

    let rtxn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin scan");
    let before_scan_cnt = engine.kv().scan_limit_li().len();
    let mut scan = rtxn
      .scan(
        table,
        &RowRange {
          shard: shard.clone(),
          start: Vec::new(),
          end: Vec::new(),
          reverse: false,
          limit: usize::MAX,
        },
      )
      .await
      .expect("open streaming scan");
    let mut row_batch = RowBatch::new();
    let mut total_rows = 0_usize;
    let first_batch = scan
      .next_batch(&mut row_batch, 16)
      .await
      .expect("first batch");
    assert_eq!(first_batch, 16);
    total_rows += first_batch;
    // Opening scan + reading first 16 rows must issue at most a 16-row KV scan, not 10_000.
    let after_first = engine.kv().scan_limit_li();
    assert_eq!(after_first[before_scan_cnt..], vec![16_u32]);

    loop {
      let n = scan.next_batch(&mut row_batch, 16).await.expect("batch");
      if n == 0 {
        break;
      }
      total_rows += n;
    }
    assert_eq!(total_rows, 10_000);
    drop(scan);
    rtxn.rollback().await.expect("rb scan");

    // 2. Updating ONLY non-indexed column (ColId(5)) stages zero index Put/Delete mutations.
    let h0 = Handle::from_i64(0);
    let mut upd_txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin update");
    let updated_non_idx = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(0)),
      (ColId::new(2), OwnedDatum::Text("m00000@ex.io".into())),
      (ColId::new(3), OwnedDatum::Text("common".into())),
      (ColId::new(4), OwnedDatum::Text("kernel storage".into())),
      (ColId::new(5), OwnedDatum::Text("updated-note".into())),
    ])
    .expect("encode non-idx update");
    upd_txn
      .put(
        table,
        &shard,
        RowBytes::new(h0.as_slice(), &updated_non_idx),
        PutMode::Update,
      )
      .await
      .expect("update non-indexed col");
    upd_txn.commit().await.expect("commit non-idx update");

    let page = engine
      .kv()
      .poll_cdc(cursor, 64, None)
      .await
      .expect("poll cdc non-idx update");
    // Exactly 1 KV mutation (the primary row put); 0 index deletes and 0 index puts.
    assert_eq!(page.event_li.len(), 1);
    cursor = page.next_cursor;

    // 3. Updating indexed columns emits only changed index entries + primary row.
    let mut idx_upd = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin idx update");
    let updated_email = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(0)),
      (ColId::new(2), OwnedDatum::Text("renamed@ex.io".into())),
      (ColId::new(3), OwnedDatum::Text("common".into())),
      (ColId::new(4), OwnedDatum::Text("kernel engine".into())),
      (ColId::new(5), OwnedDatum::Text("updated-note".into())),
    ])
    .expect("encode idx update");
    idx_upd
      .put(
        table,
        &shard,
        RowBytes::new(h0.as_slice(), &updated_email),
        PutMode::Update,
      )
      .await
      .expect("update indexed col");
    idx_upd.commit().await.expect("commit idx update");

    let mut rel_cdc = CdcBuf::default();
    let emitted = engine
      .poll_into(cursor, 64, &mut rel_cdc)
      .await
      .expect("poll rel cdc");
    // Primary row put + unique email delete + unique email put = 3 RelCdc events (FTS diff skipped
    // unchanged `kernel` token, and unchanged `idx_tag` emitted 0 events).
    assert_eq!(emitted, 3);
    let qtxn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin verify");
    assert!(
      engine
        .lookup(&qtxn, table, idx_email, &[Datum::Text("m00000@ex.io")])
        .await
        .expect("old email gone")
        .is_empty()
    );
    assert_eq!(
      engine
        .lookup(&qtxn, table, idx_email, &[Datum::Text("renamed@ex.io")])
        .await
        .expect("new email found"),
      vec![h0.clone()]
    );
    assert!(
      engine
        .lookup(&qtxn, table, idx_tag, &[Datum::Text("common")])
        .await
        .expect("unchanged tag still indexed")
        .contains(&h0)
    );
    qtxn.rollback().await.expect("rb verify");
  });
}
