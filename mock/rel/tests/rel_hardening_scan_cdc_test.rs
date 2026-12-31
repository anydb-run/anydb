mod common;

use anydb_mock_rel::{MemRelEngine, conformance};
use anydb_spi_kv::{CdcCursor, CdcSource, KeyRange, KvErr, KvStore};
use anydb_spi_rel::{
  CdcBuf, ColumnMeta, DatabaseMeta, Handle, HandleLayout, IndexKind, IndexMeta, IndexRange,
  PutMode, RelCdc, RelErr, RelIndex, RelScan, RelTxn, RowBatch, RowBytes, RowRange, ShardKey,
  TableKind, TableMeta, encode_spi_row, try_encode_spi_key_col,
};
use anydb_spi_type::{
  ColId, DatabaseId, Datum, IndexId, OrgId, OwnedDatum, SchemaId, SchemaVer, SqlType, TableId,
  TenantId,
};
use common::{block_on, user_table_meta};

#[test]
fn rv23_02_large_overlay_btree_range_order_and_bounds() {
  let engine = MemRelEngine::new();
  let table = TableId::new(5011);
  let idx_email = IndexId::new(1);
  let idx_tag = IndexId::new(2);
  let shard = ShardKey::from_u64(88);
  engine.register_table(user_table_meta(table, vec![ColId::new(1)]));

  block_on(Box::pin(async {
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
      let row = encode_spi_row(&[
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
      let row = encode_spi_row(&[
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
    let target_hits = txn
      .lookup(table, &shard, idx_tag, &[Datum::Text("target")])
      .await
      .expect("lookup target");
    assert_eq!(target_hits, vec![Handle::from_i64(5_000)]);

    let shared_hits = txn
      .lookup(table, &shard, idx_tag, &[Datum::Text("shared")])
      .await
      .expect("lookup shared");
    assert_eq!(shared_hits, vec![h_base_keep]);

    // Bounded forward, reverse, unbounded upper bound, and inverted empty range checks.
    let mut start = Vec::new();
    let mut end = Vec::new();
    try_encode_spi_key_col(&[Datum::Text("k05000@ex.io")], &mut start).expect("encode start");
    try_encode_spi_key_col(&[Datum::Text("k05004@ex.io")], &mut end).expect("encode end");

    let fwd = txn
      .range(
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

    let rev = txn
      .range(
        table,
        idx_email,
        &IndexRange::reverse(shard.clone(), start.clone(), end.clone(), 2),
      )
      .await
      .expect("reverse range");
    assert_eq!(rev, vec![Handle::from_i64(5_003), Handle::from_i64(5_002)]);

    let mut tail_start = Vec::new();
    try_encode_spi_key_col(&[Datum::Text("k10008@ex.io")], &mut tail_start).expect("encode tail");
    let unbounded = txn
      .range(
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

    let equal = txn
      .range(
        table,
        idx_email,
        &IndexRange::forward(shard.clone(), start.clone(), start.clone(), 10),
      )
      .await
      .expect("equal start == end empty range");
    assert!(equal.is_empty());

    let inv_err = txn
      .range(
        table,
        idx_email,
        &IndexRange::forward(shard, end, start, 10),
      )
      .await
      .expect_err("inverted start > end must return InvalidRange");
    assert!(matches!(inv_err, RelErr::Kv(err) if matches!(err.as_ref(), KvErr::InvalidRange)));

    txn.rollback().await.expect("rollback");
  }));
}

#[test]
fn rv33_02_unique_range_includes_nulls_and_rollback_does_not_leak_shards() {
  let engine = MemRelEngine::new();
  let table = TableId::new(5012);
  let idx_email = IndexId::new(1);
  let shard = ShardKey::from_u64(11);
  let rolled_back_shard = ShardKey::from_u64(999);
  engine.register_table(user_table_meta(table, vec![ColId::new(1)]));

  block_on(Box::pin(async {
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
      let row = encode_spi_row(&[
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
    let rb_row = encode_spi_row(&[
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
      rb_txn
        .lookup(
          table,
          &rolled_back_shard,
          idx_email,
          &[Datum::Text("ghost@ex.io")]
        )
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
      &rtxn,
      table,
      idx_email,
      &shard,
      &[h_null1.clone(), h_null2.clone(), h_alpha, h_beta],
    )
    .await
    .expect("null-inclusive unique range conformance");
    assert!(
      rtxn
        .lookup(
          table,
          &rolled_back_shard,
          idx_email,
          &[Datum::Text("ghost@ex.io")]
        )
        .await
        .expect("post-rollback lookup")
        .is_empty()
    );
    rtxn.rollback().await.expect("rb read");

    // Uncommitted new-shard write inserted cleanly in a separate check via KV scan after rollback:
    // verify KV has zero keys for rolled_back_shard and rolled-back writes did not leak.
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
  }));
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
  block_on(Box::pin(async {
    // 1. Seed 10_000 rows, then scan with RowRange(limit = usize::MAX) in 16-row batches:
    // each batch issues bounded KV scan(<=16) rather than materializing all 10_000 rows upfront.
    let mut seed = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin seed");
    for idx in 0..10_000_i64 {
      let h = Handle::from_i64(idx);
      let row = encode_spi_row(&[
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
    let updated_non_idx = encode_spi_row(&[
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
    let updated_email = encode_spi_row(&[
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
      qtxn
        .lookup(table, &shard, idx_email, &[Datum::Text("m00000@ex.io")])
        .await
        .expect("old email gone")
        .is_empty()
    );
    assert_eq!(
      qtxn
        .lookup(table, &shard, idx_email, &[Datum::Text("renamed@ex.io")])
        .await
        .expect("new email found"),
      vec![h0.clone()]
    );
    assert!(
      qtxn
        .lookup(table, &shard, idx_tag, &[Datum::Text("common")])
        .await
        .expect("unchanged tag still indexed")
        .contains(&h0)
    );
    qtxn.rollback().await.expect("rb verify");
  }));
}

#[test]
fn if197_empty_nul_negative_and_multicolumn_scan_order() {
  let engine = MemRelEngine::new();
  let db_id = DatabaseId::new(1);
  let table = TableId::new(5015);
  let idx_multi = IndexId::new(1);
  engine.register_database(DatabaseMeta {
    org_id: OrgId::new(1),
    db_id,
    name: "if197".into(),
    encoding: 6,
    collate: "C".into(),
    ctype: "C".into(),
    is_template: false,
    allow_conn: true,
  });
  engine.register_table(TableMeta {
    org_id: OrgId::new(1),
    db_id,
    schema_id: SchemaId::new(1),
    table_id: table,
    name: "multi_key".into(),
    kind: TableKind::User,
    version: SchemaVer::new(1),
    handle: HandleLayout::IntPk(ColId::new(1)),
    shard_by: vec![ColId::new(1)],
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "score", SqlType::Int8),
      ColumnMeta::new(ColId::new(3), "label", SqlType::Text),
    ],
    index_li: vec![IndexMeta::new(
      idx_multi,
      "idx_score_label",
      vec![ColId::new(2), ColId::new(3)],
    )],
    partition: None,
    rls: false,
    force_rls: false,
  });

  // Hand-constructed fixed bytes for multi-column bounds: (-1, "") and (-1, "b").
  let bound_start = vec![
    0x08, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x0E, 0x00, 0x00,
  ];
  let bound_end = vec![
    0x08, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x0E, b'b', 0x00, 0x00,
  ];
  let mut encoded_start = Vec::new();
  let mut encoded_end = Vec::new();
  try_encode_spi_key_col(&[Datum::Int8(-1), Datum::Text("")], &mut encoded_start)
    .expect("encode start");
  try_encode_spi_key_col(&[Datum::Int8(-1), Datum::Text("b")], &mut encoded_end)
    .expect("encode end");
  assert_eq!(encoded_start, bound_start);
  assert_eq!(encoded_end, bound_end);

  let shard = ShardKey::from_u64(31);
  let ordered_rows = [
    (1_i64, i64::MIN, ""),
    (2_i64, -100, "z"),
    (3_i64, -1, ""),
    (4_i64, -1, "\0"),
    (5_i64, -1, "a"),
    (6_i64, -1, "a\0b"),
    (7_i64, -1, "b"),
    (8_i64, 0, ""),
    (9_i64, 0, "a\0\0b"),
    (10_i64, 5, "ok"),
  ];

  block_on(Box::pin(async {
    let mut txn = engine
      .begin(TenantId::ROOT, db_id, SchemaId::new(1), table)
      .await
      .expect("begin seed");
    for &(id, score, label) in ordered_rows.iter().rev() {
      let row = encode_spi_row(&[
        (ColId::new(1), OwnedDatum::Int8(id)),
        (ColId::new(2), OwnedDatum::Int8(score)),
        (ColId::new(3), OwnedDatum::Text(label.into())),
      ])
      .expect("encode row");
      txn
        .put(
          table,
          &shard,
          RowBytes::new(Handle::from_i64(id).as_slice(), &row),
          PutMode::Insert,
        )
        .await
        .expect("insert row");
    }
    txn.commit().await.expect("commit");

    let rtxn = engine
      .begin(TenantId::ROOT, db_id, SchemaId::new(1), table)
      .await
      .expect("begin read");
    let expected_fwd: Vec<Handle> = ordered_rows
      .iter()
      .map(|(id, ..)| Handle::from_i64(*id))
      .collect();
    let fwd = rtxn
      .range(
        table,
        idx_multi,
        &IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), usize::MAX),
      )
      .await
      .expect("forward scan");
    assert_eq!(fwd, expected_fwd);

    let sub = rtxn
      .range(
        table,
        idx_multi,
        &IndexRange::forward(shard, bound_start, bound_end, usize::MAX),
      )
      .await
      .expect("bounded multi-column scan");
    assert_eq!(
      sub,
      vec![
        Handle::from_i64(3),
        Handle::from_i64(4),
        Handle::from_i64(5),
        Handle::from_i64(6),
      ]
    );
    rtxn.rollback().await.expect("rollback read");
  }));
}
