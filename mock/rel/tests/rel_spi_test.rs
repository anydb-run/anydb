use core::{
  future::Future,
  mem::size_of,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_rel::{MemRelEngine, conformance, decode_row, encode_row, shard_prefix_of};
use anydb_spi_kv::CdcCursor;
use anydb_spi_rel::{
  CdcBuf, ColumnMeta, DEFAULT_DDL_BATCH_ROW, DatabaseMeta, DdlJobSpec, DdlJobState, Handle,
  HandleLayout, IndexKind, IndexMeta, IndexState, PartBound, PartitionDef, PartitionMeta,
  PartitionStrategy, Predicate, RawRow, RelAutoId, RelCatalog, RelCdc, RelDdl, RelErr, RelFts,
  RelIndex, RelPartition, RelScan, RelTable, RelTxn, RelUniqueConstraint, RowBatch, RowBytes,
  RowRange, SchemaFence, SchemaState, ShardKey, TableKind, TableMeta, TsQuerySpec, UniqueVerdict,
};
use anydb_spi_type::{
  ColId, CommitTs, DatabaseId, Datum, IndexId, OrgId, OwnedDatum, PartitionId, RowRef, SchemaId,
  SchemaVer, SqlType, TableId, TenantId,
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
  let mut email_idx = IndexMeta::new(IndexId::new(1), "idx_email", vec![ColId::new(2)]);
  email_idx.unique = true;
  let tag_idx = IndexMeta::new(IndexId::new(2), "idx_tag", vec![ColId::new(3)]);
  let fts_idx = IndexMeta::new(IndexId::new(3), "idx_bio_fts", vec![ColId::new(4)])
    .with_kind(IndexKind::Gin { raw: Vec::new() });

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
      ColumnMeta::new(ColId::new(4), "bio", SqlType::Text),
    ],
    index_li: vec![email_idx, tag_idx, fts_idx],
    partition: None,
    rls: false,
    force_rls: false,
  }
}

fn assert_copy<T: Copy>() {}

#[test]
fn rel_err_size_and_raw_row_copy() {
  assert!(size_of::<RelErr>() <= 24);
  assert_copy::<RawRow<'_>>();
}

#[test]
fn unique_constraint_verdicts_and_conflict_rejection() {
  let engine = MemRelEngine::new();
  let table = TableId::new(4096);
  let idx_email = IndexId::new(1);
  let shard = ShardKey::from_u64(TenantId::ROOT.get());
  engine.register_table(user_table_meta(table, vec![ColId::new(1)]));

  block_on(async {
    let mut txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin txn");

    let h1 = Handle::from_i64(1);
    let h2 = Handle::from_i64(2);
    assert_eq!(
      engine
        .check(&txn, table, idx_email, &[Datum::Text("a@example.com")], &h1)
        .await
        .expect("check free"),
      UniqueVerdict::Free
    );

    let row1 = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("a@example.com".into())),
      (ColId::new(3), OwnedDatum::Text("vip".into())),
      (ColId::new(4), OwnedDatum::Text("rust database".into())),
    ]);
    txn
      .insert(table, &shard, RowBytes::new(h1.as_slice(), &row1))
      .await
      .expect("insert row1");

    assert_eq!(
      engine
        .check(&txn, table, idx_email, &[Datum::Text("a@example.com")], &h1)
        .await
        .expect("check same"),
      UniqueVerdict::SameHandle
    );
    assert_eq!(
      engine
        .check(&txn, table, idx_email, &[Datum::Text("a@example.com")], &h2)
        .await
        .expect("check conflict"),
      UniqueVerdict::Conflict
    );

    let row2_dup = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(2)),
      (ColId::new(2), OwnedDatum::Text("a@example.com".into())),
      (ColId::new(3), OwnedDatum::Text("std".into())),
      (ColId::new(4), OwnedDatum::Text("other".into())),
    ]);
    let err = txn
      .insert(table, &shard, RowBytes::new(h2.as_slice(), &row2_dup))
      .await
      .expect_err("duplicate unique insert must fail");
    assert_eq!(err, RelErr::UniqueViolation { index: idx_email });

    // Null unique values remain distinct when null_not_distinct is false.
    let row_null_1 = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(10)),
      (ColId::new(2), OwnedDatum::Null),
    ]);
    let row_null_2 = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(11)),
      (ColId::new(2), OwnedDatum::Null),
    ]);
    txn
      .insert(
        table,
        &shard,
        RowBytes::new(Handle::from_i64(10).as_slice(), &row_null_1),
      )
      .await
      .expect("insert null1");
    txn
      .insert(
        table,
        &shard,
        RowBytes::new(Handle::from_i64(11).as_slice(), &row_null_2),
      )
      .await
      .expect("insert null2");

    txn.commit().await.expect("commit");
  });
}

#[test]
fn secondary_and_fts_index_symmetry_no_orphans() {
  let engine = MemRelEngine::new();
  let table = TableId::new(4097);
  let idx_email = IndexId::new(1);
  let idx_tag = IndexId::new(2);
  let idx_fts = IndexId::new(3);
  let shard = ShardKey::from_u64(42);
  engine.register_table(user_table_meta(table, vec![ColId::new(1)]));

  block_on(async {
    let h1 = Handle::from_i64(1);
    let mut txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin");
    let v1 = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("old@example.com".into())),
      (ColId::new(3), OwnedDatum::Text("alpha".into())),
      (ColId::new(4), OwnedDatum::Text("alpha search engine".into())),
    ]);
    txn
      .insert(table, &shard, RowBytes::new(h1.as_slice(), &v1))
      .await
      .expect("insert");
    txn.commit().await.expect("commit insert");

    // Update row and verify old index and FTS entries are cleanly removed.
    let mut txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin update");
    let v2 = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("new@example.com".into())),
      (ColId::new(3), OwnedDatum::Text("beta".into())),
      (ColId::new(4), OwnedDatum::Text("beta storage kernel".into())),
    ]);
    txn
      .update(table, &shard, &h1, RowBytes::from_val(&v2))
      .await
      .expect("update");
    txn.commit().await.expect("commit update");

    let rtxn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin read");
    assert!(
      RelIndex::lookup(&engine, &rtxn, table, idx_email, &[Datum::Text("old@example.com")])
        .await
        .expect("lookup old email")
        .is_empty()
    );
    assert_eq!(
      RelIndex::lookup(&engine, &rtxn, table, idx_email, &[Datum::Text("new@example.com")])
        .await
        .expect("lookup new email"),
      vec![h1.clone()]
    );
    assert!(
      RelIndex::lookup(&engine, &rtxn, table, idx_tag, &[Datum::Text("alpha")])
        .await
        .expect("lookup old tag")
        .is_empty()
    );
    assert_eq!(
      RelIndex::lookup(&engine, &rtxn, table, idx_tag, &[Datum::Text("beta")])
        .await
        .expect("lookup new tag"),
      vec![h1.clone()]
    );
    assert!(
      engine
        .search(
          &rtxn,
          table,
          idx_fts,
          &TsQuerySpec {
            term_li: vec!["alpha".into()],
            require_all: true,
          },
          10
        )
        .await
        .expect("fts old")
        .is_empty()
    );
    assert_eq!(
      engine
        .search(
          &rtxn,
          table,
          idx_fts,
          &TsQuerySpec {
            term_li: vec!["beta".into(), "storage".into()],
            require_all: true,
          },
          10
        )
        .await
        .expect("fts new")
        .len(),
      1
    );
    rtxn.rollback().await.expect("rollback read");

    // Stage a delete + insert and roll it back: committed entries must remain intact.
    let mut rb_txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin rb");
    let h2 = Handle::from_i64(2);
    let temp = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(2)),
      (ColId::new(2), OwnedDatum::Text("ghost@example.com".into())),
      (ColId::new(3), OwnedDatum::Text("ghost".into())),
      (ColId::new(4), OwnedDatum::Text("phantom doc".into())),
    ]);
    rb_txn
      .insert(table, &shard, RowBytes::new(h2.as_slice(), &temp))
      .await
      .expect("insert ghost");
    rb_txn.delete(table, &shard, &h1).await.expect("delete h1");
    rb_txn.rollback().await.expect("rollback");

    let check_txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin check");
    assert!(
      RelIndex::lookup(&engine, &check_txn, table, idx_email, &[Datum::Text("ghost@example.com")])
        .await
        .expect("lookup ghost")
        .is_empty()
    );
    assert_eq!(
      RelIndex::lookup(&engine, &check_txn, table, idx_email, &[Datum::Text("new@example.com")])
        .await
        .expect("lookup surviving")
        .len(),
      1
    );
    check_txn.rollback().await.expect("end check");

    // Now commit delete and verify zero orphan index/FTS entries remain.
    let mut dtxn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin delete");
    dtxn.delete(table, &shard, &h1).await.expect("delete");
    dtxn.commit().await.expect("commit delete");

    let final_txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin final");
    assert!(
      final_txn
        .get(table, &shard, &h1, &[])
        .await
        .expect("get deleted")
        .is_none()
    );
    assert!(
      RelIndex::lookup(&engine, &final_txn, table, idx_email, &[Datum::Text("new@example.com")])
        .await
        .expect("email orphan")
        .is_empty()
    );
    assert!(
      RelIndex::lookup(&engine, &final_txn, table, idx_tag, &[Datum::Text("beta")])
        .await
        .expect("tag orphan")
        .is_empty()
    );
    assert!(
      engine
        .search(
          &final_txn,
          table,
          idx_fts,
          &TsQuerySpec {
            term_li: vec!["kernel".into()],
            require_all: false,
          },
          10
        )
        .await
        .expect("fts orphan")
        .is_empty()
    );
    final_txn.rollback().await.expect("end final");
  });
}

#[test]
fn ddl_five_state_pipeline_backfill_and_fence() {
  let engine = MemRelEngine::new();
  let table = TableId::new(4098);
  engine.register_table(user_table_meta(table, Vec::new()));

  block_on(async {
    let mut new_idx = IndexMeta::new(IndexId::new(9), "idx_online", vec![ColId::new(3)]);
    new_idx.state = IndexState::Absent;
    let job_id = engine
      .submit(DdlJobSpec {
        job_id: None,
        table,
        index: Some(new_idx),
        column: None,
        target_state: SchemaState::Public,
        total_row: 600,
      })
      .await
      .expect("submit ddl");

    let p1 = engine.step(job_id, DEFAULT_DDL_BATCH_ROW).await.expect("s1");
    assert_eq!(p1.schema_state, SchemaState::DeleteOnly);
    assert!(!p1.schema_state.maintains_write());
    assert!(!p1.done);

    let p2 = engine.step(job_id, DEFAULT_DDL_BATCH_ROW).await.expect("s2");
    assert_eq!(p2.schema_state, SchemaState::WriteOnly);
    assert!(p2.schema_state.maintains_write());
    assert!(!p2.schema_state.is_public());

    let p3 = engine.step(job_id, DEFAULT_DDL_BATCH_ROW).await.expect("s3");
    assert_eq!(p3.schema_state, SchemaState::WriteReorg);
    assert_eq!(p3.processed_row, 0);

    // Backfill advances in chunks of batch_row before promoting to Public.
    let b1 = engine.step(job_id, DEFAULT_DDL_BATCH_ROW).await.expect("b1");
    assert_eq!(b1.schema_state, SchemaState::WriteReorg);
    assert_eq!(b1.processed_row, 256);

    let b2 = engine.step(job_id, DEFAULT_DDL_BATCH_ROW).await.expect("b2");
    assert_eq!(b2.schema_state, SchemaState::WriteReorg);
    assert_eq!(b2.processed_row, 512);

    let b3 = engine.step(job_id, DEFAULT_DDL_BATCH_ROW).await.expect("b3");
    assert_eq!(b3.schema_state, SchemaState::WriteReorg);
    assert_eq!(b3.processed_row, 600);

    // Stale in-flight fence blocks promotion to Public.
    let stale = SchemaFence::new(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      table,
      SchemaVer::new(1),
    );
    engine.add_in_flight_fence(stale);
    let err = engine
      .step(job_id, DEFAULT_DDL_BATCH_ROW)
      .await
      .expect_err("stale fence must block Public");
    assert!(matches!(err, RelErr::SchemaFence(_)));
    engine.release_in_flight_fence(stale);

    // Injected fence failure also rejects await_fence.
    engine.set_fail_fence(true);
    let latest_meta = engine
      .table_meta(DatabaseId::new(1), table)
      .await
      .expect("meta");
    let latest_fence = SchemaFence::from_meta(TenantId::ROOT, &latest_meta);
    assert!(matches!(
      engine.await_fence(latest_fence, None).await,
      Err(RelErr::SchemaFence(_))
    ));
    engine.set_fail_fence(false);

    let p4 = engine.step(job_id, DEFAULT_DDL_BATCH_ROW).await.expect("s4");
    assert_eq!(p4.schema_state, SchemaState::Public);
    assert_eq!(p4.state, DdlJobState::Done);
    assert!(p4.done);

    // Older fence is rejected after promotion.
    assert!(matches!(
      engine.await_fence(stale, None).await,
      Err(RelErr::SchemaFence(_))
    ));
    assert!(engine.await_fence(p4.fence, None).await.is_ok());
  });
}

#[test]
fn row_batch_and_cdc_buf_reuse_without_growth() {
  let engine = MemRelEngine::new();
  let table = TableId::new(4099);
  let shard = ShardKey::from_u64(7);
  engine.register_table(user_table_meta(table, vec![ColId::new(1)]));

  block_on(async {
    let mut txn1 = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin 1");
    for i in 1..=6i64 {
      let row = encode_row(&[
        (ColId::new(1), OwnedDatum::Int8(i)),
        (ColId::new(2), OwnedDatum::Text(format!("u{i}@ex.io").into())),
        (ColId::new(3), OwnedDatum::Text("tag".into())),
      ]);
      txn1
        .insert(table, &shard, RowBytes::new(Handle::from_i64(i).as_slice(), &row))
        .await
        .expect("insert");
    }
    let c1 = txn1.commit().await.expect("commit 1");

    let mut txn2 = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin 2");
    for i in 7..=12i64 {
      let row = encode_row(&[
        (ColId::new(1), OwnedDatum::Int8(i)),
        (ColId::new(2), OwnedDatum::Text(format!("u{i}@ex.io").into())),
        (ColId::new(3), OwnedDatum::Text("tag".into())),
      ]);
      txn2
        .insert(table, &shard, RowBytes::new(Handle::from_i64(i).as_slice(), &row))
        .await
        .expect("insert");
    }
    let c2 = txn2.commit().await.expect("commit 2");
    assert!(c2.commit_ts > c1.commit_ts);

    let rtxn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin scan");
    let mut scan = rtxn
      .scan(table, &RowRange::all_in_shard(shard.clone(), 100))
      .await
      .expect("open scan");

    let mut batch = RowBatch::with_capacity(4096, 8);
    let cap_before = batch.capacity();
    let mut total = 0usize;
    loop {
      let n = scan.next_batch(&mut batch, 4).await.expect("next_batch");
      if n == 0 {
        break;
      }
      for row in batch.iter() {
        assert!(decode_row(row.val).is_some());
      }
      assert_eq!(batch.capacity(), cap_before);
      total += n;
    }
    assert_eq!(total, 12);
    rtxn.rollback().await.expect("end scan");

    let mut cdc_buf = CdcBuf::with_capacity(8192, 64, 64);
    let cdc_cap_before = cdc_buf.capacity();
    let n1_a = engine
      .poll_into(CdcCursor::ZERO, 7, &mut cdc_buf)
      .await
      .expect("poll 1a");
    assert_eq!(n1_a, 7);
    assert!(cdc_buf.has_more());
    assert_eq!(cdc_buf.commit_ts(), CommitTs::new(c1.commit_ts));
    assert_eq!(cdc_buf.next_cursor().commit_ts, c1.commit_ts);
    assert!(cdc_buf.next_cursor().seq > 0);
    assert_eq!(cdc_buf.capacity(), cdc_cap_before);

    let n1_b = engine
      .poll_into(cdc_buf.next_cursor(), 11, &mut cdc_buf)
      .await
      .expect("poll 1b");
    assert_eq!(n1_b, 11);
    assert_eq!(cdc_buf.commit_ts(), CommitTs::new(c1.commit_ts));
    assert_eq!(cdc_buf.capacity(), cdc_cap_before);

    let n2 = engine
      .poll_into(cdc_buf.next_cursor(), 18, &mut cdc_buf)
      .await
      .expect("poll 2");
    assert_eq!(n2, 18);
    assert!(!cdc_buf.has_more());
    assert_eq!(cdc_buf.commit_ts(), CommitTs::new(c2.commit_ts));
    assert_eq!(cdc_buf.capacity(), cdc_cap_before);
  });
}

#[test]
fn row_batch_full_pauses_and_oversized_row_returns_error() {
  let engine = MemRelEngine::new();
  let table = TableId::new(4100);
  engine.register_table(user_table_meta(table, Vec::new()));
  let shard = ShardKey::default();

  block_on(async {
    let mut txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin");
    for id in 1..=2i64 {
      let row = encode_row(&[
        (ColId::new(1), OwnedDatum::Int8(id)),
        (ColId::new(2), OwnedDatum::Text(format!("u{id}@ex.io").into())),
        (ColId::new(3), OwnedDatum::Text("t".into())),
      ]);
      txn
        .insert(table, &shard, RowBytes::new(Handle::from_i64(id).as_slice(), &row))
        .await
        .expect("insert");
    }
    let big_row = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(3)),
      (ColId::new(2), OwnedDatum::Text("big@ex.io".into())),
      (ColId::new(3), OwnedDatum::Text("x".repeat(256).into())),
    ]);
    txn
      .insert(table, &shard, RowBytes::new(Handle::from_i64(3).as_slice(), &big_row))
      .await
      .expect("insert big");
    txn.commit().await.expect("commit");

    let rtxn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin scan");
    let mut scan = rtxn
      .scan(table, &RowRange::all_in_shard(shard.clone(), 16))
      .await
      .expect("open scan");

    // Tight byte cap fits one small row at a time, then errors cleanly on the oversized row.
    let mut tight = RowBatch::with_max_byte(64);
    assert_eq!(scan.next_batch(&mut tight, 8).await.expect("batch 1"), 1);
    assert_eq!(scan.next_batch(&mut tight, 8).await.expect("batch 2"), 1);
    let err = scan
      .next_batch(&mut tight, 8)
      .await
      .expect_err("oversized row must error");
    assert_eq!(err, RelErr::RowTooLarge);
    rtxn.rollback().await.expect("end scan");
  });
}

#[test]
fn autoid_monotonicity_exhaustion_partition_and_colocation() {
  let engine = MemRelEngine::new();
  let table = TableId::new(4101);
  let mut meta = user_table_meta(table, vec![ColId::new(1)]);
  meta.partition = Some(PartitionMeta {
    strategy: PartitionStrategy::Range,
    key_col_li: vec![ColId::new(1)],
    part_li: vec![
      PartitionDef {
        id: PartitionId::new(10),
        name: "p0".into(),
        bound: PartBound::Range {
          lower: vec![OwnedDatum::Int8(0)],
          upper: vec![OwnedDatum::Int8(100)],
        },
      },
      PartitionDef {
        id: PartitionId::new(20),
        name: "p1".into(),
        bound: PartBound::Range {
          lower: vec![OwnedDatum::Int8(100)],
          upper: vec![OwnedDatum::Int8(200)],
        },
      },
      PartitionDef {
        id: PartitionId::new(30),
        name: "p_def".into(),
        bound: PartBound::Default,
      },
    ],
    schema_ver: SchemaVer::new(1),
  });
  engine.register_table(meta.clone());
  engine.set_autoid_cap(table, ColId::new(1), 1, 10);

  // Single-shard colocation invariant: row key and ALL index keys share exact same shard prefix.
  let tbl = engine.table_handle(table).expect("table handle");
  let shard = ShardKey::from_u64(99);
  let rkey = tbl.row_key(&shard, &Handle::from_i64(7));
  let ikey1 = tbl.index_key(&shard, IndexId::new(1), &[Datum::Text("x@y.z")]);
  let ikey2 = tbl.index_key(&shard, IndexId::new(2), &[Datum::Text("tag")]);
  let prefix_row = shard_prefix_of(rkey.as_slice()).expect("row shard prefix");
  assert_eq!(prefix_row, shard_prefix_of(ikey1.as_slice()).expect("idx1 prefix"));
  assert_eq!(prefix_row, shard_prefix_of(ikey2.as_slice()).expect("idx2 prefix"));

  // Partition pruning and routing.
  let pruned = engine.prune(
    &meta,
    &Predicate::Eq {
      col: ColId::new(1),
      val: OwnedDatum::Int8(42),
    },
  );
  assert_eq!(pruned, vec![PartitionId::new(10), PartitionId::new(30)]);

  let col_li = [ColId::new(1)];
  let datum_in = [Datum::Int8(150)];
  assert_eq!(
    engine.route(&meta, &RowRef::new(&col_li, &datum_in)).expect("route p1"),
    PartitionId::new(20)
  );
  let datum_def = [Datum::Int8(999)];
  assert_eq!(
    engine.route(&meta, &RowRef::new(&col_li, &datum_def)).expect("route default"),
    PartitionId::new(30)
  );

  // Auto-ID monotonicity and exhaustion.
  block_on(async {
    let mut txn = engine
      .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
      .await
      .expect("begin");
    let r1 = engine
      .fetch_range(&mut txn, table, ColId::new(1), 6)
      .await
      .expect("r1");
    assert_eq!((r1.start, r1.end, r1.len()), (1, 7, 6));
    let r2 = engine
      .fetch_range(&mut txn, table, ColId::new(1), 4)
      .await
      .expect("r2");
    assert_eq!((r2.start, r2.end, r2.len()), (7, 11, 4));
    let err = engine
      .fetch_range(&mut txn, table, ColId::new(1), 1)
      .await
      .expect_err("exhausted");
    assert_eq!(err, RelErr::AutoIdExhausted);
    txn.rollback().await.expect("rollback");
  });
}

#[test]
fn rel_conformance_suite() {
  let engine = MemRelEngine::new();
  let org_id = OrgId::new(1);
  let db_id = DatabaseId::new(1);
  let table_id = TableId::new(5001);
  engine.register_database(DatabaseMeta {
    org_id,
    db_id,
    name: "app".into(),
    encoding: 6,
    collate: "C".into(),
    ctype: "C".into(),
    is_template: false,
    allow_conn: true,
  });
  let meta = user_table_meta(table_id, vec![ColId::new(1)]);
  engine.register_table(meta);
  let table = engine.table_handle(table_id).unwrap();
  let shard_a = ShardKey::new(b"t1");
  let shard_b = ShardKey::new(b"t2");
  let handle = Handle::new(1i64.to_be_bytes());
  let key_col_li = [Datum::Text("a@b.test")];

  conformance::verify_rel_table(
    &table,
    &shard_a,
    &shard_b,
    &handle,
    IndexId::new(1),
    &key_col_li,
  )
  .unwrap();

  block_on(async {
    conformance::verify_rel_catalog(
      &engine,
      db_id,
      org_id,
      table_id,
      "public",
      "account",
    )
    .await
    .unwrap();

    let txn = engine
      .begin(TenantId::ROOT, db_id, SchemaId::new(1), table_id)
      .await
      .unwrap();
    let v1 = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("a@b.test".into())),
      (ColId::new(3), OwnedDatum::Text("tag1".into())),
      (ColId::new(4), OwnedDatum::Text("hello world".into())),
    ]);
    let v2 = encode_row(&[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("b@b.test".into())),
      (ColId::new(3), OwnedDatum::Text("tag2".into())),
      (ColId::new(4), OwnedDatum::Text("updated bio".into())),
    ]);
    conformance::verify_rel_txn_and_scan(txn, table_id, &shard_a, &handle, &v1, &v2)
      .await
      .unwrap();

    conformance::verify_rel_cdc(&engine, CdcCursor::ZERO, 16)
      .await
      .unwrap();
  });
}
