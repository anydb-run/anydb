use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_rel::{MemRelEngine, conformance, encode_row};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_rel::{
  ColumnMeta, DEFAULT_DDL_BATCH_ROW, DdlJobSpec, DdlJobState, Handle, HandleLayout, IndexMeta,
  IndexState, PutMode, RelAutoId, RelCatalog, RelDdl, RelErr, RelIndex, RelTable, RelTxn,
  RowBytes, SchemaFence, SchemaState, ShardKey, TableKind, TableMeta,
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
  let email_idx = IndexMeta::new(IndexId::new(1), "idx_email", vec![ColId::new(2)]).with_unique(true);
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
        .put(table, &shard, RowBytes::new(h1.as_slice(), &r1), PutMode::Update)
        .await,
      Err(RelErr::NotFound(_))
    ));
    wtxn
      .put(table, &shard, RowBytes::new(h1.as_slice(), &r1), PutMode::Upsert)
      .await
      .expect("upsert insert");
    assert!(matches!(
      wtxn
        .put(table, &shard, RowBytes::new(h1.as_slice(), &r1), PutMode::Insert)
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
      RelIndex::lookup(&engine, &wtxn, table, idx_email, &[Datum::Text("one@ex.io")])
        .await
        .expect("old email gone")
        .is_empty()
    );
    assert_eq!(
      RelIndex::lookup(&engine, &wtxn, table, idx_email, &[Datum::Text("one_new@ex.io")])
        .await
        .expect("new email visible"),
      vec![h1.clone()]
    );
    wtxn
      .put(table, &shard, RowBytes::new(h2.as_slice(), &r2), PutMode::Insert)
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
      .put(table, &shard, RowBytes::new(h1.as_slice(), &r1), PutMode::Insert)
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
      .put(
        raw_key.into_vec(),
        conformance::CORRUPT_SROW_BYTES.to_vec(),
      )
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

    let b1 = engine.step(job_id, DEFAULT_DDL_BATCH_ROW).await.expect("b1");
    assert_eq!(b1.schema_state, SchemaState::WriteReorg);
    assert_eq!(b1.processed_row, 256);

    let b2 = engine.step(job_id, DEFAULT_DDL_BATCH_ROW).await.expect("b2");
    assert_eq!(b2.schema_state, SchemaState::WriteReorg);
    assert_eq!(b2.processed_row, 512);

    let b3 = engine.step(job_id, DEFAULT_DDL_BATCH_ROW).await.expect("b3");
    assert_eq!(b3.schema_state, SchemaState::WriteReorg);
    assert_eq!(b3.processed_row, 600);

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

    assert!(matches!(
      engine.await_fence(stale, None).await,
      Err(RelErr::SchemaFence(_))
    ));
    assert!(engine.await_fence(p4.fence, None).await.is_ok());
  });
}
