//! Resume, cancellation, retry and recovery tests for online `CREATE INDEX`.

use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{ColId, IndexId, TimeoutBudget, TimeoutKind};
use anydb_catalog::{FIRST_USER_OID, IndexMeta};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlExecutor, DdlJobState, DdlKind, Error as DdlError, load_table,
};
use anydb_index::{Handle, Maintainer, Row};
use anydb_spi_rel::IndexState;
use anydb_store::TableStore;
use hio::Runtime;
use hio_sync::AbortSource;
use ordkey::next_key;

use super::{
  super::common::{
    TestCluster, TestResult, abort_token, backend, begin, call, safe_point_req, seed_parent,
    table_meta,
  },
  DB_ID, ObserveBackend, RecordingSafePoint, SCHEMA_ID, index_bounds, insert_row_li, named_row,
  submit_index_job, unique_row,
};

#[test]
fn backfill_rejects_a_conflicting_existing_unique_entry() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 95, 97_280);
    let index_id = IndexId::new(96);
    let mut index = IndexMeta::new(
      index_id,
      "idx_conflict",
      FIRST_USER_OID + 96,
      vec![ColId::new(2)],
    );
    index.unique = true;
    index.state = IndexState::WriteReorg;
    meta.index_li.push(index.clone());
    let seed_meta = table_meta(1, 95, 97_280);
    let row_li = vec![(1_i64, named_row(1, "a")), (2, named_row(2, "b"))];
    insert_row_li(&cluster, &seed_meta, &row_li).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let spec = store.prepare_backfill(&index)?;
    let other_row = Row::from_field_li(named_row(99, "a"));
    let write = Maintainer::with_state(&spec, IndexState::WriteReorg)
      .backfill(&other_row, &Handle::Int(99))?
      .ok_or("missing backfill entry")?;
    let value = write.value.ok_or("missing backfill value")?;
    let mut seed_txn = begin(&cluster).await?;
    seed_txn.put(&write.key, &value)?;
    seed_txn.commit().await?;
    let bounds = index_bounds(&meta, &index)?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let err = executor
      .create_index(
        &meta,
        index,
        ColId::new(1),
        8,
        safe_point_req(&safe_point, call(&abort)),
      )
      .await
      .err()
      .ok_or("conflicting existing unique entry accepted")?;
    assert!(matches!(err, DdlError::UniqueViolation(_)));
    assert_eq!(observe.get_index_cnt(), 1);
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      95,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert!(loaded.index(index_id).is_none());
    Ok(())
  }))
}

#[test]
fn backfill_resumes_from_its_durable_checkpoint() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 96, 98_304);
    let index_id = IndexId::new(97);
    let mut index = IndexMeta::new(
      index_id,
      "idx_resume",
      FIRST_USER_OID + 97,
      vec![ColId::new(2)],
    );
    index.unique = true;
    index.state = IndexState::WriteReorg;
    meta.index_li.push(index.clone());
    let seed_meta = table_meta(1, 96, 98_304);
    let row_li: Vec<_> = (1..=6_i64)
      .map(|handle| (handle, unique_row(handle)))
      .collect();
    insert_row_li(&cluster, &seed_meta, &row_li).await?;
    let store = TableStore::new(seed_meta, ColId::new(1))?;
    // Seed entries 1..=4 as committed prior to a crash checkpoint.
    let spec = store.prepare_backfill(&index)?;
    let mut seed_txn = begin(&cluster).await?;
    for handle in 1..=4_i64 {
      let row = Row::from_field_li(unique_row(handle));
      if let Some(write) = Maintainer::with_state(&spec, IndexState::WriteReorg)
        .backfill(&row, &Handle::Int(handle))?
      {
        let value = write.value.ok_or("missing backfill value")?;
        seed_txn.put(&write.key, &value)?;
      }
    }
    seed_txn.commit().await?;

    let bounds = index_bounds(&meta, &index)?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(1024);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let cursor = next_key(&store.row_key(&Handle::Int(4)));
    submit_index_job(&executor, 96, &index, cursor.clone(), 4).await?;

    let source = Rc::new(AbortSource::new());
    let token = source.token();
    observe.abort_after_scan(1, Rc::clone(&source));
    let started = executor
      .recover_index_jobs(&safe_point, TimeoutBudget::empty(), &token, 1)
      .await?;
    assert_eq!(started, 0, "the cancelled recovery must not be counted");
    let shard = executor.queue().shard_of(1);
    let page = executor
      .queue()
      .active_page(shard, None, 64 * 1024, TimeoutBudget::empty())
      .await?;
    let active = page.job_li.first().ok_or("active job disappeared")?;
    let checkpoint = active.checkpoint()?;
    assert_eq!(checkpoint.applied_n, 4);
    assert_eq!(checkpoint.cursor, cursor);
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      96,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert_eq!(
      loaded.index(index_id).map(|index| index.state),
      Some(IndexState::WriteReorg)
    );

    observe.clear_abort();
    observe.reset_counters();
    let resume_abort = abort_token();
    let started = executor
      .recover_index_jobs(&safe_point, TimeoutBudget::empty(), &resume_abort, 1)
      .await?;
    assert_eq!(started, 1);
    assert_eq!(observe.scanned_row_cnt(), 2);
    assert_eq!(observe.get_index_cnt(), 0);
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      96,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert_eq!(
      loaded.index(index_id).map(|index| index.state),
      Some(IndexState::Public)
    );
    let read_store = TableStore::new(loaded, ColId::new(1))?;
    let mut reader = begin(&cluster).await?;
    assert_eq!(
      read_store
        .scan_index(&mut reader, &index, (None, None), 100, false)
        .await?
        .len(),
      6
    );
    reader.rollback().await?;
    Ok(())
  }))
}

#[test]
fn cancelled_create_index_rolls_back_and_queues_gc() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 97, 99_328);
    let row_li: Vec<_> = (1..=6_i64)
      .map(|handle| (handle, unique_row(handle)))
      .collect();
    insert_row_li(&cluster, &meta, &row_li).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let index_id = IndexId::new(98);
    let mut index = IndexMeta::new(
      index_id,
      "idx_cancel",
      FIRST_USER_OID + 98,
      vec![ColId::new(2)],
    );
    index.unique = true;
    let bounds = index_bounds(&meta, &index)?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(1024);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let source = Rc::new(AbortSource::new());
    let token = source.token();
    observe.abort_after_scan(3, Rc::clone(&source));
    let err = executor
      .create_index(
        &meta,
        index,
        ColId::new(1),
        2,
        safe_point_req(&safe_point, call(&token)),
      )
      .await
      .err()
      .ok_or("cancelled index build completed")?;
    assert!(matches!(err, DdlError::Timeout(TimeoutKind::Statement)));
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      97,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert!(loaded.index(index_id).is_none());
    assert_eq!(
      executor.gc_pending_li(TimeoutBudget::empty()).await?.len(),
      1
    );
    let shard = executor.queue().shard_of(1);
    let history = executor
      .queue()
      .history(shard, TimeoutBudget::empty())
      .await?;
    assert!(
      history
        .iter()
        .any(|job| job.kind == DdlKind::CreateIndex && job.state == DdlJobState::Failed)
    );
    Ok(())
  }))
}

#[test]
fn backfill_retries_a_write_conflict_on_the_same_scan_batch() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 100, 101_376);
    let index_id = IndexId::new(100);
    let mut index = IndexMeta::new(
      index_id,
      "idx_retry",
      FIRST_USER_OID + 101,
      vec![ColId::new(2)],
    );
    index.unique = true;
    index.state = IndexState::WriteReorg;
    meta.index_li.push(index.clone());
    let seed_meta = table_meta(1, 100, 101_376);
    let row_li: Vec<_> = (1..=6_i64)
      .map(|handle| (handle, unique_row(handle)))
      .collect();
    insert_row_li(&cluster, &seed_meta, &row_li).await?;
    let store = TableStore::new(seed_meta, ColId::new(1))?;
    let bounds = index_bounds(&meta, &index)?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(1024);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    observe.inject_conflict_on_index_commit();
    let abort = abort_token();
    let report = executor
      .create_index(
        &meta,
        index,
        ColId::new(1),
        4,
        safe_point_req(&safe_point, call(&abort)),
      )
      .await?;
    assert_eq!(report.backfilled_n, 6);
    assert_eq!(observe.get_index_cnt(), 0);
    assert!(observe.commit_index_cnt() >= 2);
    let limit_li = observe.row_scan_limit_li();
    assert!(limit_li.contains(&4));
    assert!(
      limit_li.iter().all(|limit| *limit == 4),
      "a conflicting chunk must not shrink the scan page width: {limit_li:?}"
    );
    let read_store = TableStore::new(report.meta, ColId::new(1))?;
    let index_meta = read_store
      .meta()
      .index(index_id)
      .ok_or("index is missing")?
      .clone();
    let mut reader = begin(&cluster).await?;
    assert_eq!(
      read_store
        .scan_index(&mut reader, &index_meta, (None, None), 100, false)
        .await?
        .len(),
      6
    );
    reader.rollback().await?;
    Ok(())
  }))
}

#[test]
fn partition_scoped_tables_backfill_without_cross_talk() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let left_phys_id = 100_352;
    let right_phys_id = 101_376;
    let left_meta = table_meta(1, 98, left_phys_id);
    let mut right_meta = table_meta(1, 99, right_phys_id);
    right_meta.name = "t_right".into();
    let left_row_li = vec![
      (1_i64, named_row(1, "a")),
      (2, named_row(2, "b")),
      (3, named_row(3, "c")),
    ];
    let right_row_li = vec![
      (1_i64, named_row(1, "a")),
      (2, named_row(2, "b")),
      (3, named_row(3, "c")),
      (4, named_row(4, "d")),
      (5, named_row(5, "e")),
    ];
    insert_row_li(&cluster, &left_meta, &left_row_li).await?;
    insert_row_li(&cluster, &right_meta, &right_row_li).await?;
    let index_id = IndexId::new(99);
    let mut left_index = IndexMeta::new(
      index_id,
      "idx_part",
      FIRST_USER_OID + 99,
      vec![ColId::new(2)],
    );
    left_index.unique = true;
    let mut right_index = IndexMeta::new(
      index_id,
      "idx_part",
      FIRST_USER_OID + 100,
      vec![ColId::new(2)],
    );
    right_index.unique = true;
    let executor =
      DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?.with_backfill_concurrency(2);
    executor
      .create_table(&left_meta, TimeoutBudget::empty())
      .await?;
    executor
      .create_table(&right_meta, TimeoutBudget::empty())
      .await?;
    let abort = abort_token();
    let left_report = executor
      .create_index(
        &left_meta,
        left_index,
        ColId::new(1),
        2,
        safe_point_req(&safe_point, call(&abort)),
      )
      .await?;
    let right_report = executor
      .create_index(
        &right_meta,
        right_index,
        ColId::new(1),
        2,
        safe_point_req(&safe_point, call(&abort)),
      )
      .await?;
    assert_eq!(left_report.backfilled_n, 3);
    assert_eq!(right_report.backfilled_n, 5);
    let left_meta_read = left_report
      .meta
      .index(index_id)
      .ok_or("left index is missing")?
      .clone();
    let right_meta_read = right_report
      .meta
      .index(index_id)
      .ok_or("right index is missing")?
      .clone();
    let left_store = TableStore::new(left_report.meta, ColId::new(1))?;
    let right_store_read = TableStore::new(right_report.meta, ColId::new(1))?;
    let mut reader = begin(&cluster).await?;
    assert_eq!(
      left_store
        .scan_index(&mut reader, &left_meta_read, (None, None), 100, false)
        .await?
        .len(),
      3
    );
    assert_eq!(
      right_store_read
        .scan_index(&mut reader, &right_meta_read, (None, None), 100, false)
        .await?
        .len(),
      5
    );
    reader.rollback().await?;
    Ok(())
  }))
}

#[test]
fn recovery_preserves_index_after_a_transient_scan_timeout() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 110, 103_424);
    let index_id = IndexId::new(110);
    let mut index = IndexMeta::new(
      index_id,
      "idx_recover_timeout",
      FIRST_USER_OID + 110,
      vec![ColId::new(2)],
    );
    index.unique = true;
    index.state = IndexState::WriteReorg;
    meta.index_li.push(index.clone());
    let seed_meta = table_meta(1, 110, 103_424);
    let row_li: Vec<_> = (1..=6_i64)
      .map(|handle| (handle, unique_row(handle)))
      .collect();
    insert_row_li(&cluster, &seed_meta, &row_li).await?;
    let store = TableStore::new(seed_meta, ColId::new(1))?;
    let bounds = index_bounds(&meta, &index)?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(1024);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    submit_index_job(&executor, 110, &index, Vec::new(), 0).await?;
    observe.inject_scan_timeout_once();
    let token = abort_token();
    let started = executor
      .recover_index_jobs(&safe_point, TimeoutBudget::empty(), &token, 1)
      .await?;
    assert_eq!(
      started, 0,
      "the timed-out recovery must not count as started"
    );
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      110,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert_eq!(
      loaded.index(index_id).map(|index| index.state),
      Some(IndexState::WriteReorg),
      "a transient recovery timeout must keep the index resumable"
    );
    assert!(
      executor
        .gc_pending_li(TimeoutBudget::empty())
        .await?
        .is_empty(),
      "a transient recovery timeout must not queue the index for GC"
    );
    let shard = executor.queue().shard_of(1);
    let pending = executor
      .queue()
      .pending(shard, TimeoutBudget::empty())
      .await?;
    assert!(
      pending.iter().any(|job| job.kind == DdlKind::CreateIndex
        && job
          .checkpoint()
          .is_ok_and(|c| c.object_id == index_id.get())),
      "a transient recovery timeout must leave the active job row"
    );
    assert!(safe_point.armed(), "recovery must arm a GC barrier");
    assert!(
      safe_point.released(),
      "a failed recovery attempt must release its barrier"
    );

    let resume_token = abort_token();
    let started = executor
      .recover_index_jobs(&safe_point, TimeoutBudget::empty(), &resume_token, 1)
      .await?;
    assert_eq!(started, 1);
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      110,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert_eq!(
      loaded.index(index_id).map(|index| index.state),
      Some(IndexState::Public)
    );
    Ok(())
  }))
}

#[test]
fn recovery_execution_ignores_the_scan_budget_deadline() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 111, 104_448);
    let index_id = IndexId::new(111);
    let mut index = IndexMeta::new(
      index_id,
      "idx_recover_budget",
      FIRST_USER_OID + 111,
      vec![ColId::new(2)],
    );
    index.unique = true;
    index.state = IndexState::WriteReorg;
    meta.index_li.push(index.clone());
    let seed_meta = table_meta(1, 111, 104_448);
    let row_li: Vec<_> = (1..=4_i64)
      .map(|handle| (handle, unique_row(handle)))
      .collect();
    insert_row_li(&cluster, &seed_meta, &row_li).await?;
    let store = TableStore::new(seed_meta, ColId::new(1))?;
    let bounds = index_bounds(&meta, &index)?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    observe.reject_row_scan_with_deadline();
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    submit_index_job(&executor, 111, &index, Vec::new(), 0).await?;
    let token = abort_token();
    let scan_budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
    let started = executor
      .recover_index_jobs(&safe_point, scan_budget, &token, 1)
      .await?;
    assert_eq!(started, 1);
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      111,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert_eq!(
      loaded.index(index_id).map(|index| index.state),
      Some(IndexState::Public),
      "the scan budget must not cap the recovered job execution"
    );
    assert!(safe_point.armed(), "recovery must arm a GC barrier");
    assert!(
      safe_point.released(),
      "recovery must release its GC barrier"
    );
    Ok(())
  }))
}

#[test]
fn backfill_retries_only_the_conflicting_chunk_without_shrinking_pages() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 112, 105_472);
    let row_li: Vec<_> = (1..=4_100_i64)
      .map(|handle| (handle, unique_row(handle)))
      .collect();
    insert_row_li(&cluster, &meta, &row_li).await?;
    let index_id = IndexId::new(112);
    let index = IndexMeta::new(
      index_id,
      "idx_chunk_retry",
      FIRST_USER_OID + 112,
      vec![ColId::new(2)],
    );
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let bounds = index_bounds(&meta, &index)?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    let executor =
      DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?.with_backfill_concurrency(1);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    observe.inject_conflict_at_commit(2);
    let abort = abort_token();
    let report = executor
      .create_index(
        &meta,
        index,
        ColId::new(1),
        1_024,
        safe_point_req(&safe_point, call(&abort)),
      )
      .await?;
    assert_eq!(report.backfilled_n, 4_100);
    assert_eq!(
      report.meta.index(index_id).map(|index| index.state),
      Some(IndexState::Public)
    );
    let limit_li = observe.row_scan_limit_li();
    assert!(limit_li.len() >= 5, "expected multiple pages");
    assert!(
      limit_li.iter().all(|limit| *limit == 1_024),
      "a write conflict must not shrink the scan page width: {limit_li:?}"
    );
    assert!(
      observe.commit_index_cnt() >= 3,
      "the conflicting second chunk must commit once more after reconciling"
    );
    Ok(())
  }))
}
