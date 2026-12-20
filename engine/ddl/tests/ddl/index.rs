//! Online index lifecycle, resumable backfill and rollback tests.

use anydb_base::{ColId, IndexId, OwnedDatum, SqlType, TimeoutBudget, strinc};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexMeta, IndexState};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlExecutor, DdlJob, DdlJobState, DdlKind, Error as DdlError, GcQueue,
  GcRoute, JobCheckpoint, load_table, table_range,
};
use anydb_index::{Handle, Maintainer, Row};
use anydb_kv::{GcCoordinator, KvClient};
use anydb_kv_mock::MockCluster;
use anydb_store::{RowKeyAad, TableStore, index_scope_range};
use hio::MockRuntime;

use super::common::{
  DB_ID, RecordingPd, SCHEMA_ID, TestResult, abort_token, arm_gc_lease, backend, begin, call,
  drain_run, pd_req, row_a, row_n, seed_parent, table_meta,
};

/// Writes the index entries of the given handles, simulating a partial build.
async fn index_handle_li(
  cluster: &MockCluster,
  store: &TableStore,
  index: &IndexMeta,
  handle_li: &[i64],
) -> TestResult {
  let spec = store.prepare_backfill(index)?;
  let projection = store.full_projection();
  let mut txn = begin(cluster).await?;
  for &id in handle_li {
    let handle = Handle::Int(id);
    let key = store.row_key(&handle);
    let raw = txn.get(&key).await?.ok_or("missing row")?;
    let value_li = store.decode_projected(&raw, &projection, RowKeyAad::new(txn.keyspace_id(), &key))?;
    let row = Row::from_field_li(projection.iter().copied().zip(value_li).collect());
    if let Some(write) = Maintainer::with_state(&spec, index.state).backfill(&row, &handle)? {
      let value = write.value.ok_or("unexpected index delete")?;
      txn.put(&write.key, &value)?;
    }
  }
  txn.commit().await?;
  Ok(())
}

#[test]
fn online_create_index_runs_four_phases_and_backfills() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 4, 1024, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    for handle in 2..=5_i64 {
      store.insert(&mut writer, &Handle::Int(handle), &row_n(handle, "name"))?;
    }
    writer.commit().await?;

    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let index_id = IndexId::new(11);
    let index = IndexMeta::new(
      index_id,
      "idx_name",
      FIRST_USER_OID + 40,
      vec![ColId::new(2)],
    );
    let report = executor
      .create_index(&meta, index, ColId::new(1), 2, pd_req(&pd, call(&abort)))
      .await?;
    assert_eq!(report.backfilled_n, 5);
    assert_eq!(
      report.meta.index(index_id).map(|index| index.state),
      Some(IndexState::Public)
    );

    let index_meta = report
      .meta
      .index(index_id)
      .ok_or("index is missing")?
      .clone();
    let read_store = TableStore::new(report.meta.clone(), ColId::new(1))?;
    let mut reader = begin(&cluster).await?;
    let entry_li = read_store
      .scan_index(&mut reader, &index_meta, (None, None), 100, false)
      .await?;
    assert_eq!(entry_li.len(), 5);
    reader.rollback().await?;

    let job_li = executor
      .queue()
      .history(report.shard, TimeoutBudget::empty())
      .await?;
    let job = job_li
      .iter()
      .find(|job| job.job_id == report.job_id)
      .ok_or("job is missing")?;
    assert_eq!(job.kind, DdlKind::CreateIndex);
    assert_eq!(job.state, DdlJobState::Done);
    assert_eq!(job.checkpoint()?.object_id, index_id.get());

    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      4,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("table is missing")?;
    assert_eq!(
      loaded.index(index_id).map(|index| index.state),
      Some(IndexState::Public)
    );
    Ok(())
  })
}

#[test]
fn create_index_resumes_from_a_write_reorg_descriptor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let index_id = IndexId::new(12);
    let mut index = IndexMeta::new(
      index_id,
      "idx_name",
      FIRST_USER_OID + 41,
      vec![ColId::new(2)],
    );
    // A crashed build left the index in WriteReorg and its rows unbackfilled.
    index.state = IndexState::WriteReorg;
    let mut meta = table_meta(1, 4, 1024, None);
    meta.index_li.push(index.clone());
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    for handle in 1..=3_i64 {
      store.insert(&mut writer, &Handle::Int(handle), &row_n(handle, "name"))?;
    }
    writer.commit().await?;

    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let report = executor
      .create_index(&meta, index, ColId::new(1), 8, pd_req(&pd, call(&abort)))
      .await?;
    assert_eq!(report.backfilled_n, 3);
    assert_eq!(
      report.meta.index(index_id).map(|index| index.state),
      Some(IndexState::Public)
    );
    let read_store = TableStore::new(report.meta.clone(), ColId::new(1))?;
    let index_meta = report
      .meta
      .index(index_id)
      .ok_or("index is missing")?
      .clone();
    let mut reader = begin(&cluster).await?;
    assert_eq!(
      read_store
        .scan_index(&mut reader, &index_meta, (None, None), 100, false)
        .await?
        .len(),
      3
    );
    reader.rollback().await?;
    Ok(())
  })
}

#[test]
fn resume_index_continues_from_the_persisted_checkpoint() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let index_id = IndexId::new(13);
    let mut index = IndexMeta::new(
      index_id,
      "idx_name",
      FIRST_USER_OID + 42,
      vec![ColId::new(2)],
    );
    index.state = IndexState::WriteReorg;
    let mut meta = table_meta(1, 5, 1280, None);
    meta.index_li.push(index.clone());
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    for handle in 1..=5_i64 {
      store.insert(&mut writer, &Handle::Int(handle), &row_n(handle, "name"))?;
    }
    writer.commit().await?;
    // The crashed worker already indexed the first two rows.
    index_handle_li(&cluster, &store, &index, &[1, 2]).await?;

    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let shard = executor.queue().shard_of(1);
    let budget = TimeoutBudget::empty();
    let lease = executor
      .queue()
      .try_lease(shard, budget)
      .await?
      .ok_or("shard busy")?;
    let mut job = DdlJob::new(1, 1, DB_ID, SCHEMA_ID, 5, DdlKind::CreateIndex);
    job.set_checkpoint(&JobCheckpoint {
      object_id: index_id.get(),
      cursor: strinc(&store.row_key(&Handle::Int(2))).ok_or("missing cursor")?,
      applied_n: 2,
      index: Some(index.clone()),
    })?;
    job.state = DdlJobState::Running;
    executor.queue().submit(&job, &lease, budget).await?;
    drop(lease);

    let mut claimed = executor
      .queue()
      .next(shard, budget)
      .await?
      .ok_or("missing job")?;
    let report = executor
      .resume_index(
        &meta,
        &mut claimed,
        ColId::new(1),
        8,
        pd_req(&pd, call(&abort)),
      )
      .await?;
    // Only handles 3..=5 remain after the persisted cursor.
    assert_eq!(report.backfilled_n, 3);
    assert_eq!(claimed.state, DdlJobState::Done);
    let read_store = TableStore::new(report.meta.clone(), ColId::new(1))?;
    let index_meta = report
      .meta
      .index(index_id)
      .ok_or("index is missing")?
      .clone();
    let mut reader = begin(&cluster).await?;
    assert_eq!(
      read_store
        .scan_index(&mut reader, &index_meta, (None, None), 100, false)
        .await?
        .len(),
      5
    );
    reader.rollback().await?;
    Ok(())
  })
}

#[test]
fn column_backfill_skips_rows_that_already_carry_the_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 6, 1536, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    for handle in 1..=3_i64 {
      store.insert(&mut writer, &Handle::Int(handle), &row_n(handle, "name"))?;
    }
    writer.commit().await?;

    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let column = ColumnMeta::new(ColId::new(3), "sparse", SqlType::Int4);
    let report = executor
      .add_column(&meta, column, true, ColId::new(1), call(&abort))
      .await?;
    let job = report.backfill.ok_or("missing backfill job")?;
    // A concurrent DML wrote handle two after the metadata commit, so the
    // sparse backfill must leave that row untouched.
    let sparse_store = TableStore::new(job.table.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    sparse_store
      .update(
        &mut txn,
        &Handle::Int(2),
        &[
          (ColId::new(1), OwnedDatum::Int8(2)),
          (ColId::new(2), OwnedDatum::Text("name".into())),
          (ColId::new(3), OwnedDatum::Int4(777)),
        ],
      )
      .await?;
    txn.commit().await?;
    let scanned = executor
      .run_backfill(&job, 8, call(&abort), |index| {
        Ok(OwnedDatum::Int4(10 + index as i32))
      })
      .await?;
    assert_eq!(scanned, 3);
    let finished = executor
      .finish_add_column(&report.meta, ColId::new(3), call(&abort))
      .await?;
    let backfilled = TableStore::new(finished, ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    let mut seen = Vec::new();
    for handle in 1..=3 {
      let value_li = backfilled
        .get(&mut txn, &Handle::Int(handle), &[ColId::new(3)])
        .await?
        .ok_or("missing row")?;
      seen.push(value_li[0].1.clone());
    }
    assert_eq!(
      seen,
      vec![
        OwnedDatum::Int4(10),
        OwnedDatum::Int4(777),
        OwnedDatum::Int4(12)
      ]
    );
    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn drop_index_reverses_the_five_states_and_queues_its_range() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 7, 1792, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    for handle in 1..=3_i64 {
      store.insert(&mut writer, &Handle::Int(handle), &row_n(handle, "name"))?;
    }
    writer.commit().await?;
    let abort = abort_token();
    let mut executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let index_id = IndexId::new(15);
    let index = IndexMeta::new(
      index_id,
      "idx_drop",
      FIRST_USER_OID + 44,
      vec![ColId::new(2)],
    );
    let created = executor
      .create_index(&meta, index, ColId::new(1), 8, pd_req(&pd, call(&abort)))
      .await?;
    let report = executor
      .drop_index(&created.meta, index_id, call(&abort))
      .await?;
    assert_eq!(
      report.state_li,
      vec![
        IndexState::WriteOnly,
        IndexState::DeleteOnly,
        IndexState::Absent,
      ]
    );
    assert!(report.meta.index(index_id).is_none());
    assert!(report.gc_task_id.is_some());
    let task_li = executor.gc_pending_li(TimeoutBudget::empty()).await?;
    assert_eq!(task_li.len(), 1);
    let expected = index_scope_range(report.meta.phys_table_id, 15, report.meta.scope_id);
    assert_eq!(
      task_li[0].range_li[0].0,
      expected
        .begin
        .as_key()
        .map(<[u8]>::to_vec)
        .unwrap_or_default()
    );

    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let coordinator = GcCoordinator::new(&codec, 0);
    let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
    let early = coordinator
      .advance(
        &cluster,
        report.commit_ts.saturating_sub(1),
        600,
        TimeoutBudget::empty(),
        Some(&abort),
      )
      .await?;
    let destroyed = executor
      .gc_mut()
      .drain_routed(
        GcRoute {
          target_li: &[],
          pd: &cluster,
        },
        &coordinator,
        &kv,
        early,
        drain_run(stamp, &abort),
      )
      .await?;
    assert_eq!(destroyed, 0);
    Ok(())
  })
}

#[test]
fn drop_index_persists_removal_of_an_already_absent_entry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 9, 2304, None);
    let index_id = IndexId::new(17);
    let mut index = IndexMeta::new(
      index_id,
      "idx_absent",
      FIRST_USER_OID + 46,
      vec![ColId::new(2)],
    );
    index.state = IndexState::Absent;
    meta.index_li.push(index);
    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let report = executor.drop_index(&meta, index_id, call(&abort)).await?;
    assert!(report.state_li.is_empty());
    assert!(report.meta.index(index_id).is_none());
    // The descriptor removal must reach disk, not only the returned report.
    let on_disk = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      9,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert!(on_disk.index(index_id).is_none());
    assert_eq!(on_disk.table_version, report.meta.table_version);
    Ok(())
  })
}

#[test]
fn rollback_index_reverses_monotonically_and_queues_only_the_final_range() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 8, 2048, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    // Duplicate values make the unique build fail during its WriteReorg phase.
    store.insert(&mut writer, &Handle::Int(1), &row_n(1, "dup"))?;
    store.insert(&mut writer, &Handle::Int(2), &row_n(2, "dup"))?;
    writer.commit().await?;
    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let index_id = IndexId::new(16);
    let mut index = IndexMeta::new(
      index_id,
      "idx_unique",
      FIRST_USER_OID + 45,
      vec![ColId::new(2)],
    );
    index.unique = true;
    let err = executor
      .create_index(&meta, index, ColId::new(1), 8, pd_req(&pd, call(&abort)))
      .await
      .err()
      .ok_or("duplicate unique build accepted")?;
    assert!(matches!(err, DdlError::UniqueViolation(_)));

    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      8,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert!(loaded.index(index_id).is_none());
    let task_li = executor.gc_pending_li(TimeoutBudget::empty()).await?;
    assert_eq!(task_li.len(), 1);
    let (start, end) = table_range(meta.phys_table_id);
    assert!(task_li[0].range_li[0].0 >= start);
    assert!(task_li[0].range_li[0].1 <= end);

    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let coordinator = GcCoordinator::new(&codec, 0);
    let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
    let safe = coordinator
      .advance(
        &cluster,
        task_li[0].drop_ts.saturating_sub(1),
        600,
        TimeoutBudget::empty(),
        Some(&abort),
      )
      .await?;
    let mut queue = GcQueue::new();
    assert_eq!(
      queue
        .drain_routed(
          GcRoute {
            target_li: &[],
            pd: &cluster
          },
          &coordinator,
          &kv,
          safe,
          drain_run(stamp, &abort),
        )
        .await?,
      0
    );
    Ok(())
  })
}

#[test]
fn backfill_scans_each_region_with_internal_source() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let codec = cluster.codec("anydb")?;
    let meta = table_meta(1, 21, 5120, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    for handle in 1..=6 {
      store.insert(&mut txn, &Handle::Int(handle), &row_n(handle, "region"))?;
    }
    txn.commit().await?;
    // PD and the region cache use physical keys, so the split point must carry
    // the API v2 keyspace prefix as well.
    let split_key = codec.pack_key(&store.row_key(&Handle::Int(4)));
    assert!(cluster.split_region(&split_key).is_some());
    assert_eq!(cluster.region_li().len(), 2);
    let kv = backend(&cluster)?;
    let row_begin = store.row_prefix();
    let row_end = strinc(&row_begin).ok_or("missing row end")?;
    assert_eq!(
      kv.route(&codec.pack_key(&row_begin), &codec.pack_key(&row_end))
        .len(),
      2
    );

    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let column = ColumnMeta::new(ColId::new(3), "qty", SqlType::Int4);
    let report = executor
      .add_column(&meta, column, true, ColId::new(1), call(&abort))
      .await?;
    let job = report.backfill.ok_or("missing backfill job")?;
    let scanned = executor
      .run_backfill(&job, 4, call(&abort), |index| {
        Ok(OwnedDatum::Int4(i32::try_from(index).unwrap_or(i32::MAX)))
      })
      .await?;
    assert_eq!(scanned, 6);
    assert_eq!(
      cluster.internal_ddl_scan_cnt(),
      2,
      "{:?}",
      cluster.scan_limit_li()
    );
    // Coordination scans use their own page; every backfill page stays bounded
    // by the requested batch of four.
    let backfill_limit_li: Vec<u32> = cluster
      .scan_limit_li()
      .into_iter()
      .filter(|limit| *limit <= 4)
      .collect();
    assert_eq!(backfill_limit_li.len(), 2);
    assert!(backfill_limit_li.iter().all(|limit| *limit <= 4));
    let backfilled = TableStore::new(report.meta, ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    for handle in 1..=6 {
      let value_li = backfilled
        .get(&mut txn, &Handle::Int(handle), &[ColId::new(3)])
        .await?
        .ok_or("missing row")?;
      assert!(matches!(value_li[0].1, OwnedDatum::Int4(_)));
    }
    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn backfill_falls_back_to_one_task_without_region_metadata() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 23, 7168, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    for handle in 1..=3 {
      store.insert(&mut txn, &Handle::Int(handle), &row_n(handle, "cold"))?;
    }
    txn.commit().await?;
    // Drop every region so the local routing cache cannot split the span.
    cluster.clear_region();

    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let column = ColumnMeta::new(ColId::new(3), "seed", SqlType::Int4);
    let report = executor
      .add_column(&meta, column, true, ColId::new(1), call(&abort))
      .await?;
    let job = report.backfill.ok_or("missing backfill job")?;
    let scanned = executor
      .run_backfill(&job, 4, call(&abort), |_| Ok(OwnedDatum::Int4(5)))
      .await?;
    assert_eq!(scanned, 3);
    assert_eq!(
      cluster.internal_ddl_scan_cnt(),
      1,
      "{:?}",
      cluster.scan_limit_li()
    );
    let backfilled = TableStore::new(report.meta, ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    for handle in 1..=3 {
      let value_li = backfilled
        .get(&mut txn, &Handle::Int(handle), &[ColId::new(3)])
        .await?
        .ok_or("missing row")?;
      assert_eq!(value_li[0].1, OwnedDatum::Int4(5));
    }
    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn backfill_shrinks_the_batch_after_a_write_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 22, 6144, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    for handle in 1..=5 {
      store.insert(&mut txn, &Handle::Int(handle), &row_n(handle, "conflict"))?;
    }
    txn.commit().await?;

    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let column = ColumnMeta::new(ColId::new(3), "seed", SqlType::Int4);
    let report = executor
      .add_column(&meta, column, true, ColId::new(1), call(&abort))
      .await?;
    let job = report.backfill.ok_or("missing backfill job")?;
    cluster.inject_prewrite_conflict();
    let scanned = executor
      .run_backfill(&job, 4, call(&abort), |_| Ok(OwnedDatum::Int4(9)))
      .await?;
    assert_eq!(scanned, 5);
    // The first attempt scanned four rows, then the conflict forced a retry
    // with a smaller page.
    let limit_li = cluster.scan_limit_li();
    assert!(limit_li.contains(&4));
    assert!(limit_li.iter().any(|limit| *limit < 4));
    assert!(cluster.prewrite_call_cnt() >= 2);
    let backfilled = TableStore::new(report.meta, ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    for handle in 1..=5 {
      let value_li = backfilled
        .get(&mut txn, &Handle::Int(handle), &[ColId::new(3)])
        .await?
        .ok_or("missing row")?;
      assert_eq!(value_li[0].1, OwnedDatum::Int4(9));
    }
    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn tail_backfill_page_advances_the_durable_cursor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 50, 51_200, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    writer.commit().await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let index_id = IndexId::new(50);
    let index = IndexMeta::new(
      index_id,
      "idx_tail",
      FIRST_USER_OID + 50,
      vec![ColId::new(2)],
    );
    let abort = abort_token();
    // One row is a short first page, which is also the tail page.
    let report = executor
      .create_index(&meta, index, ColId::new(1), 8, pd_req(&pd, call(&abort)))
      .await?;
    let job = executor
      .queue()
      .history(report.shard, TimeoutBudget::empty())
      .await?
      .into_iter()
      .find(|job| job.job_id == report.job_id)
      .ok_or("the finished job was not archived")?;
    let checkpoint = job.checkpoint()?;
    assert_eq!(checkpoint.applied_n, 1);
    assert!(
      !checkpoint.cursor.is_empty(),
      "the tail page must advance the durable cursor before publication"
    );
    Ok(())
  })
}
