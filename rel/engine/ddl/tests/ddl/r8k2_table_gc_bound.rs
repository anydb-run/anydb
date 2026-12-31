//! r8k2: trailing-0xFF table ids must not truncate the GC range bound.

use anydb_base::{ColId, TimeoutBudget, Tso};
use anydb_catalog::{CatalogMutation, TableMeta, commit_mutation_li, gc_task_key};
use anydb_cdc::tso_to_hlc;
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlExecutor, Error as DdlError, GcBound, GcQueue, GcRoute, load_table,
  table_range, validate_range,
};
use anydb_index::Handle;
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_type::KeyspaceCodec;
use anydb_store::TableStore;
use hio::MockRuntime;
use ordkey::prefix_end;

use super::common::{
  DB_ID, SCHEMA_ID, TestCluster, TestResult, abort_token, advance_gc, arm_gc_lease, backend, begin,
  drain_run, row_n, seed_parent, table_gc_task, table_meta,
};

/// Inserts `count` rows into one physical table and returns its first key.
async fn fill_rows(cluster: &TestCluster, meta: &TableMeta, count: i64) -> TestResult<Vec<u8>> {
  let store = TableStore::new(meta.clone(), ColId::new(1))?;
  let mut txn = begin(cluster).await?;
  for handle in 0..count {
    store.insert(&mut txn, &Handle::Int(handle), &row_n(handle, "row"))?;
  }
  txn.commit().await?;
  Ok(store.row_key(&Handle::Int(0)))
}

/// Whether any live row of one physical table is visible at `ts` (`u64::MAX` reads latest).
async fn table_visible(
  cluster: &TestCluster,
  codec: &KeyspaceCodec,
  phys: i64,
  ts: u64,
) -> TestResult<bool> {
  let (start, end) = table_range(phys);
  let (physical_start, physical_end) = codec.pack_range(&start, &end);
  let read_ts = (ts != u64::MAX).then(|| tso_to_hlc(Tso::new(ts)));
  let rows = cluster
    .mem_store()
    .scan(
      &KeyRange::forward(physical_start, physical_end, usize::MAX),
      read_ts,
      None,
    )
    .await?;
  Ok(!rows.is_empty())
}

/// Drains one finalised task through a freshly built queue (simulated restart).
async fn drain_after_restart(
  cluster: &TestCluster,
  codec: &KeyspaceCodec,
  safe_point: GcBound,
) -> TestResult<usize> {
  let kv = backend(cluster)?;
  let mut queue = GcQueue::new();
  let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
  let abort = abort_token();
  let done = queue
    .drain_routed(
      GcRoute {
        target_li: &[],
        safe_point: cluster,
      },
      codec,
      &kv,
      safe_point,
      drain_run(stamp, &abort),
    )
    .await?;
  Ok(done)
}

async fn truncate_case(count: i64) -> TestResult<usize> {
  let cluster = TestCluster::new();
  seed_parent(&cluster, 1).await?;
  let codec = cluster.codec("anydb")?;
  let budget = TimeoutBudget::empty();
  let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
  let old_meta = table_meta(1, 10, 4351);
  let mut adj_meta = table_meta(1, 11, 4352);
  adj_meta.name = "adj".into();
  executor.create_table(&old_meta, budget).await?;
  executor.create_table(&adj_meta, budget).await?;
  let old_key = fill_rows(&cluster, &old_meta, count).await?;
  let adj_key = fill_rows(&cluster, &adj_meta, 2).await?;
  let old_physical = codec.pack_key(&old_key);
  let adj_physical = codec.pack_key(&adj_key);
  let snapshot_ts = cluster.tso_one().await?;
  let old_snap_val = cluster
    .get_value(&old_physical, snapshot_ts)
    .await?
    .expect("old snapshot must see the table before truncation");
  assert!(!old_snap_val.is_empty());

  let outcome = executor.truncate_table(&old_meta, budget).await?;
  let updated = load_table(&backend(&cluster)?, 1, DB_ID, SCHEMA_ID, 10, budget)
    .await?
    .ok_or("missing truncated table")?;
  assert_ne!(updated.phys_table_id, 4351);
  assert_eq!(
    cluster.get_value(&old_physical, snapshot_ts).await?,
    Some(old_snap_val.clone()),
    "the old snapshot must stay readable until GC runs"
  );
  let new_key = fill_rows(&cluster, &updated, 2).await?;
  let new_physical = codec.pack_key(&new_key);
  let new_val = cluster
    .get_value(&new_physical, u64::MAX)
    .await?
    .expect("new truncated table row must exist");
  assert!(!new_val.is_empty());

  let abort = abort_token();
  let early = advance_gc(
    &cluster,
    &codec,
    outcome.commit_ts.saturating_sub(1),
    &abort,
  )
  .await?;
  assert_eq!(drain_after_restart(&cluster, &codec, early).await?, 0);
  assert_eq!(
    cluster.get_value(&old_physical, u64::MAX).await?,
    Some(old_snap_val)
  );
  assert!(cluster.destroy_li().is_empty());

  let safe = advance_gc(&cluster, &codec, outcome.commit_ts, &abort).await?;
  assert_eq!(drain_after_restart(&cluster, &codec, safe).await?, 1);
  if count > 1_024 {
    let destroy_li = cluster.destroy_li();
    assert_eq!(destroy_li.len(), 1);
    let (start, end) = table_range(4351);
    assert_eq!(
      destroy_li[0],
      (codec.pack_key(&start), codec.pack_key(&end)),
      "a trailing-0xFF table must destroy its own complete boundary"
    );
  } else {
    assert!(
      cluster.destroy_li().is_empty(),
      "a table of at most 1024 rows stays on the MVCC track"
    );
  }
  assert!(!table_visible(&cluster, &codec, 4351, u64::MAX).await?);
  assert!(cluster.get_value(&old_physical, u64::MAX).await?.is_none());
  let adj_val = cluster
    .get_value(&adj_physical, u64::MAX)
    .await?
    .expect("adjacent table row must survive");
  assert!(!adj_val.is_empty());
  assert!(table_visible(&cluster, &codec, 4352, u64::MAX).await?);
  assert_eq!(
    cluster.get_value(&new_physical, u64::MAX).await?,
    Some(new_val)
  );
  assert!(table_visible(&cluster, &codec, updated.phys_table_id, u64::MAX).await?);
  let kv = backend(&cluster)?;
  let check_queue = GcQueue::new();
  assert!(check_queue.pending_li(&kv, budget).await?.is_empty());
  Ok(cluster.destroy_li().len())
}

#[test]
fn r8k2_truncate_clears_trailing_ff_table_at_1024_and_1025_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    assert_eq!(truncate_case(1_024).await?, 0);
    assert_eq!(truncate_case(1_025).await?, 1);
    Ok(())
  }))
}

async fn drop_recreate_case(count: i64) -> TestResult<usize> {
  let cluster = TestCluster::new();
  seed_parent(&cluster, 1).await?;
  let codec = cluster.codec("anydb")?;
  let budget = TimeoutBudget::empty();
  let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
  let old_meta = table_meta(1, 10, 4351);
  let mut adj_meta = table_meta(1, 11, 4352);
  adj_meta.name = "adj".into();
  executor.create_table(&old_meta, budget).await?;
  executor.create_table(&adj_meta, budget).await?;
  let old_key = fill_rows(&cluster, &old_meta, count).await?;
  let adj_key = fill_rows(&cluster, &adj_meta, 2).await?;
  let old_physical = codec.pack_key(&old_key);
  let adj_physical = codec.pack_key(&adj_key);
  let snapshot_ts = cluster.tso_one().await?;
  let old_snap_val = cluster
    .get_value(&old_physical, snapshot_ts)
    .await?
    .expect("old snapshot must see dropped table");
  assert!(!old_snap_val.is_empty());

  let drop = executor.drop_table(&old_meta, budget).await?;
  let drop_task_id = drop.gc_task_id.expect("drop_table must emit gc_task_id");
  assert_ne!(drop_task_id, 0);
  let new_meta = table_meta(1, 10, 4472);
  executor.create_table(&new_meta, budget).await?;
  let new_key = fill_rows(&cluster, &new_meta, 2).await?;
  let new_physical = codec.pack_key(&new_key);
  let new_val = cluster
    .get_value(&new_physical, u64::MAX)
    .await?
    .expect("recreated table row must exist");
  assert!(!new_val.is_empty());
  assert_eq!(
    cluster.get_value(&old_physical, snapshot_ts).await?,
    Some(old_snap_val),
    "the old snapshot must stay readable until the drop task drains"
  );

  let abort = abort_token();
  let safe = advance_gc(&cluster, &codec, drop.commit_ts, &abort).await?;
  assert_eq!(drain_after_restart(&cluster, &codec, safe).await?, 1);
  if count > 1_024 {
    let destroy_li = cluster.destroy_li();
    assert_eq!(destroy_li.len(), 1);
    let (start, end) = table_range(4351);
    assert_eq!(
      destroy_li[0],
      (codec.pack_key(&start), codec.pack_key(&end))
    );
  }
  assert!(!table_visible(&cluster, &codec, 4351, u64::MAX).await?);
  assert!(cluster.get_value(&old_physical, u64::MAX).await?.is_none());
  let adj_val = cluster
    .get_value(&adj_physical, u64::MAX)
    .await?
    .expect("adjacent table row must survive drop");
  assert!(!adj_val.is_empty());
  assert!(table_visible(&cluster, &codec, 4352, u64::MAX).await?);
  assert_eq!(
    cluster.get_value(&new_physical, u64::MAX).await?,
    Some(new_val)
  );
  assert!(table_visible(&cluster, &codec, 4472, u64::MAX).await?);
  let loaded = load_table(&backend(&cluster)?, 1, DB_ID, SCHEMA_ID, 10, budget)
    .await?
    .ok_or("recreated table is missing")?;
  assert_eq!(loaded.phys_table_id, 4472);
  let kv = backend(&cluster)?;
  let check_queue = GcQueue::new();
  assert!(check_queue.pending_li(&kv, budget).await?.is_empty());
  Ok(cluster.destroy_li().len())
}

#[test]
fn r8k2_drop_recreate_same_name_at_1024_and_1025_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    assert_eq!(drop_recreate_case(1_024).await?, 0);
    assert_eq!(drop_recreate_case(1_025).await?, 1);
    Ok(())
  }))
}

#[test]
fn r8k2_tampered_gc_bounds_fail_before_any_destroy_request() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let meta = table_meta(1, 10, 4351);
    let key = fill_rows(&cluster, &meta, 1_025).await?;
    let physical = codec.pack_key(&key);
    let expected = cluster
      .get_value(&physical, u64::MAX)
      .await?
      .ok_or("missing seeded row before tampered drain")?;
    let ts = cluster.tso_one().await?;
    let (start, end) = table_range(4351);
    let truncated = prefix_end(&start).ok_or("trailing 0xFF has no prefix_end")?;
    assert!(matches!(
      validate_range(&start, &truncated, 4096),
      Err(DdlError::UnsafeRange(_))
    ));
    assert!(matches!(
      validate_range(&start, b"u", 4096),
      Err(DdlError::UnsafeRange(_))
    ));

    let mut tampered = table_gc_task(99, 4351, ts);
    tampered.range_li = vec![(start, end), (table_range(4350).0, truncated)];
    assert!(matches!(
      GcQueue::new().persist(&codec, &kv, &tampered, budget).await,
      Err(DdlError::UnsafeRange(_))
    ));

    let raw_key = gc_task_key(codec.id().get(), ts, tampered.org_id, tampered.task_id);
    commit_mutation_li(
      &kv,
      vec![CatalogMutation::put(&raw_key, &tampered.encode()?)],
      budget,
    )
    .await?;

    let safe = advance_gc(&cluster, &codec, ts, &abort_token()).await?;
    assert_eq!(drain_after_restart(&cluster, &codec, safe).await?, 0);
    assert!(
      cluster.destroy_li().is_empty(),
      "preflight must reject the tampered task before any range destroy leaves"
    );
    assert_eq!(
      cluster.get_value(&physical, u64::MAX).await?,
      Some(expected)
    );
    Ok(())
  }))
}
