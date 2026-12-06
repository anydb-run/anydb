//! Sharded DDL, safe-point gated GC, zero-rewrite defaults and flashback tests.

use std::{cell::Cell, error};

use anydb_base::{
  ColId, DatabaseId, IndexId, LeaseOwnerId, OwnedDatum, RoleId, SchemaId, ScopeId, SqlType,
  TableId, TenantId, TierPolicy, TimeoutBudget, strinc,
};
use anydb_catalog::{
  Catalog, ColumnMeta, FIRST_USER_OID, GcLease, IndexMeta, IndexState, ReplicaIdentity, TableMeta,
  obj_key,
};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor, DdlJob, DdlJobState, DdlKind, DdlQueue,
  Error as DdlError, FlashbackTarget, GcQueue, GcTask, RegionFlashbackHook, Result as DdlResult,
  SchemaValidator, load_table, shard_of, table_range, validate_range,
};
use anydb_index::{Handle, IndexEntry, IndexSpec, ScalarValue};
use anydb_kv::{CdcPollReq, CdcSource, GcCoordinator, KvClient, MockCluster, MockTiKvClient};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Fresh never-aborted token for the GC coordination calls of one test.
fn abort_token() -> AbortToken {
  AbortSource::new().token()
}

fn table_meta(tenant: u64, table_id: u64, phys: i64, scope: Option<u64>) -> TableMeta {
  TableMeta {
    tenant_id: TenantId::new(tenant),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(table_id),
    name: "t".into(),
    pg_oid: FIRST_USER_OID + u32::try_from(table_id).unwrap_or(u32::MAX),
    phys_table_id: phys,
    scope_id: scope.map(ScopeId::new),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
    ],
    constraint_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn row_a() -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Text("alpha".into())),
  ]
}

fn row_n(handle: i64, name: &'static str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(handle)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

async fn begin(cluster: &MockCluster) -> Result<SqlTxn, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(SqlTxn::begin_mock(cluster.clone(), codec, SqlTxnCfg::new()).await?)
}

fn backend(cluster: &MockCluster) -> Result<MockTiKvClient, Box<dyn error::Error>> {
  Ok(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  ))
}

#[test]
fn online_create_index_runs_four_phases_and_backfills() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta(1, 4, 1024, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    for handle in 1..=5_i64 {
      store.insert(&mut writer, &Handle::Int(handle), &row_n(handle, "name"))?;
    }
    writer.commit().await?;

    let mut executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let index_id = IndexId::new(11);
    let index = IndexMeta::new(
      index_id,
      "idx_name",
      FIRST_USER_OID + 40,
      vec![ColId::new(2)],
    );
    let report = executor
      .create_index(&meta, index, ColId::new(1), 2, TimeoutBudget::empty())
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

    let queue = DdlQueue::new(
      backend(&cluster)?,
      DEFAULT_DDL_SHARD_CNT,
      LeaseOwnerId::new([9; 16]),
      anydb_ddl::DEFAULT_DDL_LEASE_MS,
    )?;
    let job_li = queue.history(report.shard, TimeoutBudget::empty()).await?;
    let job = job_li
      .iter()
      .find(|job| job.job_id == report.job_id)
      .ok_or("job is missing")?;
    assert_eq!(job.kind, DdlKind::CreateIndex);
    assert_eq!(job.state, DdlJobState::Done);

    let loaded = load_table(&backend(&cluster)?, 1, 2, 3, 4, TimeoutBudget::empty())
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
    let meta = table_meta(1, 4, 1024, None);
    let index_id = IndexId::new(12);
    let mut index = IndexMeta::new(
      index_id,
      "idx_name",
      FIRST_USER_OID + 41,
      vec![ColId::new(2)],
    );
    // A crashed build left the index in WriteReorg and its rows unbackfilled.
    index.state = IndexState::WriteReorg;
    let mut meta = meta;
    meta.index_li.push(index.clone());
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    for handle in 1..=3_i64 {
      store.insert(&mut writer, &Handle::Int(handle), &row_n(handle, "name"))?;
    }
    writer.commit().await?;

    let mut executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let report = executor
      .create_index(&meta, index, ColId::new(1), 8, TimeoutBudget::empty())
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
    Ok(())
  })
}

#[test]
fn alter_table_republishes_and_rejects_identity_change() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta(1, 4, 1024, None);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let mut altered = meta.clone();
    altered
      .column_li
      .push(ColumnMeta::new(ColId::new(3), "extra", SqlType::Int4));
    let outcome = executor
      .alter_table(&altered, TimeoutBudget::empty())
      .await?;
    assert_eq!(outcome.table_version, 2);
    let loaded = load_table(&backend(&cluster)?, 1, 2, 3, 4, TimeoutBudget::empty())
      .await?
      .ok_or("table is missing")?;
    assert!(loaded.column(ColId::new(3)).is_some());
    assert_eq!(loaded.table_version, 2);

    let mut moved = altered;
    moved.phys_table_id = 2048;
    assert!(matches!(
      executor.alter_table(&moved, TimeoutBudget::empty()).await,
      Err(DdlError::InvalidTable(_))
    ));
    Ok(())
  })
}

#[test]
fn prefix_next_and_table_range_are_overflow_free() -> TestResult {
  assert_eq!(strinc(&[0xFF, 0xFF]), None);
  assert_eq!(strinc(b"abc\xff"), Some(b"abd".to_vec()));
  let (start, end) = table_range(i64::MAX);
  assert_eq!(start, [vec![b't'], vec![0xFF; 8]].concat());
  assert_eq!(end, vec![b'u']);
  let (start, end) = table_range(1024);
  assert!(start < end);
  assert!(validate_range(&start, &end, 1024).is_ok());
  let reserved = table_range(1023);
  assert!(validate_range(&reserved.0, &reserved.1, 1024).is_err());
  assert!(validate_range(&end, &start, 1024).is_err());
  let mut bad = start.clone();
  bad[0] = b'x';
  assert!(validate_range(&bad, &end, 1024).is_err());
  assert!(validate_range(&start, b"v", 1024).is_err());
  Ok(())
}

#[test]
fn sharded_queue_lets_tenant_progress_independently() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let queue = DdlQueue::new(
      backend(&cluster)?,
      DEFAULT_DDL_SHARD_CNT,
      LeaseOwnerId::new([9; 16]),
      anydb_ddl::DEFAULT_DDL_LEASE_MS,
    )?;
    let shard_a = queue.shard_of(1);
    assert_eq!(shard_a, shard_of(1, DEFAULT_DDL_SHARD_CNT));
    let tenant_b = (2..10_000_u64)
      .find(|tenant| queue.shard_of(*tenant) != shard_a)
      .ok_or("no independent shard")?;
    let shard_b = queue.shard_of(tenant_b);
    assert_ne!(shard_a, shard_b);

    let mut job_a = DdlJob::new(1, 1, 2, 3, 4, DdlKind::CreateTable);
    job_a.payload = b"a".to_vec();
    let mut job_b = DdlJob::new(2, tenant_b, 2, 3, 4, DdlKind::CreateTable);
    job_b.payload = b"b".to_vec();
    assert_eq!(queue.submit(&job_a, TimeoutBudget::empty()).await?, shard_a);
    assert_eq!(queue.submit(&job_b, TimeoutBudget::empty()).await?, shard_b);

    // Two shards are leased at once: neither tenant blocks the other.
    let lease_a = queue
      .try_lease(shard_a, TimeoutBudget::empty())
      .await
      .ok_or("shard busy")?;
    let lease_b = queue
      .try_lease(shard_b, TimeoutBudget::empty())
      .await
      .ok_or("shard busy")?;
    assert_eq!(lease_a.shard(), shard_a);
    assert!(
      queue
        .try_lease(shard_a, TimeoutBudget::empty())
        .await
        .is_none()
    );
    assert!(queue.is_busy(shard_b));

    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let mut meta_a = table_meta(1, 10, 1024, None);
    meta_a.pg_oid = FIRST_USER_OID + 10;
    let mut meta_b = table_meta(tenant_b, 11, 1028, None);
    meta_b.pg_oid = FIRST_USER_OID + 11;
    let next_b = queue
      .next(shard_b, TimeoutBudget::empty())
      .await?
      .ok_or("missing job")?;
    assert_eq!(next_b.tenant_id, tenant_b);
    executor
      .create_table(&meta_b, TimeoutBudget::empty())
      .await?;
    queue.complete(&next_b, TimeoutBudget::empty()).await?;
    drop(lease_b);

    let next_a = queue
      .next(shard_a, TimeoutBudget::empty())
      .await?
      .ok_or("missing job")?;
    assert_eq!(next_a.tenant_id, 1);
    executor
      .create_table(&meta_a, TimeoutBudget::empty())
      .await?;
    queue.complete(&next_a, TimeoutBudget::empty()).await?;
    drop(lease_a);

    assert!(
      load_table(
        &backend(&cluster)?,
        tenant_b,
        2,
        3,
        11,
        TimeoutBudget::empty()
      )
      .await?
      .is_some()
    );
    assert!(
      load_table(&backend(&cluster)?, 1, 2, 3, 10, TimeoutBudget::empty())
        .await?
        .is_some()
    );
    assert!(queue.next(shard_a, TimeoutBudget::empty()).await?.is_none());
    assert!(queue.next(shard_b, TimeoutBudget::empty()).await?.is_none());
    Ok(())
  })
}

#[test]
fn mode_b_truncate_and_drop_wait_for_the_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut meta = table_meta(1, 10, 2048, None);
    meta.index_li.push(IndexMeta::new(
      IndexId::new(7),
      "idx",
      FIRST_USER_OID + 20,
      vec![ColId::new(2)],
    ));
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    txn.commit().await?;
    let old_physical = codec.pack_key(&store.row_key(&Handle::Int(1)));
    assert!(cluster.get_value(&old_physical, u64::MAX).is_some());

    let mut executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let outcome = executor
      .truncate_table(&meta, TimeoutBudget::empty())
      .await?;
    assert_ne!(outcome.new_phys_table_id, Some(meta.phys_table_id));
    assert_eq!(outcome.table_version, 2);
    assert_eq!(outcome.reset_byte_li.len(), 1);
    assert_eq!(outcome.reset_byte_li[0].table_id, TableId::new(10));
    assert!(executor.gc_pending_li(TimeoutBudget::empty()).await?.len() == 1);
    // The orphaned row survives until the safe point passes.
    assert!(cluster.get_value(&old_physical, u64::MAX).is_some());

    let updated = load_table(&backend(&cluster)?, 1, 2, 3, 10, TimeoutBudget::empty())
      .await?
      .ok_or("missing table")?;
    assert_eq!(updated.table_version, 2);
    assert_ne!(updated.phys_table_id, meta.phys_table_id);

    let coordinator = GcCoordinator::new(&codec, 0);
    let kv = backend(&cluster)?;
    let abort = abort_token();
    let early = coordinator
      .advance(
        &cluster,
        outcome.commit_ts.saturating_sub(1),
        600,
        TimeoutBudget::empty(),
        Some(&abort),
      )
      .await?;
    assert_eq!(
      executor
        .gc_mut()
        .drain(&coordinator, &kv, early, TimeoutBudget::empty(), &abort)
        .await?,
      0
    );
    assert!(cluster.destroy_li().is_empty());
    assert!(cluster.get_value(&old_physical, u64::MAX).is_some());

    let late = coordinator
      .advance(
        &cluster,
        outcome.commit_ts,
        600,
        TimeoutBudget::empty(),
        Some(&abort),
      )
      .await?;
    let destroyed = executor
      .gc_mut()
      .drain(&coordinator, &kv, late, TimeoutBudget::empty(), &abort)
      .await?;
    assert!(destroyed > 0);
    assert!(!cluster.destroy_li().is_empty());
    assert!(cluster.get_value(&old_physical, u64::MAX).is_none());
    assert!(
      executor
        .gc_pending_li(TimeoutBudget::empty())
        .await?
        .is_empty()
    );

    let drop = executor
      .drop_table(&updated, TimeoutBudget::empty())
      .await?;
    assert!(drop.gc_task_id.is_some());
    assert_eq!(drop.reset_byte_li.len(), 1);
    assert_eq!(drop.reset_byte_li[0].table_id, TableId::new(10));
    assert!(
      load_table(&backend(&cluster)?, 1, 2, 3, 10, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert_eq!(
      executor.gc_pending_li(TimeoutBudget::empty()).await?.len(),
      1
    );
    Ok(())
  })
}

#[test]
fn mode_a_truncate_advances_scope_and_queues_index_range() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut meta = table_meta(1, 10, 2048, Some(7));
    meta.index_li.push(IndexMeta::new(
      IndexId::new(7),
      "idx",
      FIRST_USER_OID + 20,
      vec![ColId::new(2)],
    ));
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    txn.commit().await?;
    let old_physical = codec.pack_key(&store.row_key(&Handle::Int(1)));

    let mut executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let outcome = executor
      .truncate_table(&meta, TimeoutBudget::empty())
      .await?;
    assert_eq!(outcome.old_scope_id, Some(7));
    assert_ne!(outcome.new_scope_id, Some(7));
    let task = executor
      .gc_pending_li(TimeoutBudget::empty())
      .await?
      .first()
      .ok_or("missing GC task")?
      .clone();
    assert_eq!(task.range_li.len(), 2);
    assert!(cluster.get_value(&old_physical, u64::MAX).is_some());

    let coordinator = GcCoordinator::new(&codec, 0);
    let kv = backend(&cluster)?;
    let abort = abort_token();
    let safe_point = coordinator
      .advance(
        &cluster,
        outcome.commit_ts,
        600,
        TimeoutBudget::empty(),
        Some(&abort),
      )
      .await?;
    let destroyed = executor
      .gc_mut()
      .drain(
        &coordinator,
        &kv,
        safe_point,
        TimeoutBudget::empty(),
        &abort,
      )
      .await?;
    assert_eq!(destroyed, 2);
    assert!(cluster.get_value(&old_physical, u64::MAX).is_none());

    let updated = load_table(&backend(&cluster)?, 1, 2, 3, 10, TimeoutBudget::empty())
      .await?
      .ok_or("missing table")?;
    assert_eq!(updated.scope_id, outcome.new_scope_id.map(ScopeId::new));
    let new_store = TableStore::new(updated, ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    assert!(
      new_store
        .get(&mut txn, &Handle::Int(1), &[ColId::new(1)])
        .await?
        .is_none()
    );
    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn constant_default_is_zero_rewrite_and_volatile_default_backfills() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let meta = table_meta(1, 10, 1024, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_n(1, "one"))?;
    store.insert(&mut txn, &Handle::Int(2), &row_n(2, "two"))?;
    txn.commit().await?;
    let row_key = codec.pack_key(&store.row_key(&Handle::Int(1)));
    let before = cluster.get_value(&row_key, u64::MAX).ok_or("missing row")?;

    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let mut column = ColumnMeta::new(ColId::new(3), "qty", SqlType::Int4);
    column.default_val = Some(OwnedDatum::Int4(42));
    let report = executor
      .add_column(&meta, column, false, ColId::new(1), TimeoutBudget::empty())
      .await?;
    assert!(report.backfill.is_none());
    assert_eq!(report.meta.table_version, 2);
    let after = cluster.get_value(&row_key, u64::MAX).ok_or("missing row")?;
    assert_eq!(before, after);

    let updated = load_table(&backend(&cluster)?, 1, 2, 3, 10, TimeoutBudget::empty())
      .await?
      .ok_or("missing table")?;
    let new_store = TableStore::new(updated, ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    let value_li = new_store
      .get(&mut txn, &Handle::Int(1), &[ColId::new(3)])
      .await?
      .ok_or("missing row")?;
    assert_eq!(value_li[0].1, OwnedDatum::Int4(42));
    txn.rollback().await?;

    // Volatile default: one distinct value per existing row.
    let volatile_meta = table_meta(1, 12, 2048, None);
    let volatile_store = TableStore::new(volatile_meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    for handle in 1..=3 {
      volatile_store.insert(&mut txn, &Handle::Int(handle), &row_n(handle, "vol"))?;
    }
    txn.commit().await?;
    let mut seed = ColumnMeta::new(ColId::new(3), "seed", SqlType::Int4);
    seed.default_val = Some(OwnedDatum::Int4(0));
    executor
      .create_table(&volatile_meta, TimeoutBudget::empty())
      .await?;
    let report = executor
      .add_column(
        &volatile_meta,
        seed,
        true,
        ColId::new(1),
        TimeoutBudget::empty(),
      )
      .await?;
    let job = report.backfill.clone().ok_or("missing backfill job")?;
    assert!(job.column.default_val.is_none());
    let abort = abort_token();
    let scanned = executor
      .run_backfill(&job, 2, TimeoutBudget::empty(), &abort, |index| {
        OwnedDatum::Int4(100 + index as i32)
      })
      .await?;
    assert_eq!(scanned, 3);
    let backfilled = TableStore::new(report.meta.clone(), ColId::new(1))?;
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
        OwnedDatum::Int4(100),
        OwnedDatum::Int4(101),
        OwnedDatum::Int4(102)
      ]
    );
    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn shared_flashback_restores_the_stale_snapshot_without_freezing() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta(1, 10, 1024, Some(1));
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_n(1, "alpha"))?;
    txn.commit().await?;
    let target_ts = cluster.tso_one();

    let mut txn = begin(&cluster).await?;
    store
      .update(&mut txn, &Handle::Int(1), &row_n(1, "beta"))
      .await?;
    store.insert(&mut txn, &Handle::Int(2), &row_n(2, "new"))?;
    txn.commit().await?;

    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let outcome = executor
      .flashback_shared(&cluster, &meta, target_ts, TimeoutBudget::empty())
      .await?;
    assert!(!outcome.isolated);
    assert_eq!(outcome.applied_n, 1);
    assert_eq!(outcome.deleted_n, 1);

    let mut txn = begin(&cluster).await?;
    let restored = store
      .get(&mut txn, &Handle::Int(1), &[ColId::new(2)])
      .await?
      .ok_or("missing row")?;
    assert_eq!(restored[0].1, OwnedDatum::Text("alpha".into()));
    assert!(
      store
        .get(&mut txn, &Handle::Int(2), &[ColId::new(1)])
        .await?
        .is_none()
    );
    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn shared_flashback_restores_secondary_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut meta = table_meta(1, 10, 2048, Some(7));
    meta.index_li.push(IndexMeta::new(
      IndexId::new(7),
      "idx",
      FIRST_USER_OID + 20,
      vec![ColId::new(2)],
    ));
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_n(1, "alpha"))?;
    txn.commit().await?;
    let target_ts = cluster.tso_one();

    let mut txn = begin(&cluster).await?;
    store
      .update(&mut txn, &Handle::Int(1), &row_n(1, "beta"))
      .await?;
    txn.commit().await?;

    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    executor
      .flashback_shared(&cluster, &meta, target_ts, TimeoutBudget::empty())
      .await?;

    let mut txn = begin(&cluster).await?;
    let index = &meta.index_li[0];
    let entry_li = store
      .scan_index(&mut txn, index, (None, None), 100, false)
      .await?;
    assert_eq!(entry_li.len(), 1);
    let spec = IndexSpec::from_meta(
      meta.tenant_id,
      meta.phys_table_id,
      meta.scope_id,
      index,
      None,
      None,
    )?;
    let decoded = spec.decode(&IndexEntry {
      key: entry_li[0].0.clone(),
      value: entry_li[0].1.clone(),
    })?;
    assert_eq!(decoded.key_li, vec![ScalarValue::Raw(b"alpha".to_vec())]);
    txn.rollback().await?;

    let mut txn = begin(&cluster).await?;
    let row_li = store
      .scan(&mut txn, None, None, 100, &[ColId::new(2)])
      .await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0].1[0].1, OwnedDatum::Text("alpha".into()));
    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn isolated_flashback_requires_admin_and_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let coordinator = GcCoordinator::new(&codec, 0);
    let abort = abort_token();
    coordinator
      .advance(&cluster, 20, 600, TimeoutBudget::empty(), Some(&abort))
      .await?;
    let meta = table_meta(1, 10, 1024, None);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let mut hook = RecordingHook::default();
    let abort = abort_token();
    let err = executor
      .flashback_isolated(
        &cluster,
        &meta,
        FlashbackTarget {
          target_ts: 10,
          authorized: true,
        },
        &mut hook,
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &abort,
        },
      )
      .await
      .err()
      .ok_or("expected safe-point rejection")?;
    assert_eq!(err.sqlstate(), "0A000");
    let err = executor
      .flashback_isolated(
        &cluster,
        &meta,
        FlashbackTarget {
          target_ts: 30,
          authorized: false,
        },
        &mut hook,
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &abort,
        },
      )
      .await
      .err()
      .ok_or("expected authorization rejection")?;
    assert_eq!(err.sqlstate(), "42501");
    let outcome = executor
      .flashback_isolated(
        &cluster,
        &meta,
        FlashbackTarget {
          target_ts: 30,
          authorized: true,
        },
        &mut hook,
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &abort,
        },
      )
      .await?;
    assert!(outcome.isolated);
    assert_eq!(hook.prepare_n.get(), 1);
    assert_eq!(hook.flashback_n.get(), 1);
    Ok(())
  })
}

#[test]
fn ddl_catalog_event_shares_the_dml_commit_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let meta = table_meta(1, 10, 1024, None);
    let mut txn = begin(&cluster).await?;
    txn.put(b"data-key", b"value")?;
    let dml = txn.commit().await?;

    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let mut column = ColumnMeta::new(ColId::new(3), "qty", SqlType::Int4);
    column.default_val = Some(OwnedDatum::Int4(7));
    let report = executor
      .add_column(&meta, column, false, ColId::new(1), TimeoutBudget::empty())
      .await?;
    assert!(report.commit_ts > dml.commit_ts);

    let (start, end) = codec.mce_bound();
    let polled = cluster
      .poll_commit(CdcPollReq {
        observed_start: start,
        observed_end: end,
        checkpoint_ts: 0,
        filter_loop: false,
        extra_op_old_value: false,
      })
      .await?;
    let data_key = codec.pack_key(b"data-key");
    let meta_key = codec.pack_key(&obj_key(1, 2, 3, 10));
    let data_pos = polled
      .row_li
      .iter()
      .position(|row| row.key == data_key)
      .ok_or("missing DML event")?;
    let meta_pos = polled
      .row_li
      .iter()
      .position(|row| row.key == meta_key && row.commit_ts == report.commit_ts)
      .ok_or("missing DDL event")?;
    assert!(data_pos < meta_pos);
    assert_eq!(polled.row_li[meta_pos].commit_ts, report.commit_ts);
    Ok(())
  })
}

#[derive(Default)]
struct RecordingHook {
  prepare_n: Cell<u32>,
  flashback_n: Cell<u32>,
}

impl RegionFlashbackHook for RecordingHook {
  async fn prepare(
    &mut self,
    _phys_table_id: i64,
    _target_ts: u64,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> DdlResult<()> {
    self.prepare_n.set(self.prepare_n.get() + 1);
    Ok(())
  }

  async fn flashback(
    &mut self,
    _phys_table_id: i64,
    _target_ts: u64,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> DdlResult<u64> {
    self.flashback_n.set(self.flashback_n.get() + 1);
    Ok(1)
  }
}

#[test]
fn ddl_one_pc_skips_the_redundant_commit_rpc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.set_one_pc(true);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let meta = table_meta(1, 20, 4096, None);
    let outcome = executor.create_table(&meta, TimeoutBudget::empty()).await?;
    assert!(outcome.commit_ts > 0);
    assert_eq!(cluster.commit_call_cnt(), 0);
    assert_eq!(cluster.prewrite_call_cnt(), 1);
    let loaded = load_table(&backend(&cluster)?, 1, 2, 3, 20, TimeoutBudget::empty())
      .await?
      .ok_or("missing table")?;
    assert_eq!(loaded.table_id, meta.table_id);
    Ok(())
  })
}

#[test]
fn backfill_scans_each_region_with_internal_source() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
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

    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let mut column = ColumnMeta::new(ColId::new(3), "qty", SqlType::Int4);
    column.default_val = None;
    let report = executor
      .add_column(&meta, column, true, ColId::new(1), TimeoutBudget::empty())
      .await?;
    let job = report.backfill.ok_or("missing backfill job")?;
    let abort = abort_token();
    let scanned = executor
      .run_backfill(&job, 4, TimeoutBudget::empty(), &abort, |index| {
        OwnedDatum::Int4(i32::try_from(index).unwrap_or(i32::MAX))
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
    let backfill_limits: Vec<u32> = cluster
      .scan_limit_li()
      .into_iter()
      .filter(|limit| *limit <= 4)
      .collect();
    assert_eq!(backfill_limits.len(), 2);
    assert!(backfill_limits.iter().all(|limit| *limit <= 4));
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
    let meta = table_meta(1, 23, 7168, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    for handle in 1..=3 {
      store.insert(&mut txn, &Handle::Int(handle), &row_n(handle, "cold"))?;
    }
    txn.commit().await?;
    // Drop every region so the local routing cache cannot split the span.
    cluster.clear_region();

    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let column = ColumnMeta::new(ColId::new(3), "seed", SqlType::Int4);
    let report = executor
      .add_column(&meta, column, true, ColId::new(1), TimeoutBudget::empty())
      .await?;
    let job = report.backfill.ok_or("missing backfill job")?;
    let abort = abort_token();
    let scanned = executor
      .run_backfill(&job, 4, TimeoutBudget::empty(), &abort, |_| {
        OwnedDatum::Int4(5)
      })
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
    let meta = table_meta(1, 22, 6144, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    for handle in 1..=5 {
      store.insert(&mut txn, &Handle::Int(handle), &row_n(handle, "conflict"))?;
    }
    txn.commit().await?;

    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let column = ColumnMeta::new(ColId::new(3), "seed", SqlType::Int4);
    let report = executor
      .add_column(&meta, column, true, ColId::new(1), TimeoutBudget::empty())
      .await?;
    let job = report.backfill.ok_or("missing backfill job")?;
    cluster.inject_prewrite_conflict();
    let abort = abort_token();
    let scanned = executor
      .run_backfill(&job, 4, TimeoutBudget::empty(), &abort, |_| {
        OwnedDatum::Int4(9)
      })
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
fn gc_lease_fences_other_core_and_expires() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let owner_a = LeaseOwnerId::new([7; 16]);
    let owner_b = LeaseOwnerId::new([8; 16]);
    let budget = TimeoutBudget::empty();
    // Install an already-expired lease row, then let another node take it over.
    catalog
      .put_raw(
        &anydb_catalog::gc_lease_key(1),
        &GcLease {
          owner_id: owner_a,
          lease_epoch: 1,
          expire_ts_ms: 1,
        }
        .encode(),
        budget,
      )
      .await?;
    assert!(!GcQueue::lease_held(&catalog, 1, owner_a, u64::MAX, budget).await?);
    let second = GcQueue::acquire_lease(&catalog, 1, owner_b, 1, 500, budget)
      .await?
      .ok_or("expired lease must be taken over")?;
    assert!(second.lease_epoch > 1);
    assert!(GcQueue::lease_held(&catalog, 1, owner_b, 0, budget).await?);
    assert!(!GcQueue::lease_held(&catalog, 1, owner_a, 0, budget).await?);
    // A live lease is never stolen by another owner.
    assert!(
      GcQueue::acquire_lease(&catalog, 1, owner_a, 1, 500, budget)
        .await?
        .is_none()
    );
    assert!(!GcQueue::lease_held(&catalog, 1, owner_a, u64::MAX, budget).await?);
    Ok(())
  })
}

#[test]
fn gc_queue_keeps_task_until_the_safe_point_moves() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut queue = GcQueue::new();
    let (start, end) = table_range(1024);
    let kv = backend(&cluster)?;
    let mut task = GcTask::new(1, 1, 1_000, 1024, None, vec![(start, end)]);
    task.drop_ts = 1_000;
    queue.persist(&kv, &task, TimeoutBudget::empty()).await?;
    assert_eq!(
      queue.pending_li(&kv, TimeoutBudget::empty()).await?.len(),
      1
    );
    let coordinator = GcCoordinator::new(&codec, 0);
    let abort = abort_token();
    let early = coordinator
      .advance(&cluster, 999, 600, TimeoutBudget::empty(), Some(&abort))
      .await?;
    assert_eq!(
      queue
        .drain(&coordinator, &kv, early, TimeoutBudget::empty(), &abort)
        .await?,
      0
    );
    assert!(cluster.destroy_li().is_empty());
    let late = coordinator
      .advance(&cluster, 1_000, 600, TimeoutBudget::empty(), Some(&abort))
      .await?;
    assert_eq!(
      queue
        .drain(&coordinator, &kv, late, TimeoutBudget::empty(), &abort)
        .await?,
      1
    );
    assert!(
      queue
        .pending_li(&kv, TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    assert_eq!(cluster.destroy_li().len(), 1);
    Ok(())
  })
}

#[test]
fn ddl_sqlstate_aligns_with_the_store_layer() {
  use anydb_base::TimeoutKind;
  use anydb_kv::KvError;

  let error_li = [
    DdlError::Kv(KvError::Conflict),
    DdlError::Kv(KvError::Deadlock),
    DdlError::Kv(KvError::UnsafeDestroyRejected("range")),
    DdlError::Kv(KvError::Timeout(TimeoutKind::Statement)),
    DdlError::UniqueViolation(7),
    DdlError::InsufficientPrivilege,
    DdlError::TableNotFound(1),
    DdlError::SchemaFence {
      table_id: 1,
      expected: 1,
      actual: 2,
    },
    DdlError::LeaseLost,
  ];
  for error in &error_li {
    assert_eq!(error.sqlstate(), error.to_diag().sqlstate);
  }
  assert_eq!(DdlError::Kv(KvError::Conflict).sqlstate(), "40001");
  assert_eq!(
    DdlError::Kv(KvError::UnsafeDestroyRejected("range")).sqlstate(),
    "42501"
  );
  assert_eq!(DdlError::UniqueViolation(7).sqlstate(), "23505");
  assert_eq!(DdlError::InsufficientPrivilege.sqlstate(), "42501");
  assert_eq!(
    DdlError::Kv(KvError::Timeout(TimeoutKind::Statement)).sqlstate(),
    TimeoutKind::Statement.sqlstate()
  );
}

#[test]
fn schema_validator_fences_a_stale_table_version() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta(1, 31, 8192, None);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let fence = SchemaValidator::from_meta(&meta);
    let reader = backend(&cluster)?;
    fence
      .check(&reader, TimeoutBudget::empty())
      .await
      .map_err(|err| format!("fresh fence rejected: {err}"))?;
    let mut altered = meta.clone();
    altered
      .column_li
      .push(ColumnMeta::new(ColId::new(3), "extra", SqlType::Int4));
    executor
      .alter_table(&altered, TimeoutBudget::empty())
      .await?;
    let err = fence
      .check(&reader, TimeoutBudget::empty())
      .await
      .expect_err("stale fence accepted");
    assert_eq!(err.sqlstate(), "40001");
    Ok(())
  })
}
