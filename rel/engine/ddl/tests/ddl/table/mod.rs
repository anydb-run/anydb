//! Table lifecycle, column lifecycle and schema-version fence tests.

mod predicate;

use std::time::{Duration, Instant};

use anydb_base::{
  ColId, DatabaseId, IndexId, LeaseOwnerId, NodeId, OrgId, OwnedDatum, TimeoutBudget, TimeoutKind,
};
use anydb_catalog::{
  Catalog, ColumnMeta, FIRST_USER_OID, IndexMeta, NodeLease, SchemaFence, SchemaState,
  SchemaValidator, node_lease_key, obj_key,
};
use anydb_cdc::hlc_to_tso;
use anydb_ddl::{
  DEFAULT_DDL_LEASE_MS, DEFAULT_DDL_SHARD_CNT, DdlExecutor, DdlJob, DdlKind, DdlQueue,
  Error as DdlError, extent_range, load_table, shard_of, table_range, validate_range,
};
use anydb_index::Handle;
use anydb_spi_kv::{CdcCursor, CdcSource, KvErr};
use anydb_spi_type::{KeyspaceCodec, KeyspaceId, SqlType, TypeErr};
use anydb_store::TableStore;
use hio::MockRuntime;
use hio_sync::AbortSource;
use ordkey::prefix_end;

use super::common::{
  ConflictOnceStore, DB_ID, SCHEMA_ID, TestCluster, TestResult, abort_token, backend, begin, call,
  row_a, row_n, seed_parent, table_meta,
};

#[test]
fn alter_table_republishes_and_rejects_identity_change() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 4, 4096);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    txn.commit().await?;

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
    let added = loaded
      .column(ColId::new(3))
      .expect("altered table must expose added column 3");
    assert_eq!(added.col_id, ColId::new(3));
    assert_eq!(loaded.table_version, 2);

    let mut moved = altered;
    moved.phys_table_id = 5120;
    assert!(matches!(
      executor.alter_table(&moved, TimeoutBudget::empty()).await,
      Err(DdlError::InvalidTable(_))
    ));
    Ok(())
  }))
}

#[test]
fn prefix_next_and_table_range_are_overflow_free() -> TestResult {
  assert_eq!(prefix_end(&[0xFF, 0xFF]), None);
  assert_eq!(prefix_end(b"abc\xff"), Some(b"abd".to_vec()));
  let (start, end) = table_range(i64::MAX);
  assert_eq!(
    start,
    [vec![b't'], i64::MAX.to_be_bytes().to_vec()].concat()
  );
  assert_eq!(end, vec![b'u']);
  let (start, end) = table_range(4096);
  assert!(start < end);
  validate_range(&start, &end, 4096)?;
  let reserved = table_range(4095);
  assert!(matches!(
    validate_range(&reserved.0, &reserved.1, 4096),
    Err(DdlError::UnsafeRange(_))
  ));
  assert!(matches!(
    validate_range(&end, &start, 4096),
    Err(DdlError::UnsafeRange(_))
  ));
  let mut bad = start.clone();
  bad[0] = b'x';
  assert!(matches!(
    validate_range(&bad, &end, 4096),
    Err(DdlError::UnsafeRange(_))
  ));
  assert!(matches!(
    validate_range(&start, b"v", 4096),
    Err(DdlError::UnsafeRange(_))
  ));
  let extent = extent_range(4096, 4160);
  validate_range(&extent.0, &extent.1, 4096)?;
  let wide = extent_range(4096, 4416);
  assert!(matches!(
    validate_range(&wide.0, &wide.1, 4096),
    Err(DdlError::UnsafeRange(_))
  ));
  let partial = extent_range(4096, 4161);
  assert!(matches!(
    validate_range(&partial.0, &partial.1, 4096),
    Err(DdlError::UnsafeRange(_))
  ));
  Ok(())
}

#[test]
fn r8k2_table_range_bounds_pass_the_real_keyspace_codec() -> TestResult {
  let codec = KeyspaceCodec::new(
    KeyspaceId::new(7).map_err(|err| format!("keyspace id: {err}"))?,
    "ks_7",
  );
  // 1278/1279 straddle the first last-byte 0xFF table id; 0xFFFF and
  // 0xFF_FFFF_FFFF carry consecutive trailing 0xFF bytes; 1_073_742_079 is the
  // largest bounded sharded auto-id; i64::MAX has no successor table.
  let id_li = [
    4350_i64,
    4351,
    0xFFFF,
    0xFF_FFFF_FFFF,
    1_073_742_079,
    i64::MAX,
  ];
  for id in id_li {
    let (start, end) = table_range(id);
    assert!(start < end, "empty table range for {id}");
    validate_range(&start, &end, id)
      .map_err(|err| format!("producer range rejected for {id}: {err}"))?;
    let (physical_start, physical_end) = codec.pack_range(&start, &end);
    codec
      .validate_physical_range(&physical_start, &physical_end)
      .map_err(|err| format!("keyspace guard rejected table {id}: {err}"))?;
  }
  let (start_4350, _) = table_range(4350);
  let (_, end_4352) = table_range(4351);
  assert!(
    matches!(
      validate_range(&start_4350, &end_4352, 4350),
      Err(DdlError::UnsafeRange(_))
    ),
    "a bound skipping the next table must fail"
  );
  let (start_4351, _) = table_range(4351);
  let truncated_end = prefix_end(&start_4351).ok_or("trailing 0xFF has no prefix_end")?;
  assert_ne!(truncated_end, table_range(4351).1);
  assert!(
    matches!(
      validate_range(&start_4351, &truncated_end, 4351),
      Err(DdlError::UnsafeRange(_))
    ),
    "the historical truncated end must be rejected"
  );
  let physical_4351 = codec.pack_key(&start_4351);
  assert!(
    matches!(
      codec.validate_physical_range(&physical_4351, &physical_4351),
      Err(TypeErr::InvalidValue(_))
    ),
    "empty physical bounds must be rejected"
  );
  assert!(
    matches!(
      codec.validate_physical_range(codec.end_key(), codec.end_key()),
      Err(TypeErr::InvalidValue(_))
    ),
    "out-of-keyspace bounds must be rejected"
  );
  Ok(())
}

#[test]
fn sharded_queue_lets_org_progress_independently() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let queue = DdlQueue::new(
      backend(&cluster)?,
      DEFAULT_DDL_SHARD_CNT,
      LeaseOwnerId::new([9; 16]),
      DEFAULT_DDL_LEASE_MS,
    )?;
    let budget = TimeoutBudget::empty();
    let shard_a = queue.shard_of(1);
    assert_eq!(shard_a, shard_of(1, DEFAULT_DDL_SHARD_CNT));
    let org_b = (2..10_000_u64)
      .find(|org| queue.shard_of(*org) != shard_a)
      .ok_or("no independent shard")?;
    let shard_b = queue.shard_of(org_b);
    assert_ne!(shard_a, shard_b);

    let lease_a = queue
      .try_lease(shard_a, budget)
      .await?
      .ok_or("shard busy")?;
    let lease_b = queue
      .try_lease(shard_b, budget)
      .await?
      .ok_or("shard busy")?;
    assert_eq!(lease_a.shard(), shard_a);
    assert!(queue.try_lease(shard_a, budget).await?.is_none());
    assert!(queue.is_busy(shard_b));

    let mut job_a = DdlJob::new(1, 1, DB_ID, SCHEMA_ID, 4, DdlKind::CreateTable);
    job_a.payload = b"a".to_vec();
    let mut job_b = DdlJob::new(2, org_b, DB_ID, SCHEMA_ID, 4, DdlKind::CreateTable);
    job_b.payload = b"b".to_vec();
    assert_eq!(queue.submit(&job_a, &lease_a, budget).await?, shard_a);
    assert_eq!(queue.submit(&job_b, &lease_b, budget).await?, shard_b);

    seed_parent(&cluster, org_b).await?;
    seed_parent(&cluster, 1).await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let mut meta_a = table_meta(1, 10, 4096);
    meta_a.pg_oid = FIRST_USER_OID + 10;
    let mut meta_b = table_meta(org_b, 11, 4100);
    meta_b.pg_oid = FIRST_USER_OID + 11;
    let next_b = queue.next(shard_b, budget).await?.ok_or("missing job")?;
    assert_eq!(next_b.org_id, org_b);
    executor.create_table(&meta_b, budget).await?;
    queue.archive(&next_b, &lease_b, budget).await?;
    drop(lease_b);

    let next_a = queue.next(shard_a, budget).await?.ok_or("missing job")?;
    assert_eq!(next_a.org_id, 1);
    executor.create_table(&meta_a, budget).await?;
    queue.archive(&next_a, &lease_a, budget).await?;
    drop(lease_a);

    let loaded_b = load_table(&backend(&cluster)?, org_b, DB_ID, SCHEMA_ID, 11, budget)
      .await?
      .expect("org_b table 11 must exist");
    assert_eq!(loaded_b.phys_table_id, meta_b.phys_table_id);
    let loaded_a = load_table(&backend(&cluster)?, 1, DB_ID, SCHEMA_ID, 10, budget)
      .await?
      .expect("org 1 table 10 must exist");
    assert_eq!(loaded_a.phys_table_id, meta_a.phys_table_id);
    assert!(queue.next(shard_a, budget).await?.is_none());
    assert!(queue.next(shard_b, budget).await?.is_none());
    Ok(())
  }))
}

#[test]
fn constant_default_is_zero_rewrite_and_volatile_default_backfills() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let codec = cluster.codec("anydb")?;
    let meta = table_meta(1, 10, 4096);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_n(1, "one"))?;
    store.insert(&mut txn, &Handle::Int(2), &row_n(2, "two"))?;
    txn.commit().await?;
    let row_key = codec.pack_key(&store.row_key(&Handle::Int(1)));
    let before = cluster
      .get_value(&row_key, u64::MAX)
      .await?
      .ok_or("missing row")?;

    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let mut column = ColumnMeta::new(ColId::new(3), "qty", SqlType::Int4);
    column.missing_val = Some(OwnedDatum::Int4(42));
    let report = executor
      .add_column(&meta, column, false, ColId::new(1), call(&abort))
      .await?;
    assert!(report.backfill.is_none());
    assert_eq!(
      report.state_li,
      vec![
        SchemaState::DeleteOnly,
        SchemaState::WriteOnly,
        SchemaState::WriteReorg,
        SchemaState::Public,
      ]
    );
    let after = cluster
      .get_value(&row_key, u64::MAX)
      .await?
      .ok_or("missing row")?;
    assert_eq!(before, after);

    let updated = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      10,
      TimeoutBudget::empty(),
    )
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
    let mut volatile_meta = table_meta(1, 12, 5120);
    volatile_meta.name = "t_volatile".into();
    let volatile_store = TableStore::new(volatile_meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    for handle in 1..=3 {
      volatile_store.insert(&mut txn, &Handle::Int(handle), &row_n(handle, "vol"))?;
    }
    txn.commit().await?;
    let mut seed = ColumnMeta::new(ColId::new(3), "seed", SqlType::Int4);
    seed.missing_val = Some(OwnedDatum::Int4(0));
    executor
      .create_table(&volatile_meta, TimeoutBudget::empty())
      .await?;
    let report = executor
      .add_column(&volatile_meta, seed, true, ColId::new(1), call(&abort))
      .await?;
    assert_eq!(
      report.state_li,
      vec![
        SchemaState::DeleteOnly,
        SchemaState::WriteOnly,
        SchemaState::WriteReorg,
      ]
    );
    let job = report.backfill.clone().ok_or("missing backfill job")?;
    assert!(job.column.missing_val.is_none());
    let scanned = executor
      .run_backfill(&job, 2, call(&abort), |index| {
        Ok(OwnedDatum::Int4(100 + index as i32))
      })
      .await?;
    assert_eq!(scanned, 3);
    let finished = executor
      .finish_add_column(&report.meta, ColId::new(3), call(&abort))
      .await?;
    assert_eq!(
      finished.column(ColId::new(3)).map(|column| column.state),
      Some(SchemaState::Public)
    );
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
        OwnedDatum::Int4(100),
        OwnedDatum::Int4(101),
        OwnedDatum::Int4(102)
      ]
    );
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn drop_column_reverses_to_absent_and_hides_the_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 13, 6144);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_n(1, "keep"))?;
    txn.commit().await?;
    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      13,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    let report = executor
      .drop_column(&loaded, ColId::new(2), call(&abort))
      .await?;
    assert_eq!(
      report.state_li,
      vec![
        SchemaState::WriteOnly,
        SchemaState::DeleteOnly,
        SchemaState::Absent,
      ]
    );
    let column = report
      .meta
      .column(ColId::new(2))
      .ok_or("column slot disappeared")?;
    assert!(column.dropped);
    assert_eq!(column.state, SchemaState::Absent);
    let visible = TableStore::new(report.meta, ColId::new(1))?;
    assert!(!visible.full_projection().contains(&ColId::new(2)));
    Ok(())
  }))
}

#[test]
fn create_table_rejects_missing_parent_database() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let meta = table_meta(1, 14, 4096);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let err = executor
      .create_table(&meta, TimeoutBudget::empty())
      .await
      .err()
      .ok_or("missing parent accepted")?;
    assert!(matches!(err, DdlError::InvalidTable(_)));
    Ok(())
  }))
}

#[test]
fn schema_version_cas_conflict_retries() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let store = ConflictOnceStore::new(backend(&cluster)?);
    let executor = DdlExecutor::new(store, DEFAULT_DDL_SHARD_CNT, 1)?;
    let meta = table_meta(1, 15, 5120);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      15,
      TimeoutBudget::empty(),
    )
    .await?
    .expect("created table 15 must exist");
    assert_eq!(loaded.phys_table_id, meta.phys_table_id);
    Ok(())
  }))
}

#[test]
fn schema_barrier_times_out_while_a_node_lags() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let node_id = NodeId::new(1).ok_or("invalid node id")?;
    let lease = NodeLease {
      node_id,
      owner_id: LeaseOwnerId::new([9; 16]),
      expire_ts_ms: u64::MAX,
      applied_control_ts: 1,
      oldest_active_start_ts: 0,
    };
    catalog
      .put_raw(&node_lease_key(1), &lease.encode(), TimeoutBudget::empty())
      .await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let source = AbortSource::new();
    source.abort();
    let abort = source.token();
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(50)), None, None);
    let err = executor
      .schema_barrier(
        anydb_ddl::SchemaEpoch {
          org_id: OrgId::new(1),
          db_id: DatabaseId::new(DB_ID),
          epoch: 5,
        },
        budget,
        &abort,
      )
      .await
      .err()
      .ok_or("stale node converged")?;
    assert!(matches!(err, DdlError::Timeout(TimeoutKind::Statement)));
    Ok(())
  }))
}

#[test]
fn ddl_catalog_event_shares_the_dml_commit_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 16, 6144);
    let mut txn = begin(&cluster).await?;
    txn.put(b"data-key", b"value")?;
    let dml = txn.commit().await?;

    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let mut column = ColumnMeta::new(ColId::new(3), "qty", SqlType::Int4);
    column.missing_val = Some(OwnedDatum::Int4(7));
    let report = executor
      .add_column(&meta, column, false, ColId::new(1), call(&abort))
      .await?;
    assert!(report.commit_ts > dml.commit_ts);

    let polled = backend(&cluster)?
      .poll_cdc(CdcCursor::ZERO, 128, None)
      .await?
      .event_li;
    let data_key = b"data-key".to_vec();
    let meta_key = obj_key(1, DB_ID, SCHEMA_ID, 16);
    let data_pos = polled
      .iter()
      .position(|row| row.key == data_key)
      .ok_or("missing DML event")?;
    let meta_pos = polled
      .iter()
      .position(|row| {
        row.key == meta_key
          && hlc_to_tso(row.commit_ts).is_ok_and(|ts| ts.get() == report.commit_ts)
      })
      .ok_or("missing DDL event")?;
    assert!(data_pos < meta_pos);
    assert_eq!(
      hlc_to_tso(polled[meta_pos].commit_ts)?.get(),
      report.commit_ts
    );
    Ok(())
  }))
}

#[test]
fn ddl_create_table_commits_in_one_txn() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let base_commits = cluster.commit_call_cnt();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let meta = table_meta(1, 20, 8192);
    let outcome = executor.create_table(&meta, TimeoutBudget::empty()).await?;
    assert!(outcome.commit_ts > 0);
    assert_eq!(cluster.commit_call_cnt(), base_commits + 1);
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      20,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert_eq!(loaded.table_id, meta.table_id);
    Ok(())
  }))
}

#[test]
fn ddl_sqlstate_aligns_with_the_store_layer() {
  let error_li = [
    DdlError::Kv(KvErr::Conflict),
    DdlError::Kv(KvErr::KeyLocked),
    DdlError::Kv(KvErr::InvalidRange),
    DdlError::Kv(KvErr::LockTimeout),
    DdlError::Timeout(TimeoutKind::Statement),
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
  assert_eq!(DdlError::Kv(KvErr::Conflict).sqlstate(), "40001");
  assert_eq!(
    DdlError::Kv(KvErr::InvalidRange).sqlstate(),
    KvErr::InvalidRange.sqlstate()
  );
  assert_eq!(DdlError::UniqueViolation(7).sqlstate(), "23505");
  assert_eq!(DdlError::InsufficientPrivilege.sqlstate(), "42501");
  assert_eq!(
    DdlError::Kv(KvErr::LockTimeout).sqlstate(),
    TimeoutKind::Lock.sqlstate()
  );
  assert_eq!(
    DdlError::Timeout(TimeoutKind::Statement).sqlstate(),
    TimeoutKind::Statement.sqlstate()
  );
}

#[test]
fn schema_validator_fences_a_stale_table_version() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 31, 9216);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let node_id = NodeId::new(1).ok_or("invalid node id")?;
    let owner_id = LeaseOwnerId::new([7; 16]);
    let validator = SchemaValidator::new(node_id, owner_id);
    let lease = NodeLease {
      node_id,
      owner_id,
      expire_ts_ms: u64::MAX,
      applied_control_ts: meta.table_version,
      oldest_active_start_ts: 0,
    };
    assert!(validator.observe_lease(&lease, 0));
    let fresh = SchemaFence {
      org_id: meta.org_id,
      db_id: meta.db_id,
      schema_id: meta.schema_id,
      table_id: meta.table_id,
      version: meta.table_version,
    };
    // A commit-time read verifies the exact descriptor version and caches
    // that proof; the zero-RPC check then accepts it without a round trip.
    assert!(validator.record_table_verified(owner_id, &fresh, 0, u64::MAX));
    validator
      .check(&fresh, 0)
      .map_err(|err| format!("fresh fence rejected: {err}"))?;
    let mut altered = meta.clone();
    altered
      .column_li
      .push(ColumnMeta::new(ColId::new(3), "extra", SqlType::Int4));
    executor
      .alter_table(&altered, TimeoutBudget::empty())
      .await?;
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      31,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert_eq!(loaded.table_version, meta.table_version + 1);
    let stale = SchemaFence {
      version: loaded.table_version,
      ..fresh
    };
    let err = validator
      .check(&stale, 0)
      .err()
      .ok_or("stale fence accepted")?;
    assert_eq!(err.sqlstate(), "40001");
    Ok(())
  }))
}

#[test]
fn drop_identity_column_clears_the_identity_marker() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 15, 5120);
    meta.identity_col = Some(ColId::new(2));
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_n(1, "keep"))?;
    txn.commit().await?;
    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      15,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    let report = executor
      .drop_column(&loaded, ColId::new(2), call(&abort))
      .await?;
    assert_eq!(report.meta.identity_col, None);
    Ok(())
  }))
}

#[test]
fn malformed_node_lease_fails_the_convergence_barrier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    catalog
      .put_raw(&node_lease_key(1), b"short", TimeoutBudget::empty())
      .await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let abort = abort_token();
    let err = executor
      .schema_barrier(
        anydb_ddl::SchemaEpoch {
          org_id: OrgId::new(1),
          db_id: DatabaseId::new(DB_ID),
          epoch: 2,
        },
        TimeoutBudget::empty(),
        &abort,
      )
      .await
      .err()
      .ok_or("a corrupt lease must not be skipped")?;
    assert!(matches!(err, DdlError::Catalog(_)));
    Ok(())
  }))
}

#[test]
fn drop_column_rejects_an_unverifiable_expression_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 21, 9216);
    let mut index = IndexMeta::new(IndexId::new(5), "expr_idx", FIRST_USER_OID + 21, Vec::new());
    index.expr_raw = Some(b"lower(name)".to_vec());
    meta.index_li.push(index);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let err = executor
      .drop_column(&meta, ColId::new(2), call(&abort))
      .await
      .err()
      .ok_or("an unverifiable expression index must block the drop")?;
    assert_eq!(err.sqlstate(), "42P17");
    Ok(())
  }))
}
