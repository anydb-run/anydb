//! Table lifecycle, column lifecycle and schema-version fence tests.

use anydb_kv::KvError;
mod common;

use std::time::{Duration, Instant};

use anydb_base::{
  ColId, DatabaseId, IndexId, LeaseOwnerId, NodeId, OwnedDatum, SqlType, TenantId, TimeoutBudget,
  TimeoutKind, strinc,
};
use anydb_catalog::{
  Catalog, ColumnMeta, Error as CatalogError, FIRST_USER_OID, IndexMeta, NodeLease, SchemaFence,
  SchemaState, SchemaValidator, SchemaVer, node_lease_key, schema_epoch_key,
};
use anydb_ddl::{
  DEFAULT_DDL_LEASE_MS, DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor, DdlJob, DdlKind, DdlQueue,
  Error as DdlError, load_table, shard_of, table_range, validate_range,
};
use anydb_index::Handle;
use anydb_kv::{CdcPollReq, CdcSource};
use anydb_kv_mock::MockCluster;
use anydb_store::TableStore;
use common::{
  DB_ID, SCHEMA_ID, TestResult, abort_token, backend, begin, row_a, row_n, seed_parent, table_meta,
};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

fn call(abort: &AbortToken) -> DdlCall<'_> {
  DdlCall {
    budget: TimeoutBudget::empty(),
    abort,
  }
}

#[test]
fn alter_table_republishes_and_rejects_identity_change() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 4, 1024, None);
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
      DEFAULT_DDL_LEASE_MS,
    )?;
    let budget = TimeoutBudget::empty();
    let shard_a = queue.shard_of(1);
    assert_eq!(shard_a, shard_of(1, DEFAULT_DDL_SHARD_CNT));
    let tenant_b = (2..10_000_u64)
      .find(|tenant| queue.shard_of(*tenant) != shard_a)
      .ok_or("no independent shard")?;
    let shard_b = queue.shard_of(tenant_b);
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
    let mut job_b = DdlJob::new(2, tenant_b, DB_ID, SCHEMA_ID, 4, DdlKind::CreateTable);
    job_b.payload = b"b".to_vec();
    assert_eq!(queue.submit(&job_a, &lease_a, budget).await?, shard_a);
    assert_eq!(queue.submit(&job_b, &lease_b, budget).await?, shard_b);

    seed_parent(&cluster, tenant_b).await?;
    seed_parent(&cluster, 1).await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let mut meta_a = table_meta(1, 10, 1024, None);
    meta_a.pg_oid = FIRST_USER_OID + 10;
    let mut meta_b = table_meta(tenant_b, 11, 1028, None);
    meta_b.pg_oid = FIRST_USER_OID + 11;
    let next_b = queue.next(shard_b, budget).await?.ok_or("missing job")?;
    assert_eq!(next_b.tenant_id, tenant_b);
    executor.create_table(&meta_b, budget).await?;
    queue.archive(&next_b, &lease_b, budget).await?;
    drop(lease_b);

    let next_a = queue.next(shard_a, budget).await?.ok_or("missing job")?;
    assert_eq!(next_a.tenant_id, 1);
    executor.create_table(&meta_a, budget).await?;
    queue.archive(&next_a, &lease_a, budget).await?;
    drop(lease_a);

    assert!(
      load_table(&backend(&cluster)?, tenant_b, DB_ID, SCHEMA_ID, 11, budget)
        .await?
        .is_some()
    );
    assert!(
      load_table(&backend(&cluster)?, 1, DB_ID, SCHEMA_ID, 10, budget)
        .await?
        .is_some()
    );
    assert!(queue.next(shard_a, budget).await?.is_none());
    assert!(queue.next(shard_b, budget).await?.is_none());
    Ok(())
  })
}

#[test]
fn constant_default_is_zero_rewrite_and_volatile_default_backfills() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let codec = cluster.codec("anydb")?;
    let meta = table_meta(1, 10, 1024, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_n(1, "one"))?;
    store.insert(&mut txn, &Handle::Int(2), &row_n(2, "two"))?;
    txn.commit().await?;
    let row_key = codec.pack_key(&store.row_key(&Handle::Int(1)));
    let before = cluster.get_value(&row_key, u64::MAX).ok_or("missing row")?;

    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let mut column = ColumnMeta::new(ColId::new(3), "qty", SqlType::Int4);
    column.default_val = Some(OwnedDatum::Int4(42));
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
    let after = cluster.get_value(&row_key, u64::MAX).ok_or("missing row")?;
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
    assert!(job.column.default_val.is_none());
    let scanned = executor
      .run_backfill(&job, 2, call(&abort), |index| {
        OwnedDatum::Int4(100 + index as i32)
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
  })
}

#[test]
fn drop_column_reverses_to_absent_and_hides_the_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 13, 3072, None);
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
  })
}

#[test]
fn create_table_rejects_missing_parent_database() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta(1, 14, 4096, None);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let err = executor
      .create_table(&meta, TimeoutBudget::empty())
      .await
      .err()
      .ok_or("missing parent accepted")?;
    assert!(matches!(err, DdlError::InvalidTable(_)));
    Ok(())
  })
}

#[test]
fn schema_version_cas_conflict_retries() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    cluster.inject_prewrite_conflict();
    let meta = table_meta(1, 15, 5120, None);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    assert!(
      load_table(
        &backend(&cluster)?,
        1,
        DB_ID,
        SCHEMA_ID,
        15,
        TimeoutBudget::empty()
      )
      .await?
      .is_some()
    );
    Ok(())
  })
}

#[test]
fn schema_barrier_times_out_while_a_node_lags() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let node_id = NodeId::new(1).ok_or("invalid node id")?;
    let lease = NodeLease {
      node_id,
      owner_id: LeaseOwnerId::new([9; 16]),
      expire_ts_ms: u64::MAX,
      applied_schema_ver: 1,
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
          tenant_id: TenantId::new(1),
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
  })
}

#[test]
fn ddl_catalog_event_shares_the_dml_commit_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let codec = cluster.codec("anydb")?;
    let meta = table_meta(1, 16, 6144, None);
    let mut txn = begin(&cluster).await?;
    txn.put(b"data-key", b"value")?;
    let dml = txn.commit().await?;

    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let mut column = ColumnMeta::new(ColId::new(3), "qty", SqlType::Int4);
    column.default_val = Some(OwnedDatum::Int4(7));
    let report = executor
      .add_column(&meta, column, false, ColId::new(1), call(&abort))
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
    let meta_key = codec.pack_key(&anydb_catalog::obj_key(1, DB_ID, SCHEMA_ID, 16));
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

#[test]
fn ddl_one_pc_skips_the_redundant_commit_rpc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    cluster.set_one_pc(true);
    let base_prewrite = cluster.prewrite_call_cnt();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let meta = table_meta(1, 20, 8192, None);
    let outcome = executor.create_table(&meta, TimeoutBudget::empty()).await?;
    assert!(outcome.commit_ts > 0);
    assert_eq!(cluster.commit_call_cnt(), 0);
    assert_eq!(cluster.prewrite_call_cnt(), base_prewrite + 1);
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
  })
}

#[test]
fn ddl_sqlstate_aligns_with_the_store_layer() {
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
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 31, 9216, None);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let node_id = NodeId::new(1).ok_or("invalid node id")?;
    let owner_id = LeaseOwnerId::new([7; 16]);
    let validator = SchemaValidator::new(node_id, owner_id);
    let lease = NodeLease {
      node_id,
      owner_id,
      expire_ts_ms: u64::MAX,
      applied_schema_ver: meta.table_version,
      oldest_active_start_ts: 0,
    };
    assert!(validator.observe_lease(&lease, 0));
    let fresh = SchemaFence {
      tenant_id: meta.tenant_id,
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
      .expect_err("stale fence accepted");
    assert_eq!(err.sqlstate(), "40001");
    Ok(())
  })
}

#[test]
fn drop_identity_column_clears_the_identity_marker() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 15, 5120, None);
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
  })
}

#[test]
fn malformed_node_lease_fails_the_convergence_barrier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    catalog
      .put_raw(&node_lease_key(1), b"short", TimeoutBudget::empty())
      .await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let abort = abort_token();
    let err = executor
      .schema_barrier(
        anydb_ddl::SchemaEpoch {
          tenant_id: TenantId::new(1),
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
  })
}

#[test]
fn drop_column_rejects_an_unverifiable_expression_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 21, 9216, None);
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
  })
}

#[test]
fn low_version_db_is_not_released_by_a_high_version_peer() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let catalog = Catalog::new(backend(&cluster)?)?;
    let budget = TimeoutBudget::empty();
    let tenant = TenantId::new(1);
    let high_db = DatabaseId::new(9);
    let this_db = DatabaseId::new(DB_ID);
    let ver_50 = SchemaVer {
      version: 50,
      updated_ts_ms: 1,
    };
    let ver_1 = SchemaVer {
      version: 1,
      updated_ts_ms: 1,
    };
    catalog
      .put_schema_ver(tenant, high_db, ver_50, budget)
      .await?;
    catalog
      .put_schema_ver(tenant, this_db, ver_1, budget)
      .await?;
    let node_id = NodeId::new(1).ok_or("invalid node id")?;
    let lease = NodeLease {
      node_id,
      owner_id: LeaseOwnerId::new([3; 16]),
      expire_ts_ms: u64::MAX,
      // The node applied the high-version neighbour but not this database.
      applied_schema_ver: 50,
      oldest_active_start_ts: 0,
    };
    catalog
      .put_raw(&node_lease_key(1), &lease.encode(), budget)
      .await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let meta = table_meta(1, 51, 15_360, None);
    let scan_before = cluster.scan_call_cnt();
    let missing_err = executor
      .create_table(&meta, budget)
      .await
      .err()
      .ok_or("missing global epoch row with existing schema_ver must fail")?;
    assert!(matches!(
      missing_err,
      DdlError::Catalog(ref cat) if matches!(cat.as_ref(), CatalogError::MissingSchemaEpoch { .. })
    ));
    assert_eq!(cluster.scan_call_cnt(), scan_before);
    catalog
      .put_raw(&schema_epoch_key(), &ver_50.encode(), budget)
      .await?;
    // A pure CREATE publishes the cluster-global epoch but needs no barrier.
    executor.create_table(&meta, budget).await?;
    let stored = catalog
      .get_schema_ver(tenant, this_db, budget)
      .await?
      .ok_or("missing per-database schema version")?;
    // Version 51 is above every existing database version instead of
    // restarting at two, which is what makes the peer's 50 incomparable.
    assert_eq!(stored.version, 51);
    let mut altered = meta.clone();
    altered
      .column_li
      .push(ColumnMeta::new(ColId::new(3), "extra", SqlType::Int4));
    // A generous statement budget keeps a busy CI host from expiring the
    // descriptor write, so the timeout below can only come from the barrier.
    let tight = TimeoutBudget::new(
      Some(Instant::now() + Duration::from_millis(800)),
      None,
      None,
    );
    let err = executor
      .alter_table(&altered, tight)
      .await
      .err()
      .ok_or("the low-version database was released by the peer watermark")?;
    assert!(
      matches!(err, DdlError::Timeout(_)) || matches!(err, DdlError::Kv(KvError::Timeout(_))),
      "the low-version database must not be released while the node lags, got {err:?}"
    );
    // A node that applied the global epoch releases the same barrier.
    let converged = NodeLease {
      applied_schema_ver: stored.version.saturating_add(1),
      ..lease
    };
    catalog
      .put_raw(&node_lease_key(1), &converged.encode(), budget)
      .await?;
    executor
      .schema_barrier(
        anydb_ddl::SchemaEpoch {
          tenant_id: tenant,
          db_id: this_db,
          epoch: stored.version.saturating_add(1),
        },
        budget,
        &abort_token(),
      )
      .await?;
    Ok(())
  })
}
