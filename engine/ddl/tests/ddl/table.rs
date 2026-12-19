//! Table lifecycle, column lifecycle and schema-version fence tests.

use std::time::{Duration, Instant};

use anydb_base::{
  ColId, DatabaseId, IndexId, KeyspaceId, LeaseOwnerId, NodeId, OrgId, OwnedDatum, SqlType,
  TimeoutBudget, TimeoutKind, strinc,
};
use anydb_catalog::{
  Catalog, ColumnMeta, FIRST_USER_OID, IndexMeta, NodeLease, SchemaFence, SchemaState,
  SchemaValidator, node_lease_key,
};
use anydb_ddl::{
  DEFAULT_DDL_LEASE_MS, DEFAULT_DDL_SHARD_CNT, DdlExecutor, DdlJob, DdlKind, DdlQueue,
  Error as DdlError, load_table, shard_of, table_range, validate_range,
};
use anydb_index::{EXPR_MAGIC, EXPR_VERSION, Handle};
use anydb_kv::{CdcPollReq, CdcSource, KeyspaceCodec, KvError, MIN_PHYSICAL_TABLE_ID};
use anydb_kv_mock::MockCluster;
use anydb_store::TableStore;
use hio::MockRuntime;
use hio_sync::AbortSource;

use super::common::{
  DB_ID, SCHEMA_ID, TestResult, abort_token, backend, begin, call, row_a, row_n, seed_parent,
  table_meta,
};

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
fn r8k2_table_range_bounds_pass_the_real_keyspace_codec() -> TestResult {
  let codec = KeyspaceCodec::new(
    KeyspaceId::new(7).map_err(|err| format!("keyspace id: {err}"))?,
    "ks_7",
  );
  // 1278/1279 straddle the first last-byte 0xFF table id; 0xFFFF and
  // 0xFF_FFFF_FFFF carry consecutive trailing 0xFF bytes; 1_073_742_079 is the
  // largest bounded sharded auto-id; i64::MAX has no successor table.
  let id_li = [
    1278_i64,
    1279,
    0xFFFF,
    0xFF_FFFF_FFFF,
    1_073_742_079,
    i64::MAX,
  ];
  for id in id_li {
    let (start, end) = table_range(id);
    assert!(start < end, "empty table range for {id}");
    assert!(
      validate_range(&start, &end, 1024).is_ok(),
      "producer range rejected for {id}"
    );
    let physical_start = codec.pack_key(&start);
    let physical_end = codec.pack_key(&end);
    codec
      .validate_unsafe_destroy_range(&physical_start, &physical_end, MIN_PHYSICAL_TABLE_ID)
      .map_err(|err| format!("keyspace guard rejected table {id}: {err}"))?;
  }
  let (start_1278, _) = table_range(1278);
  let (_, end_1280) = table_range(1279);
  let physical_start = codec.pack_key(&start_1278);
  let physical_later = codec.pack_key(&end_1280);
  assert!(
    codec
      .validate_unsafe_destroy_range(&physical_start, &physical_later, MIN_PHYSICAL_TABLE_ID)
      .is_err(),
    "a bound skipping the next table must fail"
  );
  let (start_1279, _) = table_range(1279);
  let truncated_end = strinc(&start_1279).ok_or("trailing 0xFF has no strinc")?;
  assert_ne!(truncated_end, table_range(1279).1);
  assert!(
    validate_range(&start_1279, &truncated_end, 1024).is_err(),
    "the historical truncated end must be rejected"
  );
  let physical_1279 = codec.pack_key(&start_1279);
  let physical_truncated = codec.pack_key(&truncated_end);
  assert!(
    codec
      .validate_unsafe_destroy_range(&physical_1279, &physical_truncated, MIN_PHYSICAL_TABLE_ID)
      .is_err(),
    "the keyspace guard must reject a truncated trailing table id"
  );
  assert!(
    codec
      .validate_unsafe_destroy_range(&physical_1279, codec.end_key(), MIN_PHYSICAL_TABLE_ID,)
      .is_err(),
    "the keyspace edge must not widen a SQL destroy range"
  );
  Ok(())
}

#[test]
fn sharded_queue_lets_org_progress_independently() -> TestResult {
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
    let mut meta_a = table_meta(1, 10, 1024, None);
    meta_a.pg_oid = FIRST_USER_OID + 10;
    let mut meta_b = table_meta(org_b, 11, 1028, None);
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

    assert!(
      load_table(&backend(&cluster)?, org_b, DB_ID, SCHEMA_ID, 11, budget)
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
    let mut volatile_meta = table_meta(1, 12, 2048, None);
    volatile_meta.name = "t_volatile".into();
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
fn drop_column_keeps_index_predicate_column_ids_after_prefix_drop() -> TestResult {
  fn pred_bytes(col: u32) -> Vec<u8> {
    let mut raw = Vec::new();
    raw.extend_from_slice(&EXPR_MAGIC.to_le_bytes());
    raw.push(EXPR_VERSION);
    raw.extend_from_slice(&3_u32.to_le_bytes());
    raw.extend_from_slice(&0_u32.to_le_bytes());
    raw.push(17);
    raw.extend_from_slice(&col.to_le_bytes());
    raw.push(8);
    raw.extend_from_slice(&0_i64.to_le_bytes());
    raw.push(20);
    raw.push(15);
    raw.extend_from_slice(&0_u32.to_le_bytes());
    raw.extend_from_slice(&1_u32.to_le_bytes());
    raw.extend_from_slice(&2_u32.to_le_bytes());
    raw
  }
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 22, 9220, None);
    meta.column_li = vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "a", SqlType::Int8),
      ColumnMeta::new(ColId::new(3), "b", SqlType::Int8),
      ColumnMeta::new(ColId::new(4), "c", SqlType::Int8),
    ];
    let mut index = IndexMeta::new(
      IndexId::new(6),
      "pred_idx",
      FIRST_USER_OID + 22,
      vec![ColId::new(1)],
    );
    index.pred_raw = Some(pred_bytes(3));
    meta.index_li.push(index);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let report = executor
      .drop_column(&meta, ColId::new(2), call(&abort))
      .await?;
    // The predicate reads `b`, so dropping the unrelated trailing `c` must be
    // allowed after the prefix column `a` is gone.
    let report = executor
      .drop_column(&report.meta, ColId::new(4), call(&abort))
      .await?;
    let err = executor
      .drop_column(&report.meta, ColId::new(3), call(&abort))
      .await
      .err()
      .ok_or("dropping a predicate column must be rejected")?;
    assert_eq!(err.sqlstate(), "42P17");
    Ok(())
  })
}

#[test]
fn r10p23_handle_col_is_shared_across_crates() {
  use anydb_base::{ColId, IndexId};
  use anydb_catalog::{ColumnMeta, IndexMeta, TableMeta};

  let mut meta: TableMeta = table_meta(1, 4, 1024, None);
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "dropped", SqlType::Text),
    ColumnMeta::new(ColId::new(2), "key", SqlType::Int8),
  ];
  meta.column_li[0].dropped = true;
  let mut index = IndexMeta::new(IndexId::new(1), "uq", 50_001, vec![ColId::new(2)]);
  index.unique = true;
  meta.index_li.push(index);
  assert_eq!(anydb_catalog::handle_col(&meta), ColId::new(2));
  assert_eq!(anydb_ddl::handle_col(&meta), ColId::new(2));
}
