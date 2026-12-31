//! Round 2G: table-scoped scheduler locks and GC tracks.

use std::time::{Duration, Instant};

use anydb_base::{ColId, DatabaseId, LeaseOwnerId, OrgId, TimeoutBudget, biject64, unbiject64};
use anydb_catalog::Catalog;
use anydb_ddl::{
  DEFAULT_DDL_LEASE_MS, DEFAULT_DDL_SHARD_CNT, DdlExecutor, DdlJob, DdlQueue, Error, GcQueue,
  GcTask, VALKEY_DB_HEAD_LEN, VALKEY_VERSION_END_TAG, VALKEY_VERSION_TAG,
};
use anydb_index::Handle;
use anydb_spi_kv::KvErr;
use anydb_store::{TableStore, row_prefix, ssi_write_key};
use hio::MockRuntime;
use ordkey::encode_i64_arr;

use super::common::{
  DB_ID, TestCluster, TestResult, abort_token, advance_gc, backend, begin, drained, row_a, row_n,
  seed_parent, table_gc_task, table_meta,
};

#[test]
fn table_locks_isolate_tables_instead_of_whole_shards() -> TestResult {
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
    let shard = queue.shard_of(1);
    let peer = (2..10_000_u64)
      .find(|org| queue.shard_of(*org) == shard)
      .ok_or("no org collides on the same shard")?;

    let first = queue
      .try_table_lease(1, DB_ID, 10, budget)
      .await?
      .ok_or("first table could not be locked")?;
    let cross_org = queue
      .try_table_lease(peer, DB_ID, 10, budget)
      .await?
      .ok_or("another org was blocked by a shared shard")?;
    let other_table = queue
      .try_table_lease(1, DB_ID, 11, budget)
      .await?
      .ok_or("another table of the same org was blocked")?;
    assert!(
      queue.try_table_lease(1, DB_ID, 10, budget).await?.is_none(),
      "the same table is mutually exclusive"
    );

    drop(first);
    let retaken = queue
      .try_table_lease(1, DB_ID, 10, budget)
      .await?
      .ok_or("a lock this process still owns must be retakeable")?;
    assert!(retaken.lease_epoch() > 1);

    assert_eq!(cross_org.table_id(), 10);
    assert_eq!(other_table.table_id(), 11);
    Ok(())
  }))
}

#[test]
fn gc_task_icode_round_trips_and_rejects_old_envelope() -> TestResult {
  let mut task = GcTask::new(7, 3, 90, 4096, vec![(vec![b'a'], vec![b'z'])]);
  task.drop_ts = 100;
  let raw = task.encode()?;
  assert_eq!(GcTask::decode(&raw)?, task);

  // Legacy versioned envelopes and raw non-icode payloads must be rejected.
  let mut old_shell = Vec::new();
  old_shell.extend_from_slice(b"GCTK");
  old_shell.push(4);
  assert!(matches!(
    GcTask::decode(&old_shell),
    Err(Error::InvalidJob(_))
  ));
  let legacy_v8 = [8_u8, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 7];
  assert!(matches!(
    GcTask::decode(&legacy_v8),
    Err(Error::InvalidJob(_))
  ));
  Ok(())
}

#[test]
fn valkey_bounds_match_the_shared_biject_definition() {
  for org in [1_u64, u64::from(u32::MAX), u64::MAX - 1] {
    for org_gen in [0_u64, 9, u64::MAX] {
      for version in [0_u64, 1, u64::MAX - 1, u64::MAX, unbiject64(u64::MAX)] {
        let (start, end) = anydb_ddl::valkey_version_range(org, org_gen, 0, 9, version);
        let (want_start, want_end) =
          anydb_ddl::valkey_version_bounds_stack(OrgId::new(org), org_gen, 0, 9, version);
        assert_eq!(start.as_slice(), want_start.as_slice());
        assert_eq!(end.as_slice(), want_end.as_slice());
        let key = biject64(version);
        assert_eq!(start[VALKEY_DB_HEAD_LEN], VALKEY_VERSION_TAG);
        assert_eq!(&start[VALKEY_DB_HEAD_LEN + 1..], &key.to_be_bytes());
        if key == u64::MAX {
          assert_eq!(end[VALKEY_DB_HEAD_LEN], VALKEY_VERSION_END_TAG);
        } else {
          assert_eq!(end[VALKEY_DB_HEAD_LEN], VALKEY_VERSION_TAG);
          assert_eq!(&end[VALKEY_DB_HEAD_LEN + 1..], &(key + 1).to_be_bytes());
        }
        assert_eq!(unbiject64(biject64(version)), version);
      }
    }
  }
}

#[test]
fn catalog_epoch_cache_evicts_instead_of_growing_without_bound() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    for db_id in 0..70_000_u64 {
      executor.observe_catalog_epoch(OrgId::new(1), DatabaseId::new(db_id), 7);
    }
    assert_eq!(
      executor.observed_catalog_epoch(OrgId::new(1), DatabaseId::new(69_999)),
      7,
      "the newest database stays resident"
    );
    assert_eq!(
      executor.observed_catalog_epoch(OrgId::new(1), DatabaseId::new(0)),
      0,
      "the oldest database is evicted instead of pinning memory"
    );
    Ok(())
  }))
}

#[test]
fn dropping_a_table_removes_every_ssi_range_epoch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let catalog = Catalog::new(backend(&cluster)?)?;
    let budget = TimeoutBudget::empty();
    let mut meta = table_meta(1, 30, 4096);
    meta.name = "t30".into();
    executor.create_table(&meta, budget).await?;
    let mut key_li = Vec::new();
    for id in [1_i64, 42, 1000] {
      let mut row_key = row_prefix(meta.phys_table_id);
      row_key.extend_from_slice(&encode_i64_arr(id));
      key_li.push(ssi_write_key(meta.phys_table_id, &row_key));
    }
    key_li.push(ssi_write_key(meta.phys_table_id, b"raw-epoch"));
    for key in &key_li {
      catalog.put_raw(key, &1_u64.to_be_bytes(), budget).await?;
    }
    executor.drop_table(&meta, budget).await?;
    for key in &key_li {
      assert!(
        catalog.get_raw(key, budget).await?.is_none(),
        "a dropped table must not leak any SSI range-epoch key"
      );
    }
    Ok(())
  }))
}

#[test]
fn dropping_a_table_purges_multiple_ssi_epoch_pages() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let catalog = Catalog::new(backend(&cluster)?)?;
    let budget = TimeoutBudget::empty();
    let meta = table_meta(1, 40, 4100);
    executor.create_table(&meta, budget).await?;
    let mut key_li = Vec::new();
    for id in 0..1_100_i64 {
      let mut row_key = row_prefix(meta.phys_table_id);
      row_key.extend_from_slice(&encode_i64_arr(id));
      let key = ssi_write_key(meta.phys_table_id, &row_key);
      catalog.put_raw(&key, &1_u64.to_be_bytes(), budget).await?;
      key_li.push(key);
    }
    executor.drop_table(&meta, budget).await?;
    for key in &key_li {
      assert!(
        catalog.get_raw(key, budget).await?.is_none(),
        "multi-page SSI purge left an epoch key behind"
      );
    }
    Ok(())
  }))
}

#[test]
fn large_sql_range_still_uses_range_destruction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let meta = table_meta(1, 1, 4096);
    let store = TableStore::new(meta, ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(0), &row_a())?;
    for handle in 1..=1_100_i64 {
      store.insert(&mut txn, &Handle::Int(handle), &row_n(handle, "name"))?;
    }
    txn.commit().await?;

    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let mut queue = GcQueue::new();
    let task = table_gc_task(1, 4096, 1_000);
    queue.persist(&codec, &kv, &task, budget).await?;
    let abort = abort_token();
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    assert_eq!(
      drained(&mut queue, &codec, &cluster, &kv, safe, &abort).await?,
      1
    );
    assert_eq!(
      cluster.destroy_li().len(),
      1,
      "a range above the small-table bound uses delete_range"
    );
    assert!(queue.pending_li(&kv, budget).await?.is_empty());
    Ok(())
  }))
}

#[test]
fn gc_drain_stops_at_the_first_task_above_the_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let mut queue = GcQueue::new();
    let old = table_gc_task(1, 4096, 1_000);
    let new = table_gc_task(2, 4100, 2_000);
    queue.persist(&codec, &kv, &old, budget).await?;
    queue.persist(&codec, &kv, &new, budget).await?;
    let abort = abort_token();
    let safe = advance_gc(&cluster, &codec, 1_500, &abort).await?;
    assert_eq!(
      drained(&mut queue, &codec, &cluster, &kv, safe, &abort).await?,
      1
    );
    let left = queue.pending_li(&kv, budget).await?;
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].task_id, 2, "the newer task stays protected");
    assert_eq!(left[0].org_id, 1);
    Ok(())
  }))
}

#[test]
fn malformed_job_bytes_are_rejected() {
  let err = DdlJob::decode(b"not-a-job").expect_err("an unknown envelope must not be decoded");
  assert!(
    matches!(err, Error::Base(_) | Error::InvalidJob(_)),
    "unexpected decode error: {err:?}"
  );
}

#[test]
fn an_expired_lease_read_propagates_instead_of_reporting_contention() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let queue = DdlQueue::new(
      backend(&cluster)?,
      DEFAULT_DDL_SHARD_CNT,
      LeaseOwnerId::new([5; 16]),
      DEFAULT_DDL_LEASE_MS,
    )?;
    let expired = TimeoutBudget::new(Some(Instant::now() - Duration::from_millis(1)), None, None);
    let table_err = queue
      .try_table_lease(1, DB_ID, 10, expired)
      .await
      .err()
      .ok_or("a failed table lock read was swallowed as contention")?;
    assert!(matches!(
      table_err,
      Error::Timeout(_) | Error::Kv(KvErr::LockTimeout)
    ));
    let shard_err = queue
      .try_lease(queue.shard_of(1), expired)
      .await
      .err()
      .ok_or("a failed shard lease read was swallowed as contention")?;
    assert!(matches!(
      shard_err,
      Error::Timeout(_) | Error::Kv(KvErr::LockTimeout)
    ));
    assert!(!queue.is_busy(queue.shard_of(1)));
    Ok(())
  }))
}
