//! Safe-point gated GC and GC task finalisation tests.

use anydb_base::{ColId, IndexId, LeaseOwnerId, NodeId, TableId, TimeoutBudget, tso_physical_ms};
use anydb_catalog::{
  Catalog, CatalogMutation, FIRST_USER_OID, GcLease, IndexMeta, NodeLease, commit_mutation_li,
  gc_lease_key, gc_task_key, node_lease_key,
};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlExecutor, Error as DdlError, GC_LIFE_TIME_MS, GcLeaseStamp, GcQueue,
  GcRoute, GcTask, SafePointPlane, load_table, table_range,
};
use anydb_index::Handle;
use anydb_spi_type::KeyspaceSlot;
use anydb_store::TableStore;
use hio::MockRuntime;

use super::common::{
  DB_ID, SCHEMA_ID, TestCluster, TestResult, abort_token, advance_gc, backend, begin, drain_run,
  drained, gc_run, install_gc_lease, row_a, row_n, seed_parent, table_gc_task, table_meta,
  test_stamp,
};

#[test]
fn mode_b_truncate_and_drop_wait_for_the_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let codec = cluster.codec("anydb")?;
    let mut meta = table_meta(1, 10, 5120);
    meta.index_li.push(IndexMeta::new(
      IndexId::new(7),
      "idx",
      FIRST_USER_OID + 20,
      vec![ColId::new(2)],
    ));
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    store.insert(&mut txn, &Handle::Int(2), &row_n(2, "beta"))?;
    txn.commit().await?;
    let old_physical = codec.pack_key(&store.row_key(&Handle::Int(1)));
    let old_row_val = cluster
      .get_value(&old_physical, u64::MAX)
      .await?
      .expect("seeded row before truncate");
    assert!(!old_row_val.is_empty());

    let mut executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let outcome = executor
      .truncate_table(&meta, TimeoutBudget::empty())
      .await?;
    assert_ne!(outcome.new_phys_table_id, Some(meta.phys_table_id));
    assert_eq!(outcome.table_version, 2);
    assert_eq!(outcome.reset_byte_li.len(), 1);
    assert_eq!(outcome.reset_byte_li[0].table_id, TableId::new(10));
    assert_eq!(
      executor.gc_pending_li(TimeoutBudget::empty()).await?.len(),
      1
    );
    // The orphaned row survives until the safe point passes.
    assert_eq!(
      cluster.get_value(&old_physical, u64::MAX).await?,
      Some(old_row_val.clone())
    );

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
    assert_eq!(updated.table_version, 2);
    assert_ne!(updated.phys_table_id, meta.phys_table_id);

    let kv = backend(&cluster)?;
    let abort = abort_token();
    let gc = executor.gc_mut();
    let early_sp =
      cluster.advance_txn_safe_point_sync(codec.id().get(), outcome.commit_ts.saturating_sub(1))?;
    let early = anydb_ddl::GcBound {
      txn_safe_point: early_sp,
      gc_safe_point: cluster.gc_safe_point(codec.id().get()),
    };
    assert_eq!(drained(gc, &codec, &cluster, &kv, early, &abort).await?, 0);
    assert!(cluster.destroy_li().is_empty());
    assert_eq!(
      cluster.get_value(&old_physical, u64::MAX).await?,
      Some(old_row_val)
    );

    let late = advance_gc(&cluster, &codec, outcome.commit_ts, &abort).await?;
    let destroyed = drained(gc, &codec, &cluster, &kv, late, &abort).await?;
    assert!(destroyed > 0);
    assert!(
      cluster.destroy_li().is_empty(),
      "a small table retires through MVCC tombstones instead of a range deletion"
    );
    assert!(cluster.get_value(&old_physical, u64::MAX).await?.is_none());
    assert!(
      executor
        .gc_pending_li(TimeoutBudget::empty())
        .await?
        .is_empty()
    );

    let drop = executor
      .drop_table(&updated, TimeoutBudget::empty())
      .await?;
    let drop_task_id = drop.gc_task_id.expect("drop_table must emit gc_task_id");
    assert_ne!(drop_task_id, 0);
    assert_eq!(drop.reset_byte_li.len(), 1);
    assert_eq!(drop.reset_byte_li[0].table_id, TableId::new(10));
    assert!(
      load_table(
        &backend(&cluster)?,
        1,
        DB_ID,
        SCHEMA_ID,
        10,
        TimeoutBudget::empty()
      )
      .await?
      .is_none()
    );
    assert_eq!(
      executor.gc_pending_li(TimeoutBudget::empty()).await?.len(),
      1
    );
    Ok(())
  }))
}

#[test]
fn mode_a_truncate_advances_scope_and_queues_index_range() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let codec = cluster.codec("anydb")?;
    let mut meta = table_meta(1, 10, 5120);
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
    let new_phys = outcome.new_phys_table_id.ok_or("missing new physical id")?;
    assert_ne!(new_phys, meta.phys_table_id);
    let task = executor
      .gc_pending_li(TimeoutBudget::empty())
      .await?
      .first()
      .ok_or("missing GC task")?
      .clone();
    assert_eq!(task.range_li.len(), 1);
    let old_val = cluster
      .get_value(&old_physical, u64::MAX)
      .await?
      .expect("old row before GC");
    assert!(!old_val.is_empty());

    let kv = backend(&cluster)?;
    let abort = abort_token();
    let gc = executor.gc_mut();
    let safe_point = advance_gc(&cluster, &codec, outcome.commit_ts, &abort).await?;
    let destroyed = drained(gc, &codec, &cluster, &kv, safe_point, &abort).await?;
    assert_eq!(destroyed, 1);
    assert!(cluster.get_value(&old_physical, u64::MAX).await?.is_none());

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
    assert_eq!(updated.phys_table_id, new_phys);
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
  }))
}

#[test]
fn gc_lease_fences_other_core_and_expires() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let owner_a = LeaseOwnerId::new([7; 16]);
    let owner_b = LeaseOwnerId::new([8; 16]);
    let budget = TimeoutBudget::empty();
    // Install an already-expired lease row, then let another node take it over.
    catalog
      .put_raw(
        &gc_lease_key(1),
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
  }))
}

#[test]
fn gc_queue_keeps_task_until_the_safe_point_moves() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let task = table_gc_task(1, 4096, 1_000);
    queue
      .persist(&codec, &kv, &task, TimeoutBudget::empty())
      .await?;
    assert_eq!(
      queue.pending_li(&kv, TimeoutBudget::empty()).await?.len(),
      1
    );
    let abort = abort_token();
    let early_sp = cluster.advance_txn_safe_point_sync(codec.id().get(), 999)?;
    let early = anydb_ddl::GcBound {
      txn_safe_point: early_sp,
      gc_safe_point: cluster.gc_safe_point(codec.id().get()),
    };
    assert_eq!(
      drained(&mut queue, &codec, &cluster, &kv, early, &abort).await?,
      0
    );
    assert!(cluster.destroy_li().is_empty());
    let late = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    assert_eq!(
      drained(&mut queue, &codec, &cluster, &kv, late, &abort).await?,
      1
    );
    assert!(
      queue
        .pending_li(&kv, TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    assert!(
      cluster.destroy_li().is_empty(),
      "a probed empty range costs zero writes"
    );
    Ok(())
  }))
}

#[test]
fn poison_task_is_quarantined_without_blocking_later_tasks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let mut queue = GcQueue::new();
    let poison_key = gc_task_key(codec.id().get(), 1_000, 1, 1);
    commit_mutation_li(
      &kv,
      vec![CatalogMutation::put(&poison_key, b"not-a-gc-task")],
      budget,
    )
    .await?;
    let task = table_gc_task(2, 4096, 1_000);
    queue.persist(&codec, &kv, &task, budget).await?;
    let abort = abort_token();
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    assert_eq!(
      drained(&mut queue, &codec, &cluster, &kv, safe, &abort).await?,
      1,
      "the valid task is still retired"
    );
    assert!(
      cluster.destroy_li().is_empty(),
      "a probed empty range costs zero writes"
    );
    assert!(
      queue.pending_li(&kv, budget).await?.is_empty(),
      "the poison row is removed from the live queue"
    );
    Ok(())
  }))
}

#[test]
fn gc_drain_requires_the_lease() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let task = table_gc_task(1, 4096, 1_000);
    queue
      .persist(&codec, &kv, &task, TimeoutBudget::empty())
      .await?;
    let abort = abort_token();
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    // An absent lease row must fail before touching any task or range.
    let stale = queue
      .drain_routed(
        GcRoute {
          target_li: &[],
          safe_point: &cluster,
        },
        &codec,
        &kv,
        safe,
        drain_run(test_stamp(codec.id().get()), &abort),
      )
      .await;
    assert!(
      matches!(stale, Err(DdlError::LeaseLost)),
      "drain without a live SYS_GC_LEASE row must fail with LeaseLost, got {stale:?}"
    );
    assert!(cluster.destroy_li().is_empty());
    assert_eq!(
      queue.pending_li(&kv, TimeoutBudget::empty()).await?.len(),
      1
    );
    assert_eq!(
      drained(&mut queue, &codec, &cluster, &kv, safe, &abort).await?,
      1
    );
    assert!(
      cluster.destroy_li().is_empty(),
      "a probed empty range costs zero writes"
    );
    Ok(())
  }))
}

#[test]
fn gc_finalise_never_resurrects_a_destroyed_task() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let task = table_gc_task(1, 4096, 1_000);
    queue
      .persist(&codec, &kv, &task, TimeoutBudget::empty())
      .await?;
    let abort = abort_token();
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    assert_eq!(
      drained(&mut queue, &codec, &cluster, &kv, safe, &abort).await?,
      1
    );
    assert!(
      queue
        .pending_li(&kv, TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    // A slow DDL writer still holding the open row must not put it back.
    let mut stale = task;
    stale.drop_ts = 2_000;
    stale.stamp_keyspace(&codec, KeyspaceSlot::Sys);
    let fin_err = queue
      .finalise(&kv, &stale, TimeoutBudget::empty())
      .await
      .expect_err("finalise of retired task must fail");
    assert!(
      matches!(fin_err, DdlError::InvalidJob(_)),
      "expected InvalidJob after retirement, got {fin_err:?}"
    );
    assert!(
      queue
        .pending_li(&kv, TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    Ok(())
  }))
}

#[test]
fn gc_finalise_is_idempotent() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let (start, end) = table_range(4096);
    let task = GcTask::new(1, 1, 1_000, 4096, vec![(start, end)]);
    queue
      .persist(&codec, &kv, &task, TimeoutBudget::empty())
      .await?;
    let mut first = task.clone();
    first.drop_ts = 1_000;
    first.stamp_keyspace(&codec, KeyspaceSlot::Sys);
    queue.finalise(&kv, &first, TimeoutBudget::empty()).await?;
    let mut second = task.clone();
    second.drop_ts = 2_000;
    second.stamp_keyspace(&codec, KeyspaceSlot::Sys);
    queue.finalise(&kv, &second, TimeoutBudget::empty()).await?;
    let task_li = queue.pending_li(&kv, TimeoutBudget::empty()).await?;
    assert_eq!(task_li.len(), 1);
    assert_eq!(task_li[0].drop_ts, 1_000);
    Ok(())
  }))
}

#[test]
fn gc_validate_task_rejects_a_cross_table_range() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let (start, end) = table_range(5120);
    let mut task = GcTask::new(1, 1, 1_000, 4096, vec![(start, end)]);
    task.drop_ts = 1_000;
    assert!(matches!(
      queue
        .persist(&codec, &kv, &task, TimeoutBudget::empty())
        .await,
      Err(DdlError::UnsafeRange(_))
    ));
    let (start, end) = table_range(4096);
    let mut ok = GcTask::new(2, 1, 1_000, 4096, vec![(start, end)]);
    ok.drop_ts = 1_000;
    queue
      .persist(&codec, &kv, &ok, TimeoutBudget::empty())
      .await
      .map_err(|err| format!("owned range rejected: {err}"))?;
    Ok(())
  }))
}

#[test]
fn gc_drain_quarantines_a_corrupted_finalised_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    // A structurally decodable but cross-table task that is already finalised.
    // `persist` validates, so write the raw row directly; the drain itself must
    // reject it without blocking the valid task behind it.
    let (corrupt_start, corrupt_end) = table_range(5120);
    let mut corrupt = GcTask::new(1, 1, 1_000, 4096, vec![(corrupt_start, corrupt_end)]);
    corrupt.drop_ts = 1_000;
    corrupt.stamp_keyspace(&codec, KeyspaceSlot::Sys);
    let corrupt_key = gc_task_key(
      corrupt.keyspace_id,
      corrupt.drop_ts,
      corrupt.org_id,
      corrupt.task_id,
    );
    commit_mutation_li(
      &kv,
      vec![CatalogMutation::put(&corrupt_key, &corrupt.encode()?)],
      budget,
    )
    .await?;
    let valid = table_gc_task(2, 4096, 1_000);
    queue.persist(&codec, &kv, &valid, budget).await?;
    let abort = abort_token();
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    assert_eq!(
      drained(&mut queue, &codec, &cluster, &kv, safe, &abort).await?,
      1
    );
    assert!(
      cluster.destroy_li().is_empty(),
      "a probed empty range costs zero writes"
    );
    assert!(
      queue.pending_li(&kv, budget).await?.is_empty(),
      "the rejected dead letter is removed from the live queue"
    );
    Ok(())
  }))
}

/// Writes one live node lease with the requested watermark.
async fn put_node_lease(
  cluster: &TestCluster,
  node_id: u64,
  applied_control_ts: u64,
  oldest_active_start_ts: u64,
) -> TestResult {
  let catalog = Catalog::new(backend(cluster)?)?;
  let lease = NodeLease {
    node_id: NodeId::new(node_id).ok_or("invalid node id")?,
    owner_id: LeaseOwnerId::new([node_id as u8; 16]),
    expire_ts_ms: u64::MAX,
    applied_control_ts,
    oldest_active_start_ts,
  };
  catalog
    .put_raw(
      &node_lease_key(node_id),
      &lease.encode(),
      TimeoutBudget::empty(),
    )
    .await?;
  Ok(())
}

async fn put_gc_lease(cluster: &TestCluster, keyspace_id: u32) -> TestResult<GcLeaseStamp> {
  let kv = backend(cluster)?;
  let stamp = test_stamp(keyspace_id);
  install_gc_lease(&kv, stamp).await?;
  Ok(stamp)
}

#[test]
fn gc_zero_idle_nodes_do_not_pin_the_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    put_node_lease(&cluster, 1, 1, 0).await?;
    put_node_lease(&cluster, 2, 1, 0).await?;
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let codec = cluster.codec("anydb")?;
    let stamp = put_gc_lease(&cluster, codec.id().get()).await?;
    let abort = abort_token();
    assert_eq!(
      queue
        .oldest_active_start_ts(&kv, TimeoutBudget::empty())
        .await?,
      None
    );
    let run = gc_run(stamp, &abort);
    queue.advance_and_drain(&codec, &cluster, &kv, run).await?;
    let now_ms = tso_physical_ms(cluster.tso_one().await?);
    assert_eq!(
      tso_physical_ms(queue.last_txn_safe_point()),
      now_ms.saturating_sub(GC_LIFE_TIME_MS)
    );
    assert_eq!(
      tso_physical_ms(queue.last_safe_point()),
      now_ms.saturating_sub(GC_LIFE_TIME_MS)
    );
    Ok(())
  }))
}

#[test]
fn gc_oldest_active_ignores_idle_nodes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    put_node_lease(&cluster, 1, 1, 0).await?;
    put_node_lease(&cluster, 2, 1, 12_345).await?;
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let codec = cluster.codec("anydb")?;
    let stamp = put_gc_lease(&cluster, codec.id().get()).await?;
    let abort = abort_token();
    assert_eq!(
      queue
        .oldest_active_start_ts(&kv, TimeoutBudget::empty())
        .await?,
      Some(12_345)
    );
    let run = gc_run(stamp, &abort);
    queue.advance_and_drain(&codec, &cluster, &kv, run).await?;
    assert_eq!(queue.last_txn_safe_point(), 12_345);
    assert_eq!(queue.last_safe_point(), 12_345);
    Ok(())
  }))
}

#[test]
fn gc_advance_fails_without_the_lease() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let codec = cluster.codec("anydb")?;
    let abort = abort_token();
    let run = gc_run(test_stamp(codec.id().get()), &abort);
    let err = queue
      .advance_and_drain(&codec, &cluster, &kv, run)
      .await
      .expect_err("advance without a live SYS_GC_LEASE row must fail");
    assert!(
      matches!(err, DdlError::LeaseLost),
      "unexpected error: {err}"
    );
    assert_eq!(queue.last_safe_point(), 0);
    let bound = cluster.gc_bound(codec.id().get())?;
    assert_eq!(bound.min(), 0);
    Ok(())
  }))
}

#[test]
fn malformed_node_lease_blocks_the_gc_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    catalog
      .put_raw(&node_lease_key(9), b"bad", TimeoutBudget::empty())
      .await?;
    let queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let err = queue
      .oldest_active_start_ts(&kv, TimeoutBudget::empty())
      .await
      .err()
      .ok_or("a corrupt lease must not be skipped")?;
    assert!(matches!(err, DdlError::Catalog(_)));
    Ok(())
  }))
}

#[test]
fn pending_li_rejects_malformed_gc_task_row_until_drain_cleans_it() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let bad_key = gc_task_key(codec.id().get(), 1_000, 1, 77);
    commit_mutation_li(
      &kv,
      vec![CatalogMutation::put(&bad_key, b"malformed-gc-task")],
      budget,
    )
    .await?;
    let err = queue
      .pending_li(&kv, budget)
      .await
      .err()
      .ok_or("pending_li must fail on malformed SYS_GC_TASK row")?;
    assert!(
      matches!(&err, DdlError::InvalidJob(_)),
      "unexpected error: {err}"
    );

    let abort = abort_token();
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    assert_eq!(
      drained(&mut queue, &codec, &cluster, &kv, safe, &abort).await?,
      0
    );
    assert!(queue.pending_li(&kv, budget).await?.is_empty());
    Ok(())
  }))
}
