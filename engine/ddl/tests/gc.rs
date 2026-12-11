//! Safe-point gated GC and GC task finalisation tests.

mod common;

use anydb_base::{
  ColId, DatabaseId, IndexId, LeaseOwnerId, NodeId, ScopeId, TableId, TimeoutBudget,
  tso_physical_ms,
};
use anydb_catalog::{
  Catalog, FIRST_USER_OID, GcLease, IndexMeta, NodeLease, commit_mutation_li, db_key, gc_lease_key,
  gc_task_key, node_lease_key, schema_key,
};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlExecutor, Error as DdlError, GC_LIFE_TIME_MS, GcAdvance, GcDrain,
  GcQueue, GcRun, GcTask, ValkeyGcTarget, load_table, table_range, valkey_version_range,
};
use anydb_index::Handle;
use anydb_kv::{GcCoordinator, GcPd, MutationEntry};
use anydb_kv_mock::MockCluster;
use anydb_store::TableStore;
use common::{
  DB_ID, SCHEMA_ID, TestResult, abort_token, backend, begin, row_a, row_n, seed_parent, table_meta,
};
use hio::MockRuntime;
use hio_sync::AbortToken;

fn drain_run(lease_held: bool, abort: &AbortToken) -> GcDrain<'_> {
  GcDrain {
    lease_held,
    budget: TimeoutBudget::empty(),
    abort,
  }
}

#[test]
fn mode_b_truncate_and_drop_wait_for_the_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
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
    store.insert(&mut txn, &Handle::Int(2), &row_n(2, "beta"))?;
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
    assert_eq!(
      executor.gc_pending_li(TimeoutBudget::empty()).await?.len(),
      1
    );
    // The orphaned row survives until the safe point passes.
    assert!(cluster.get_value(&old_physical, u64::MAX).is_some());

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
        .drain(&coordinator, &kv, early, drain_run(true, &abort))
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
      .drain(&coordinator, &kv, late, drain_run(true, &abort))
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
  })
}

#[test]
fn mode_a_truncate_advances_scope_and_queues_index_range() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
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
      .drain(&coordinator, &kv, safe_point, drain_run(true, &abort))
      .await?;
    assert_eq!(destroyed, 2);
    assert!(cluster.get_value(&old_physical, u64::MAX).is_none());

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
        .drain(&coordinator, &kv, early, drain_run(true, &abort))
        .await?,
      0
    );
    assert!(cluster.destroy_li().is_empty());
    let late = coordinator
      .advance(&cluster, 1_000, 600, TimeoutBudget::empty(), Some(&abort))
      .await?;
    assert_eq!(
      queue
        .drain(&coordinator, &kv, late, drain_run(true, &abort))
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
fn valkey_task_with_a_zero_tenant_is_rejected_on_persist() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let kv = backend(&cluster)?;
    let queue = GcQueue::new();
    let target = ValkeyGcTarget {
      space: 0,
      db_id: 2,
      version: 3,
    };
    let task = GcTask::valkey(1, 0, 1_000, target, vec![valkey_version_range(0, 0, 2, 3)]);
    let err = queue
      .persist(&kv, &task, TimeoutBudget::empty())
      .await
      .expect_err("the reserved tenant must be rejected before it is durable");
    assert!(matches!(err, DdlError::UnsafeRange(_)));
    assert!(
      queue
        .pending_li(&kv, TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    Ok(())
  })
}

#[test]
fn poison_task_is_quarantined_without_blocking_later_tasks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let mut queue = GcQueue::new();
    let poison_key = gc_task_key(1, 1);
    commit_mutation_li(
      &kv,
      vec![MutationEntry::put(&poison_key, b"not-a-gc-task")],
      &poison_key,
      budget,
      "internal_ddl",
    )
    .await?;
    let (start, end) = table_range(1024);
    let mut task = GcTask::new(2, 1, 1_000, 1024, None, vec![(start, end)]);
    task.drop_ts = 1_000;
    queue.persist(&kv, &task, budget).await?;
    let coordinator = GcCoordinator::new(&codec, 0);
    let abort = abort_token();
    let safe = coordinator
      .advance(&cluster, 1_000, 600, budget, Some(&abort))
      .await?;
    assert_eq!(
      queue
        .drain(&coordinator, &kv, safe, drain_run(true, &abort))
        .await?,
      1,
      "the valid task is still retired"
    );
    assert_eq!(cluster.destroy_li().len(), 1);
    assert!(
      queue.pending_li(&kv, budget).await?.is_empty(),
      "the poison row is removed from the live queue"
    );
    Ok(())
  })
}

#[test]
fn gc_drain_requires_the_lease() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let (start, end) = table_range(1024);
    let mut task = GcTask::new(1, 1, 1_000, 1024, None, vec![(start, end)]);
    task.drop_ts = 1_000;
    queue.persist(&kv, &task, TimeoutBudget::empty()).await?;
    let coordinator = GcCoordinator::new(&codec, 0);
    let abort = abort_token();
    let safe = coordinator
      .advance(&cluster, 1_000, 600, TimeoutBudget::empty(), Some(&abort))
      .await?;
    assert_eq!(
      queue
        .drain(&coordinator, &kv, safe, drain_run(false, &abort))
        .await?,
      0
    );
    assert!(cluster.destroy_li().is_empty());
    assert_eq!(
      queue.pending_li(&kv, TimeoutBudget::empty()).await?.len(),
      1
    );
    assert_eq!(
      queue
        .drain(&coordinator, &kv, safe, drain_run(true, &abort))
        .await?,
      1
    );
    assert_eq!(cluster.destroy_li().len(), 1);
    Ok(())
  })
}

#[test]
fn gc_finalise_never_resurrects_a_destroyed_task() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let (start, end) = table_range(1024);
    let mut task = GcTask::new(1, 1, 1_000, 1024, None, vec![(start, end)]);
    task.drop_ts = 1_000;
    queue.persist(&kv, &task, TimeoutBudget::empty()).await?;
    let coordinator = GcCoordinator::new(&codec, 0);
    let abort = abort_token();
    let safe = coordinator
      .advance(&cluster, 1_000, 600, TimeoutBudget::empty(), Some(&abort))
      .await?;
    assert_eq!(
      queue
        .drain(&coordinator, &kv, safe, drain_run(true, &abort))
        .await?,
      1
    );
    assert!(
      queue
        .pending_li(&kv, TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    // A slow DDL writer still holding the open row must not put it back.
    let mut stale = task.clone();
    stale.drop_ts = 2_000;
    assert!(
      queue
        .finalise(&kv, &stale, TimeoutBudget::empty())
        .await
        .is_err()
    );
    assert!(
      queue
        .pending_li(&kv, TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    Ok(())
  })
}

#[test]
fn gc_finalise_is_idempotent() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let (start, end) = table_range(1024);
    let task = GcTask::new(1, 1, 1_000, 1024, None, vec![(start, end)]);
    queue.persist(&kv, &task, TimeoutBudget::empty()).await?;
    let mut first = task.clone();
    first.drop_ts = 1_000;
    queue.finalise(&kv, &first, TimeoutBudget::empty()).await?;
    let mut second = task.clone();
    second.drop_ts = 2_000;
    queue.finalise(&kv, &second, TimeoutBudget::empty()).await?;
    let task_li = queue.pending_li(&kv, TimeoutBudget::empty()).await?;
    assert_eq!(task_li.len(), 1);
    assert_eq!(task_li[0].drop_ts, 1_000);
    Ok(())
  })
}

#[test]
fn gc_validate_task_rejects_a_cross_table_range() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let (start, end) = table_range(2048);
    let mut task = GcTask::new(1, 1, 1_000, 1024, None, vec![(start, end)]);
    task.drop_ts = 1_000;
    assert!(matches!(
      queue.persist(&kv, &task, TimeoutBudget::empty()).await,
      Err(DdlError::UnsafeRange(_))
    ));
    let (start, end) = table_range(1024);
    let mut ok = GcTask::new(2, 1, 1_000, 1024, None, vec![(start, end)]);
    ok.drop_ts = 1_000;
    queue
      .persist(&kv, &ok, TimeoutBudget::empty())
      .await
      .map_err(|err| format!("owned range rejected: {err}"))?;
    Ok(())
  })
}

#[test]
fn gc_queue_accepts_a_valkey_version_prefix() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let (start, end) = valkey_version_range(1, 0, 2, 7);
    let target = ValkeyGcTarget {
      space: 0,
      db_id: 2,
      version: 7,
    };
    let mut task = GcTask::valkey(1, 1, 1_000, target, vec![(start, end)]);
    task.drop_ts = 1_000;
    queue.persist(&kv, &task, budget).await?;
    // A version-8 interval can never be destroyed by a version-7 task.
    let (other_start, other_end) = valkey_version_range(1, 0, 2, 8);
    let mut escaped = GcTask::valkey(2, 1, 1_000, target, vec![(other_start, other_end)]);
    escaped.drop_ts = 1_000;
    assert!(matches!(
      queue.persist(&kv, &escaped, budget).await,
      Err(DdlError::UnsafeRange(_))
    ));
    let coordinator = GcCoordinator::new(&codec, 0);
    let abort = abort_token();
    let safe = coordinator
      .advance(&cluster, 1_000, 600, budget, Some(&abort))
      .await?;
    assert_eq!(
      queue
        .drain(&coordinator, &kv, safe, drain_run(true, &abort))
        .await?,
      1
    );
    assert_eq!(cluster.destroy_li().len(), 1);
    assert!(queue.pending_li(&kv, budget).await?.is_empty());
    Ok(())
  })
}

#[test]
fn valkey_task_carries_its_physical_space() {
  let identity = valkey_version_range(1, 0, 2, 7);
  let rotation = valkey_version_range(1, 1, 2, 7);
  // The space marker follows `v{tenant}` and keeps the two namespaces apart.
  assert_eq!(identity.0[1 + 8], 0);
  assert_eq!(rotation.0[1 + 8], 1);
  assert_ne!(identity, rotation);
  let target = ValkeyGcTarget {
    space: 1,
    db_id: 2,
    version: 7,
  };
  let task = GcTask::valkey(3, 1, 1_000, target, vec![rotation]);
  let raw = task.encode().expect("encode");
  assert_eq!(GcTask::decode(&raw).expect("decode"), task);
  // An unknown space can never be persisted or decoded.
  let bad_target = ValkeyGcTarget {
    space: 2,
    db_id: 2,
    version: 7,
  };
  let bad = GcTask::valkey(4, 1, 1_000, bad_target, Vec::new());
  assert!(bad.encode().is_err());
}

#[test]
fn gc_drain_quarantines_a_corrupted_finalised_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    // A structurally decodable but cross-table task that is already finalised.
    // `persist` validates, so write the raw row directly; the drain itself must
    // reject it without blocking the valid task behind it.
    let (corrupt_start, corrupt_end) = table_range(2048);
    let mut corrupt = GcTask::new(1, 1, 1_000, 1024, None, vec![(corrupt_start, corrupt_end)]);
    corrupt.drop_ts = 1_000;
    let corrupt_key = gc_task_key(corrupt.tenant_id, corrupt.task_id);
    commit_mutation_li(
      &kv,
      vec![MutationEntry::put(&corrupt_key, &corrupt.encode()?)],
      &corrupt_key,
      budget,
      "internal_ddl",
    )
    .await?;
    let (start, end) = table_range(1024);
    let mut valid = GcTask::new(2, 1, 1_000, 1024, None, vec![(start, end)]);
    valid.drop_ts = 1_000;
    queue.persist(&kv, &valid, budget).await?;
    let coordinator = GcCoordinator::new(&codec, 0);
    let abort = abort_token();
    let safe = coordinator
      .advance(&cluster, 1_000, 600, budget, Some(&abort))
      .await?;
    assert_eq!(
      queue
        .drain(&coordinator, &kv, safe, drain_run(true, &abort))
        .await?,
      1
    );
    assert_eq!(cluster.destroy_li().len(), 1);
    assert!(
      queue.pending_li(&kv, budget).await?.is_empty(),
      "the rejected dead letter is removed from the live queue"
    );
    Ok(())
  })
}

/// Writes one live node lease with the requested watermark.
async fn put_node_lease(
  cluster: &MockCluster,
  node_id: u64,
  applied_schema_ver: u64,
  oldest_active_start_ts: u64,
) -> TestResult {
  let catalog = Catalog::new(backend(cluster)?)?;
  let lease = NodeLease {
    node_id: NodeId::new(node_id).ok_or("invalid node id")?,
    owner_id: LeaseOwnerId::new([node_id as u8; 16]),
    expire_ts_ms: u64::MAX,
    applied_schema_ver,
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

#[test]
fn gc_zero_idle_nodes_do_not_pin_the_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    put_node_lease(&cluster, 1, 1, 0).await?;
    put_node_lease(&cluster, 2, 1, 0).await?;
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let codec = cluster.codec("anydb")?;
    let coordinator = GcCoordinator::new(&codec, 0);
    let abort = abort_token();
    assert_eq!(
      queue
        .oldest_active_start_ts(&kv, TimeoutBudget::empty())
        .await?,
      None
    );
    let run = GcRun {
      policy: GcAdvance {
        lease_held: true,
        candidate: 0,
        ttl: 600,
      },
      budget: TimeoutBudget::empty(),
      abort: &abort,
    };
    queue
      .advance_and_drain(&coordinator, &cluster, &kv, run)
      .await?;
    let now_ms = tso_physical_ms(cluster.tso_one());
    assert_eq!(
      tso_physical_ms(queue.last_safe_point()),
      now_ms.saturating_sub(GC_LIFE_TIME_MS)
    );
    Ok(())
  })
}

#[test]
fn gc_oldest_active_ignores_idle_nodes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    put_node_lease(&cluster, 1, 1, 0).await?;
    put_node_lease(&cluster, 2, 1, 12_345).await?;
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let codec = cluster.codec("anydb")?;
    let coordinator = GcCoordinator::new(&codec, 0);
    let abort = abort_token();
    assert_eq!(
      queue
        .oldest_active_start_ts(&kv, TimeoutBudget::empty())
        .await?,
      Some(12_345)
    );
    let run = GcRun {
      policy: GcAdvance {
        lease_held: true,
        candidate: 0,
        ttl: 600,
      },
      budget: TimeoutBudget::empty(),
      abort: &abort,
    };
    queue
      .advance_and_drain(&coordinator, &cluster, &kv, run)
      .await?;
    assert_eq!(queue.last_safe_point(), 12_345);
    Ok(())
  })
}

#[test]
fn gc_advance_is_skipped_without_the_lease() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let codec = cluster.codec("anydb")?;
    let coordinator = GcCoordinator::new(&codec, 0);
    let abort = abort_token();
    let run = GcRun {
      policy: GcAdvance {
        lease_held: false,
        candidate: 0,
        ttl: 600,
      },
      budget: TimeoutBudget::empty(),
      abort: &abort,
    };
    assert_eq!(
      queue
        .advance_and_drain(&coordinator, &cluster, &kv, run)
        .await?,
      0
    );
    assert_eq!(queue.last_safe_point(), 0);
    let state = cluster.get_gc_state(codec.id().get()).await?;
    assert!(state.barrier_li.is_empty());
    Ok(())
  })
}

#[test]
fn cross_database_gc_tasks_do_not_collide() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let catalog = Catalog::new(backend(&cluster)?)?;
    let budget = TimeoutBudget::empty();
    let db2 = DatabaseId::new(DB_ID + 1);
    catalog
      .put_raw(&db_key(1, db2.get()), b"db", budget)
      .await?;
    catalog
      .put_raw(&schema_key(1, db2.get(), SCHEMA_ID), b"schema", budget)
      .await?;

    let meta_a = table_meta(1, 10, 2048, None);
    let mut meta_b = table_meta(1, 11, 2049, None);
    meta_b.db_id = db2;

    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta_a, budget).await?;
    executor.create_table(&meta_b, budget).await?;
    let out_a = executor.truncate_table(&meta_a, budget).await?;
    let out_b = executor.drop_table(&meta_b, budget).await?;

    assert!(out_a.gc_task_id.is_some());
    assert!(out_b.gc_task_id.is_some());
    assert_ne!(out_a.gc_task_id, out_b.gc_task_id);
    assert_eq!(executor.gc_pending_li(budget).await?.len(), 2);
    Ok(())
  })
}
