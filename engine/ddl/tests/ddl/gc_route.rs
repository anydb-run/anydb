//! Cross-keyspace GC task routing tests.

use anydb_base::{EngineKind, KeyspaceSlot, TimeoutBudget};
use anydb_catalog::{commit_mutation_li, gc_task_key};
use anydb_ddl::{GcQueue, GcRoute, GcTarget, GcTask, table_range};
use anydb_kv::{GcBound, GcCoordinator, GcPd, MutationEntry};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

use super::common::{TestResult, abort_token, arm_gc_lease, backend, drain_run};

#[test]
fn routed_drain_follows_the_persisted_keyspace() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let sys_codec = cluster.codec("anydb")?;
    cluster.add_keyspace("anydb_pg");
    let pg_codec = cluster.codec("anydb_pg")?;
    let sys_kv = backend(&cluster)?;
    let pg_kv = MockTiKvClient::new(cluster.clone(), pg_codec.clone());
    let stamp = arm_gc_lease(&sys_kv, sys_codec.id().get()).await?;
    let ts = cluster.tso_one();
    let range = table_range(1024);
    let mut write_li = Vec::with_capacity(1_025);
    for offset in 0..1_025_u32 {
      let mut key = range.0.clone();
      key.extend_from_slice(&offset.to_be_bytes());
      write_li.push((pg_codec.pack_key(&key), Some(vec![1_u8])));
    }
    cluster.commit_write(write_li, ts, ts, 0);
    let mut task = GcTask::new(ts, 1, ts, 1024, None, vec![range.clone()]);
    task.drop_ts = ts;
    task.stamp_keyspace(&pg_codec, KeyspaceSlot::Engine(EngineKind::Pg));
    // Deliberately store the row in the control plane: routing must follow the
    // keyspace recorded in the task, not the backend that scanned it.
    let key = gc_task_key(task.keyspace_id, task.drop_ts, task.org_id, task.task_id);
    commit_mutation_li(
      &sys_kv,
      vec![MutationEntry::put(&key, &task.encode()?)],
      &key,
      TimeoutBudget::empty(),
      "test",
    )
    .await?;
    let mut queue = GcQueue::new();
    let target_li = vec![
      GcTarget::new(KeyspaceSlot::Sys, &sys_kv),
      GcTarget::new(KeyspaceSlot::Engine(EngineKind::Pg), &pg_kv),
    ];
    // The target keyspace owns its own safe point: the scan keyspace being
    // advanced to `ts` must not authorise destroying the pg range.
    cluster
      .advance_txn_safe_point(pg_codec.id().get(), ts)
      .await?;
    cluster.advance_gc_safe_point(pg_codec.id().get(), ts)?;
    let coordinator = GcCoordinator::new(&sys_codec, 0);
    let bound = GcBound {
      txn_safe_point: ts,
      gc_safe_point: ts,
    };
    let abort = abort_token();
    let done = queue
      .drain_routed(
        GcRoute {
          target_li: &target_li,
          pd: &cluster,
        },
        &coordinator,
        &sys_kv,
        bound,
        drain_run(stamp, &abort),
      )
      .await?;
    assert_eq!(done, 1);
    assert_eq!(
      cluster.destroy_li(),
      vec![(pg_codec.pack_key(&range.0), pg_codec.pack_key(&range.1))]
    );
    assert!(
      queue
        .pending_li(&sys_kv, TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    Ok(())
  })
}

#[test]
fn routed_drain_gates_each_task_on_its_own_keyspace_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let sys_codec = cluster.codec("anydb")?;
    cluster.add_keyspace("anydb_pg");
    let pg_codec = cluster.codec("anydb_pg")?;
    let sys_kv = backend(&cluster)?;
    let pg_kv = MockTiKvClient::new(cluster.clone(), pg_codec.clone());
    let stamp = arm_gc_lease(&sys_kv, sys_codec.id().get()).await?;
    let ts = cluster.tso_one();
    let range = table_range(1024);
    let mut write_li = Vec::with_capacity(1_025);
    for offset in 0..1_025_u32 {
      let mut key = range.0.clone();
      key.extend_from_slice(&offset.to_be_bytes());
      write_li.push((pg_codec.pack_key(&key), Some(vec![1_u8])));
    }
    cluster.commit_write(write_li, ts, ts, 0);
    let mut task = GcTask::new(2, 1, ts, 1024, None, vec![range.clone()]);
    task.drop_ts = ts;
    task.stamp_keyspace(&pg_codec, KeyspaceSlot::Engine(EngineKind::Pg));
    let key = gc_task_key(task.keyspace_id, task.drop_ts, task.org_id, task.task_id);
    commit_mutation_li(
      &sys_kv,
      vec![MutationEntry::put(&key, &task.encode()?)],
      &key,
      TimeoutBudget::empty(),
      "test",
    )
    .await?;
    // The scanning keyspace is far ahead, but the owning pg keyspace still
    // protects the drop with its own safe point.
    cluster
      .advance_txn_safe_point(pg_codec.id().get(), ts.saturating_sub(1))
      .await?;
    cluster.advance_gc_safe_point(pg_codec.id().get(), ts.saturating_sub(1))?;
    let target_li = vec![
      GcTarget::new(KeyspaceSlot::Sys, &sys_kv),
      GcTarget::new(KeyspaceSlot::Engine(EngineKind::Pg), &pg_kv),
    ];
    let coordinator = GcCoordinator::new(&sys_codec, 0);
    let bound = GcBound {
      txn_safe_point: ts + 1_000,
      gc_safe_point: ts + 1_000,
    };
    let abort = abort_token();
    let mut queue = GcQueue::new();
    let done = queue
      .drain_routed(
        GcRoute {
          target_li: &target_li,
          pd: &cluster,
        },
        &coordinator,
        &sys_kv,
        bound,
        drain_run(stamp, &abort),
      )
      .await?;
    assert_eq!(done, 0, "the pg keyspace safe point must gate the destroy");
    assert_eq!(
      queue
        .pending_li(&sys_kv, TimeoutBudget::empty())
        .await?
        .len(),
      1,
      "the protected task stays durable"
    );
    cluster
      .advance_txn_safe_point(pg_codec.id().get(), ts)
      .await?;
    cluster.advance_gc_safe_point(pg_codec.id().get(), ts)?;
    let done = queue
      .drain_routed(
        GcRoute {
          target_li: &target_li,
          pd: &cluster,
        },
        &coordinator,
        &sys_kv,
        bound,
        drain_run(stamp, &abort),
      )
      .await?;
    assert_eq!(done, 1);
    assert_eq!(cluster.destroy_li().len(), 1);
    assert!(
      queue
        .pending_li(&sys_kv, TimeoutBudget::empty())
        .await?
        .is_empty(),
      "a retired task row is deleted immediately"
    );
    Ok(())
  })
}
