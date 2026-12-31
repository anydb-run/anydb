//! Cross-keyspace GC task routing tests.

use anydb_base::TimeoutBudget;
use anydb_catalog::{CatalogMutation, commit_mutation_li, gc_task_key};
use anydb_ddl::{GcBound, GcQueue, GcRoute, GcTarget, GcTask, table_range};
use anydb_spi_type::{EngineId, KeyspaceSlot};
use hio::MockRuntime;

use super::common::{TestCluster, TestResult, abort_token, arm_gc_lease, backend, drain_run};

#[test]
fn routed_drain_follows_the_persisted_keyspace() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let sys_codec = cluster.codec("anydb")?;
    let pg_codec = cluster.add_keyspace("anydb_pg")?;
    let sys_kv = backend(&cluster)?;
    let pg_kv = cluster.scoped(pg_codec.clone());
    let stamp = arm_gc_lease(&sys_kv, sys_codec.id().get()).await?;
    let range = table_range(4096);
    let mut write_li = Vec::with_capacity(1_025);
    for offset in 0..1_025_u32 {
      let mut key = range.0.clone();
      key.extend_from_slice(&offset.to_be_bytes());
      write_li.push((pg_codec.pack_key(&key), Some(vec![1_u8])));
    }
    cluster.commit_write(write_li).await?;
    let ts = cluster.tso_one().await?;
    let mut task = GcTask::new(ts, 1, ts, 4096, vec![range.clone()]);
    task.drop_ts = ts;
    task.stamp_keyspace(&pg_codec, KeyspaceSlot::Engine(EngineId::PG));
    // Deliberately store the row in the control plane: routing must follow the
    // keyspace recorded in the task, not the backend that scanned it.
    let key = gc_task_key(task.keyspace_id, task.drop_ts, task.org_id, task.task_id);
    commit_mutation_li(
      &sys_kv,
      vec![CatalogMutation::put(&key, &task.encode()?)],
      TimeoutBudget::empty(),
    )
    .await?;
    let mut queue = GcQueue::new();
    let target_li = vec![
      GcTarget::new(KeyspaceSlot::Sys, sys_codec.clone(), &sys_kv),
      GcTarget::new(KeyspaceSlot::Engine(EngineId::PG), pg_codec.clone(), &pg_kv),
    ];
    // The target keyspace owns its own safe point: the scan keyspace being
    // advanced to `ts` must not authorise destroying the pg range.
    cluster.advance_txn_safe_point_sync(pg_codec.id().get(), ts)?;
    cluster.advance_gc_safe_point_sync(pg_codec.id().get(), ts)?;
    let bound = GcBound {
      txn_safe_point: ts,
      gc_safe_point: ts,
    };
    let abort = abort_token();
    let done = queue
      .drain_routed(
        GcRoute {
          target_li: &target_li,
          safe_point: &cluster,
        },
        &sys_codec,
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
  }))
}

#[test]
fn routed_drain_gates_each_task_on_its_own_keyspace_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let sys_codec = cluster.codec("anydb")?;
    let pg_codec = cluster.add_keyspace("anydb_pg")?;
    let sys_kv = backend(&cluster)?;
    let pg_kv = cluster.scoped(pg_codec.clone());
    let stamp = arm_gc_lease(&sys_kv, sys_codec.id().get()).await?;
    let range = table_range(4096);
    let mut write_li = Vec::with_capacity(1_025);
    for offset in 0..1_025_u32 {
      let mut key = range.0.clone();
      key.extend_from_slice(&offset.to_be_bytes());
      write_li.push((pg_codec.pack_key(&key), Some(vec![1_u8])));
    }
    cluster.commit_write(write_li).await?;
    let ts = cluster.tso_one().await?;
    let mut task = GcTask::new(2, 1, ts, 4096, vec![range.clone()]);
    task.drop_ts = ts;
    task.stamp_keyspace(&pg_codec, KeyspaceSlot::Engine(EngineId::PG));
    let key = gc_task_key(task.keyspace_id, task.drop_ts, task.org_id, task.task_id);
    commit_mutation_li(
      &sys_kv,
      vec![CatalogMutation::put(&key, &task.encode()?)],
      TimeoutBudget::empty(),
    )
    .await?;
    // The scanning keyspace is far ahead, but the owning pg keyspace still
    // protects the drop with its own safe point.
    cluster.advance_txn_safe_point_sync(pg_codec.id().get(), ts.saturating_sub(1))?;
    cluster.advance_gc_safe_point_sync(pg_codec.id().get(), ts.saturating_sub(1))?;
    let target_li = vec![
      GcTarget::new(KeyspaceSlot::Sys, sys_codec.clone(), &sys_kv),
      GcTarget::new(KeyspaceSlot::Engine(EngineId::PG), pg_codec.clone(), &pg_kv),
    ];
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
          safe_point: &cluster,
        },
        &sys_codec,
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
    cluster.advance_txn_safe_point_sync(pg_codec.id().get(), ts)?;
    cluster.advance_gc_safe_point_sync(pg_codec.id().get(), ts)?;
    let done = queue
      .drain_routed(
        GcRoute {
          target_li: &target_li,
          safe_point: &cluster,
        },
        &sys_codec,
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
  }))
}
