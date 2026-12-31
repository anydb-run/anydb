//! Cross-database GC task identity isolation.

use anydb_base::{DatabaseId, TimeoutBudget};
use anydb_catalog::{Catalog, db_key, schema_key};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor};
use hio::MockRuntime;

use super::common::{DB_ID, SCHEMA_ID, TestCluster, TestResult, backend, seed_parent, table_meta};

#[test]
fn cross_database_gc_tasks_do_not_collide() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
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

    let meta_a = table_meta(1, 10, 5120);
    let mut meta_b = table_meta(1, 11, 5121);
    meta_b.db_id = db2;

    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta_a, budget).await?;
    executor.create_table(&meta_b, budget).await?;
    let out_a = executor.truncate_table(&meta_a, budget).await?;
    let out_b = executor.drop_table(&meta_b, budget).await?;

    let task_a = out_a.gc_task_id.expect("truncate must emit gc_task_id");
    let task_b = out_b.gc_task_id.expect("drop must emit gc_task_id");
    assert_ne!(task_a, task_b);
    let pending = executor.gc_pending_li(budget).await?;
    assert_eq!(pending.len(), 2);
    assert!(pending.iter().any(|t| t.task_id == task_a));
    assert!(pending.iter().any(|t| t.task_id == task_b));
    Ok(())
  }))
}
