//! r9k15: concurrent DDL of two orgs publishes independent per-database schema
//! versions without contending on a cluster-global epoch key.

use anydb_base::{DatabaseId, OrgId, TableId, TimeoutBudget};
use anydb_catalog::{Catalog, schema_diff_key};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, load_table};
use hio::MockRuntime;

use super::common::{DB_ID, SCHEMA_ID, TestCluster, TestResult, backend, seed_parent, table_meta};

#[test]
fn concurrent_ddl_of_two_orgs_has_zero_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    seed_parent(&cluster, 2).await?;
    let executor_a = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let executor_b = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let catalog = Catalog::new(backend(&cluster)?)?;
    let budget = TimeoutBudget::empty();
    let meta_a = table_meta(1, 30, 4096);
    let meta_b = table_meta(2, 31, 4097);

    let (res_a, res_b) = hio::join(
      executor_a.create_table(&meta_a, budget),
      executor_b.create_table(&meta_b, budget),
    )
    .await;
    res_a?;
    res_b?;

    for (org, table_id) in [(1, 30), (2, 31)] {
      let ver = catalog
        .get_schema_ver(OrgId::new(org), DatabaseId::new(DB_ID), budget)
        .await?
        .ok_or("missing per-database schema version")?;
      assert_eq!(ver.version, 1);
      let diff = catalog
        .get_raw(&schema_diff_key(org, DB_ID, 1), budget)
        .await?
        .expect("schema diff entry must exist");
      assert!(!diff.is_empty());
      let loaded = load_table(&backend(&cluster)?, org, DB_ID, SCHEMA_ID, table_id, budget)
        .await?
        .expect("created table must exist");
      assert_eq!(loaded.table_id, TableId::new(table_id));
    }
    Ok(())
  }))
}
