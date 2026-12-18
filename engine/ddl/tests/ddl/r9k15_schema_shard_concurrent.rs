//! r9k15: concurrent DDL of two orgs publishes independent per-database schema
//! versions without contending on a cluster-global epoch key.

use anydb_catalog::{Catalog, schema_diff_key, schema_epoch_key, schema_ver_key};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, load_table};
use anydb_kv_mock::MockCluster;
use hio::MockRuntime;

use anydb_base::TimeoutBudget;

use super::common::{
  DB_ID, SCHEMA_ID, TestResult, backend, seed_parent, table_meta,
};

#[test]
fn concurrent_ddl_of_two_orgs_has_zero_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    seed_parent(&cluster, 2).await?;
    let executor_a = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let executor_b = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let catalog = Catalog::new(backend(&cluster)?)?;
    let budget = TimeoutBudget::empty();
    let meta_a = table_meta(1, 30, 4096, None);
    let meta_b = table_meta(2, 31, 4097, None);

    let (res_a, res_b) = hio::join(
      executor_a.create_table(&meta_a, budget),
      executor_b.create_table(&meta_b, budget),
    )
    .await;
    res_a?;
    res_b?;

    for (org, table_id) in [(1, 30), (2, 31)] {
      let ver = catalog
        .get_schema_ver(
          anydb_base::OrgId::new(org),
          anydb_base::DatabaseId::new(DB_ID),
          budget,
        )
        .await?
        .ok_or("missing per-database schema version")?;
      assert_eq!(ver.version, 1);
      assert!(
        catalog
          .get_raw(&schema_diff_key(org, DB_ID, 1), budget)
          .await?
          .is_some()
      );
      assert!(
        load_table(
          &backend(&cluster)?,
          org,
          DB_ID,
          SCHEMA_ID,
          table_id,
          budget,
        )
        .await?
        .is_some()
      );
    }
    assert_eq!(
      catalog
        .get_raw(&schema_ver_key(1, DB_ID), budget)
        .await?
        .ok_or("missing version row")?
        .len(),
      16
    );
    assert!(
      catalog
        .get_raw(&schema_epoch_key(), budget)
        .await?
        .is_none(),
      "concurrent DDL must not create a global epoch row"
    );
    Ok(())
  })
}
