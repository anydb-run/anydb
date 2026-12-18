//! Cluster-global schema epoch regressions: DDL of different orgs
//! continues one sequence, and the convergence wait compares the bare epoch.

use std::time::{Duration, Instant};

use anydb_base::{DatabaseId, LeaseOwnerId, NodeId, OrgId, TimeoutBudget, Tso};
use anydb_catalog::{
  Catalog, NodeLease, SchemaVer, node_lease_key, schema_epoch_key, schema_ver_key,
};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, SchemaEpoch};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::{MockRuntime, time::sleep};

use super::common::{DB_ID, TestResult, abort_token, backend, seed_parent, table_meta};

/// Reads and decodes one schema version row through the catalog.
async fn ver_row(
  catalog: &Catalog<MockTiKvClient>,
  key: &[u8],
  budget: TimeoutBudget,
) -> TestResult<SchemaVer> {
  let raw = catalog
    .get_raw(key, budget)
    .await?
    .ok_or("schema version row is missing")?;
  Ok(SchemaVer::decode(&raw)?)
}

#[test]
fn ddl_publishes_one_cluster_epoch_across_orgs() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    seed_parent(&cluster, 2).await?;
    let catalog = Catalog::new(backend(&cluster)?)?;
    let budget = TimeoutBudget::empty();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;

    executor
      .create_table(&table_meta(1, 4, 1024, None), budget)
      .await?;
    let epoch_a = ver_row(&catalog, &schema_epoch_key(), budget).await?;
    let ver_a = ver_row(&catalog, &schema_ver_key(1, DB_ID), budget).await?;
    assert_eq!(epoch_a.version, 1);
    assert_eq!(
      ver_a.version, epoch_a.version,
      "the per-database row mirrors the cluster epoch"
    );

    // A second org publishes through the same cluster row: its own version
    // row continues the global sequence instead of restarting at one, so the
    // two changes can never share an epoch number.
    executor
      .create_table(&table_meta(2, 5, 1025, None), budget)
      .await?;
    let epoch_b = ver_row(&catalog, &schema_epoch_key(), budget).await?;
    let ver_b = ver_row(&catalog, &schema_ver_key(2, DB_ID), budget).await?;
    assert!(
      epoch_b.version > epoch_a.version,
      "the cluster epoch must advance across orgs"
    );
    assert_eq!(
      ver_b.version, epoch_b.version,
      "the second database row mirrors the same cluster epoch"
    );
    Ok(())
  })
}

#[test]
fn barrier_compares_only_the_cluster_epoch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let node_id = NodeId::new(1).ok_or("invalid node id")?;
    let lagging = NodeLease {
      node_id,
      owner_id: LeaseOwnerId::new([9; 16]),
      expire_ts_ms: u64::MAX,
      applied_schema_ver: 4,
      oldest_active_start_ts: 0,
    };
    catalog
      .put_raw(
        &node_lease_key(1),
        &lagging.encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let abort = abort_token();
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);

    // The change was published for a foreign org and database; the org
    // and database fields are diagnostics and the wait compares the bare
    // cluster epoch with the reported watermark.
    let fence = SchemaEpoch {
      org_id: OrgId::new(7),
      db_id: DatabaseId::new(9),
      epoch: 5,
    };
    let barrier = executor.schema_barrier(fence, budget, &abort);
    let feed = async {
      sleep(Duration::from_millis(1)).await;
      let converged = NodeLease {
        applied_schema_ver: 5,
        ..lagging
      };
      executor.apply_node_lease_row(1, &converged, Tso::new(u64::MAX / 2))
    };
    let (barrier_result, applied) = hio::join(barrier, feed).await;
    barrier_result?;
    assert!(applied?, "the committed lease row must advance the watch");
    Ok(())
  })
}
