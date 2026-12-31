//! Per-database schema version shards: DDL of different orgs advances
//! independent sequences and the convergence wait compares the published
//! commit TSO with the node control-plane watermark.

use std::time::{Duration, Instant};

use anydb_base::{DatabaseId, LeaseOwnerId, NodeId, OrgId, TimeoutBudget, TimeoutKind, Tso};
use anydb_catalog::{Catalog, NodeLease, SchemaVer, node_lease_key, schema_ver_key};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, Error as DdlError, SchemaEpoch};
use hio::MockRuntime;
use hio_exec::sleep;

use super::common::{
  DB_ID, TestCluster, TestResult, TestStore, abort_token, backend, seed_parent, table_meta,
};

/// Reads and decodes one schema version row through the catalog.
async fn ver_row(
  catalog: &Catalog<TestStore>,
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
fn ddl_shards_schema_versions_by_org_and_database() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    seed_parent(&cluster, 2).await?;
    let catalog = Catalog::new(backend(&cluster)?)?;
    let budget = TimeoutBudget::empty();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;

    executor
      .create_table(&table_meta(1, 4, 4096), budget)
      .await?;
    let ver_a = ver_row(&catalog, &schema_ver_key(1, DB_ID), budget).await?;
    assert_eq!(ver_a.version, 1);

    // A second org publishes through its own version row instead of
    // contending on or advancing the first org's sequence.
    executor
      .create_table(&table_meta(2, 5, 4097), budget)
      .await?;
    let ver_b = ver_row(&catalog, &schema_ver_key(2, DB_ID), budget).await?;
    assert_eq!(ver_b.version, 1);

    // A follow-up DDL of org A only advances org A's database row.
    let mut third = table_meta(1, 6, 4098);
    third.name = "u".into();
    executor.create_table(&third, budget).await?;
    let ver_a2 = ver_row(&catalog, &schema_ver_key(1, DB_ID), budget).await?;
    assert_eq!(ver_a2.version, 2);
    let ver_b2 = ver_row(&catalog, &schema_ver_key(2, DB_ID), budget).await?;
    assert_eq!(ver_b2.version, 1);
    Ok(())
  }))
}

#[test]
fn barrier_compares_only_the_published_version() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let node_id = NodeId::new(1).ok_or("invalid node id")?;
    let lagging = NodeLease {
      node_id,
      owner_id: LeaseOwnerId::new([9; 16]),
      expire_ts_ms: u64::MAX,
      applied_control_ts: 4,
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

    // The published version names its org and database; the wait compares the
    // scalar version with the node watermark.
    let fence = SchemaEpoch {
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(2),
      epoch: 5,
    };
    let barrier = executor.schema_barrier(fence, budget, &abort);
    let feed = async {
      sleep(Duration::from_millis(1)).await;
      let converged = NodeLease {
        applied_control_ts: 5,
        ..lagging
      };
      executor.apply_node_lease_row(1, &converged, Tso::new(u64::MAX / 2))
    };
    let (barrier_result, applied) = hio::join(barrier, feed).await;
    barrier_result?;
    assert!(applied?, "the committed lease row must advance the watch");
    Ok(())
  }))
}

#[test]
fn barrier_waits_for_database_b_commit_ts_despite_high_version_database_a() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let budget = TimeoutBudget::empty();
    // Database A already reached version 10 from an old snapshot, while
    // database B's pending change commits at TSO 100.
    for (org, db, version, start_ts) in [(1, 1, 10, 10), (1, 2, 1, 40)] {
      let ver = SchemaVer {
        version,
        updated_ts_ms: start_ts,
      };
      catalog
        .put_raw(&schema_ver_key(org, db), &ver.encode(), budget)
        .await?;
    }
    let node_id = NodeId::new(2).ok_or("invalid node id")?;
    let lagging = NodeLease {
      node_id,
      owner_id: LeaseOwnerId::new([9; 16]),
      expire_ts_ms: u64::MAX,
      applied_control_ts: 50,
      oldest_active_start_ts: 0,
    };
    catalog
      .put_raw(&node_lease_key(2), &lagging.encode(), budget)
      .await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let abort = abort_token();
    let fence = SchemaEpoch {
      org_id: OrgId::new(1),
      db_id: DatabaseId::new(2),
      epoch: 100,
    };
    // Database A's version 10 is not a valid substitute for consuming B's
    // commit timestamp.
    let short = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(40)), None, None);
    let blocked = executor.schema_barrier(fence, short, &abort).await;
    assert!(
      matches!(blocked, Err(DdlError::Timeout(TimeoutKind::Statement))),
      "a high version of database A must never release database B's barrier, got {blocked:?}"
    );
    // Reporting the applied control timestamp releases it immediately.
    let converged = NodeLease {
      applied_control_ts: 100,
      ..lagging
    };
    assert!(executor.apply_node_lease_row(2, &converged, Tso::new(u64::MAX / 2))?);
    let wait = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
    executor.schema_barrier(fence, wait, &abort).await?;
    Ok(())
  }))
}
