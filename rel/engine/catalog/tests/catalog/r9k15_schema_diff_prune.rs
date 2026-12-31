//! r9k15/r10k5: schema diff truncation follows each database's own publish
//! snapshot versus the cluster control-plane watermark and never drops another
//! database's unconsumed history.

use std::error::Error;

use anydb_base::{DatabaseId, LeaseOwnerId, NodeId, OrgId, SchemaId, TableId, TimeoutBudget};
use anydb_catalog::{
  Catalog, NodeLease, SchemaDiff, SchemaDiffKind, SchemaVer, node_lease_key, schema_diff_key,
  schema_ver_key,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use hio::MockRuntime;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type RawPair = (Vec<u8>, Vec<u8>);

fn catalog(cluster: &MockKvCluster) -> TestResult<Catalog<ScopedMemKvStore>> {
  Ok(Catalog::new(cluster.scoped_by_name("anydb")?)?)
}

fn lease(node: u64, applied_control_ts: u64, expire_ts_ms: u64) -> TestResult<NodeLease> {
  Ok(NodeLease {
    node_id: NodeId::new(node).ok_or("invalid node id")?,
    owner_id: LeaseOwnerId::new([9; 16]),
    expire_ts_ms,
    applied_control_ts,
    oldest_active_start_ts: 0,
  })
}

fn diff(org: u64, db: u64, version: u64) -> TestResult<RawPair> {
  let diff = SchemaDiff {
    version,
    kind: SchemaDiffKind::Create,
    org_id: OrgId::new(org),
    db_id: DatabaseId::new(db),
    schema_id: SchemaId::new(3),
    old_schema_id: None,
    table_id: TableId::new(4),
    old_table_id: None,
    payload: Vec::new(),
  };
  Ok((schema_diff_key(org, db, version), diff.encode()?.to_vec()))
}

fn ver_li(catalog_diffs: &[SchemaDiff]) -> Vec<u64> {
  catalog_diffs.iter().map(|diff| diff.version).collect()
}

/// Seeds the latest per-database schema version and its publish snapshot TSO.
async fn seed_ver(
  catalog: &Catalog<ScopedMemKvStore>,
  org: u64,
  db: u64,
  version: u64,
  start_ts: u64,
) -> TestResult {
  let ver = SchemaVer {
    version,
    updated_ts_ms: start_ts,
  };
  catalog
    .put_raw(
      &schema_ver_key(org, db),
      &ver.encode(),
      TimeoutBudget::empty(),
    )
    .await?;
  Ok(())
}

#[test]
fn truncates_history_below_database_publish_bound() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let mut pair_li = Vec::new();
    for version in 1..=5 {
      pair_li.push(diff(1, 2, version)?);
    }
    catalog.put_raw_li(&pair_li, budget).await?;
    seed_ver(&catalog, 1, 2, 5, 30).await?;
    // The expired node must not lower the watermark.
    for (node, applied, expire) in [(1, 50, u64::MAX), (2, 90, u64::MAX), (3, 1, 0)] {
      let lease = lease(node, applied, expire)?;
      catalog
        .put_raw(&node_lease_key(node), &lease.encode(), budget)
        .await?;
    }

    assert_eq!(catalog.schema_diff_watermark(budget).await?, Some(50));
    assert_eq!(catalog.truncate_schema_diff(budget).await?, 4);
    let remaining = catalog.list_schema_diff_li(budget).await?;
    assert_eq!(
      ver_li(&remaining),
      vec![5],
      "versions below the latest publish are dropped; the latest version stays"
    );
    Ok(())
  }))
}

#[test]
fn no_live_node_or_zero_watermark_keeps_history() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let pair_li = vec![diff(1, 2, 1)?, diff(1, 2, 2)?];
    catalog.put_raw_li(&pair_li, budget).await?;
    seed_ver(&catalog, 1, 2, 2, 10).await?;

    assert_eq!(catalog.schema_diff_watermark(budget).await?, None);
    assert_eq!(catalog.truncate_schema_diff(budget).await?, 0);

    // An expired lease carries no in-flight node.
    let expired = lease(1, 99, 0)?;
    catalog
      .put_raw(&node_lease_key(1), &expired.encode(), budget)
      .await?;
    assert_eq!(catalog.schema_diff_watermark(budget).await?, None);
    assert_eq!(catalog.truncate_schema_diff(budget).await?, 0);

    // A live node at version 1 protects version 1 and newer.
    let live = lease(2, 1, u64::MAX)?;
    catalog
      .put_raw(&node_lease_key(2), &live.encode(), budget)
      .await?;
    assert_eq!(catalog.schema_diff_watermark(budget).await?, Some(1));
    assert_eq!(catalog.truncate_schema_diff(budget).await?, 0);
    assert_eq!(
      ver_li(&catalog.list_schema_diff_li(budget).await?),
      vec![1, 2]
    );
    Ok(())
  }))
}

#[test]
fn truncates_diff_history_across_bounded_pages() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let total = 520_u64;
    let mut pair_li = Vec::with_capacity(total as usize);
    for version in 1..=total {
      pair_li.push(diff(1, 2, version)?);
    }
    catalog.put_raw_li(&pair_li, budget).await?;
    seed_ver(&catalog, 1, 2, total, 10).await?;
    let live = lease(1, 100, u64::MAX)?;
    catalog
      .put_raw(&node_lease_key(1), &live.encode(), budget)
      .await?;

    assert_eq!(catalog.truncate_schema_diff(budget).await?, 519);
    assert_eq!(
      ver_li(&catalog.list_schema_diff_li(budget).await?),
      vec![total]
    );
    Ok(())
  }))
}

#[test]
fn high_version_database_prune_preserves_peer_database_history() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let mut pair_li = Vec::new();
    for version in 1..=10 {
      pair_li.push(diff(1, 1, version)?);
    }
    for version in 1..=5 {
      pair_li.push(diff(1, 2, version)?);
    }
    catalog.put_raw_li(&pair_li, budget).await?;
    // Database A has a high version from an old snapshot; database B has a
    // low version from a newer snapshot than the cluster watermark.
    seed_ver(&catalog, 1, 1, 10, 30).await?;
    seed_ver(&catalog, 1, 2, 5, 80).await?;
    let live = lease(1, 50, u64::MAX)?;
    catalog
      .put_raw(&node_lease_key(1), &live.encode(), budget)
      .await?;

    assert_eq!(catalog.truncate_schema_diff(budget).await?, 9);
    let remaining = catalog.list_schema_diff_li(budget).await?;
    let db_a: Vec<u64> = remaining
      .iter()
      .filter(|diff| diff.db_id.get() == 1)
      .map(|diff| diff.version)
      .collect();
    let db_b: Vec<u64> = remaining
      .iter()
      .filter(|diff| diff.db_id.get() == 2)
      .map(|diff| diff.version)
      .collect();
    assert_eq!(db_a, vec![10]);
    assert_eq!(
      db_b,
      vec![1, 2, 3, 4, 5],
      "database B history newer than the watermark must stay intact"
    );
    Ok(())
  }))
}
