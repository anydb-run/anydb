//! r9k15: schema diff truncation follows the minimum applied version of live
//! nodes and never drops a version an in-flight node may still need.

use std::error::Error;

use anydb_base::{DatabaseId, LeaseOwnerId, NodeId, OrgId, SchemaId, TableId, TimeoutBudget};
use anydb_catalog::{
  Catalog, NodeLease, SchemaDiff, SchemaDiffKind, node_lease_key, schema_diff_key,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn catalog(cluster: &MockCluster) -> TestResult<Catalog<MockTiKvClient>> {
  Ok(Catalog::new(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  ))?)
}

fn lease(node: u64, applied_schema_ver: u64, expire_ts_ms: u64) -> TestResult<NodeLease> {
  Ok(NodeLease {
    node_id: NodeId::new(node).ok_or("invalid node id")?,
    owner_id: LeaseOwnerId::new([9; 16]),
    expire_ts_ms,
    applied_schema_ver,
    oldest_active_start_ts: 0,
  })
}

fn diff(org: u64, db: u64, version: u64) -> TestResult<(Vec<u8>, Vec<u8>)> {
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

#[test]
fn truncates_history_below_cluster_min_applied_version() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let mut pair_li = Vec::new();
    for version in 1..=5 {
      pair_li.push(diff(1, 2, version)?);
    }
    catalog.put_raw_li(&pair_li, budget).await?;
    // The expired node applied only version 1 and must not lower the watermark.
    for (node, applied, expire) in [(1, 3, u64::MAX), (2, 5, u64::MAX), (3, 1, 0)] {
      let lease = lease(node, applied, expire)?;
      catalog
        .put_raw(&node_lease_key(node), &lease.encode(), budget)
        .await?;
    }

    assert_eq!(catalog.schema_diff_watermark(budget).await?, Some(3));
    assert_eq!(catalog.truncate_schema_diff(budget).await?, 2);
    let remaining = catalog.list_schema_diff_li(budget).await?;
    assert_eq!(
      ver_li(&remaining),
      vec![3, 4, 5],
      "versions below the watermark are dropped; the in-flight watermark version stays"
    );
    Ok(())
  })
}

#[test]
fn no_live_node_or_zero_watermark_keeps_history() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let pair_li = vec![diff(1, 2, 1)?, diff(1, 2, 2)?];
    catalog.put_raw_li(&pair_li, budget).await?;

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
  })
}

#[test]
fn truncates_diff_history_across_bounded_pages() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let total = 520_u64;
    let mut pair_li = Vec::with_capacity(total as usize);
    for version in 1..=total {
      pair_li.push(diff(1, 2, version)?);
    }
    catalog.put_raw_li(&pair_li, budget).await?;
    let live = lease(1, total, u64::MAX)?;
    catalog
      .put_raw(&node_lease_key(1), &live.encode(), budget)
      .await?;

    assert_eq!(catalog.truncate_schema_diff(budget).await?, 519);
    assert_eq!(
      ver_li(&catalog.list_schema_diff_li(budget).await?),
      vec![total]
    );
    Ok(())
  })
}
