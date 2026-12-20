//! Monotonic `applied_control_ts` renewal test for `NodeLease` (r15k1).

use std::error;

use anydb_base::{LeaseOwnerId, NodeId, TimeoutBudget, tso_physical_ms};
use anydb_catalog::{Catalog, NodeLease};
use anydb_kv::KvClient;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const LEASE_TTL_MS: u64 = 30_000;

#[test]
fn node_lease_renew_keeps_applied_control_ts_monotonic() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster, codec);
    let catalog = Catalog::new(client.clone())?;
    let node_id = NodeId::new(42).ok_or("invalid node id")?;
    let owner_id = LeaseOwnerId::generate()?;
    let budget = TimeoutBudget::empty();

    let initial = NodeLease {
      node_id,
      owner_id,
      expire_ts_ms: 0,
      applied_control_ts: 500,
      oldest_active_start_ts: 120,
    };
    let acquired = catalog
      .acquire_node_lease(initial, LEASE_TTL_MS, budget)
      .await?
      .ok_or("expected initial node lease acquisition")?;
    assert_eq!(acquired.applied_control_ts, 500);
    assert_eq!(acquired.oldest_active_start_ts, 120);

    // A stale renewal template carrying a lower `applied_control_ts` must not
    // roll back the durable watermark, while still updating `oldest_active_start_ts`.
    let stale = NodeLease {
      node_id,
      owner_id,
      expire_ts_ms: 0,
      applied_control_ts: 250,
      oldest_active_start_ts: 100,
    };
    let renewed = catalog
      .renew_node_lease(stale, LEASE_TTL_MS, budget)
      .await?
      .ok_or("expected stale node lease renewal to succeed")?;
    assert_eq!(renewed.applied_control_ts, 500);
    assert_eq!(renewed.oldest_active_start_ts, 100);

    // Advancing `applied_control_ts` moves the watermark forward as expected.
    let advanced = NodeLease {
      node_id,
      owner_id,
      expire_ts_ms: 0,
      applied_control_ts: 700,
      oldest_active_start_ts: 0,
    };
    let renewed_next = catalog
      .renew_node_lease(advanced, LEASE_TTL_MS, budget)
      .await?
      .ok_or("expected advancing node lease renewal to succeed")?;
    assert_eq!(renewed_next.applied_control_ts, 700);
    assert_eq!(renewed_next.oldest_active_start_ts, 0);

    let now_ms = tso_physical_ms(client.tso().await?);
    let stored = catalog
      .get_node_lease(node_id.get(), budget)
      .await?
      .ok_or("expected stored node lease")?;
    assert!(stored.is_live(now_ms));
    assert_eq!(stored.applied_control_ts, 700);
    assert_eq!(stored.oldest_active_start_ts, 0);
    Ok(())
  })
}
