//! Regression test for `r36b22`: `TiKvOrgStore::reserve_slice` must treat
//! `min_granted` as the target absolute floor and `max_granted` as the
//! per-round increment, never doubling the slice when `NodeLeaseHub` passes
//! `total_allocated + need`.

use std::error;

use anydb_base::{LeaseOwnerId, NodeId, OrgId, TimeoutBudget};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{ConnLeaseScope, ConnLeaseStore, LeaseReq, TiKvOrgStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn r36b22_reserve_slice_adds_max_granted_increment_not_min_floor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client_a = MockTiKvClient::new(cluster.clone(), codec.clone());
    let client_b = MockTiKvClient::new(cluster.clone(), codec);
    let store_a = TiKvOrgStore::new(client_a);
    let store_b = TiKvOrgStore::new(client_b);
    let scope = ConnLeaseScope::Org {
      org_id: OrgId::new(11),
    };
    let node_a = NodeId::new(1).ok_or("node id 1")?;
    let node_b = NodeId::new(2).ok_or("node id 2")?;
    let owner_a = LeaseOwnerId::new([1_u8; 16]);
    let owner_b = LeaseOwnerId::new([2_u8; 16]);
    let budget = TimeoutBudget::empty();

    let first = store_a
      .reserve_slice(
        LeaseReq {
          scope,
          node_id: node_a,
          owner_id: owner_a,
          min_granted: 1,
          max_granted: 256,
          ttl_ms: 30_000,
          global_cap: 1_000,
        },
        budget,
      )
      .await?
      .ok_or("initial slice")?;
    assert_eq!(first.granted, 256);

    // Simulates `NodeLeaseHub::reserve` passing cumulative `min_granted = 256 + 1`
    // and increment `max_granted = 16`.
    let grown = store_a
      .reserve_slice(
        LeaseReq {
          scope,
          node_id: node_a,
          owner_id: owner_a,
          min_granted: 257,
          max_granted: 16,
          ttl_ms: 30_000,
          global_cap: 1_000,
        },
        budget,
      )
      .await?
      .ok_or("grown slice")?;
    assert_eq!(grown.granted, 272);

    let peer = store_b
      .reserve_slice(
        LeaseReq {
          scope,
          node_id: node_b,
          owner_id: owner_b,
          min_granted: 1,
          max_granted: 100,
          ttl_ms: 30_000,
          global_cap: 1_000,
        },
        budget,
      )
      .await?
      .ok_or("peer slice")?;
    assert_eq!(peer.granted, 100);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
