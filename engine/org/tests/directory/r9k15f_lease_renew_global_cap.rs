//! Renewal of a durable quota slice re-checks the current cluster cap.

use std::error;

use anydb_base::{EngineKind, LeaseOwnerId, NodeId, OrgId, TimeoutBudget};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{ConnLeaseScope, ConnLeaseStore, TiKvOrgStore};
use hio::MockRuntime;

use crate::support::{
  login::{auth_snapshot, lease_req},
  write_snapshot,
};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Builds one store over a shared mock cluster.
fn store_of(cluster: &MockCluster, codec: &KeyspaceCodec) -> TiKvOrgStore<MockTiKvClient> {
  TiKvOrgStore::new(MockTiKvClient::new(cluster.clone(), codec.clone()))
}

fn node(id: u64) -> NodeId {
  NodeId::new(id).expect("non-zero node id")
}

fn owner(tag: u8) -> LeaseOwnerId {
  LeaseOwnerId::new([tag; 16])
}

#[test]
fn r9k15f_renew_shrinks_slice_to_lowered_org_cap() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let first = store_of(&cluster, &codec);
    let second = store_of(&cluster, &codec);
    let scope = ConnLeaseScope::Org {
      org_id: OrgId::new(7),
    };
    let initial = auth_snapshot(4, 0, -1);
    write_snapshot(&client, None, &initial, TimeoutBudget::empty()).await?;

    let slice_a = first
      .reserve_slice(
        lease_req(scope, node(1), owner(1), 30_000, 4),
        TimeoutBudget::empty(),
      )
      .await?
      .expect("first half");
    let slice_b = second
      .reserve_slice(
        lease_req(scope, node(2), owner(2), 30_000, 4),
        TimeoutBudget::empty(),
      )
      .await?
      .expect("second half");
    assert_eq!(slice_a.granted, 2);
    assert_eq!(slice_b.granted, 2);

    // Lowering the org cap to three leaves room for only one of the two
    // slices to keep its old grant.
    let lowered = auth_snapshot(3, 0, -1);
    write_snapshot(&client, Some(&initial), &lowered, TimeoutBudget::empty()).await?;

    let renewed_a = first
      .renew_slice(&slice_a, 60_000, TimeoutBudget::empty())
      .await?;
    assert_eq!(renewed_a.granted, 1);
    assert!(renewed_a.expires_at_ms > slice_a.expires_at_ms);

    let renewed_b = second
      .renew_slice(&slice_b, 60_000, TimeoutBudget::empty())
      .await?;
    assert_eq!(renewed_b.granted, 2);
    assert_eq!(renewed_a.granted + renewed_b.granted, 3);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9k15f_renew_keeps_grant_when_cap_is_unchanged() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let first = store_of(&cluster, &codec);
    let second = store_of(&cluster, &codec);
    let scope = ConnLeaseScope::Engine {
      org_id: OrgId::new(7),
      engine: EngineKind::Pg,
    };
    let snapshot = auth_snapshot(0, 4, -1);
    write_snapshot(&client, None, &snapshot, TimeoutBudget::empty()).await?;

    let slice_a = first
      .reserve_slice(
        lease_req(scope, node(1), owner(1), 30_000, 4),
        TimeoutBudget::empty(),
      )
      .await?
      .expect("first half");
    let _slice_b = second
      .reserve_slice(
        lease_req(scope, node(2), owner(2), 30_000, 4),
        TimeoutBudget::empty(),
      )
      .await?
      .expect("second half");
    assert_eq!(slice_a.granted, 2);

    let renewed = first
      .renew_slice(&slice_a, 60_000, TimeoutBudget::empty())
      .await?;
    assert_eq!(renewed.granted, slice_a.granted);
    assert!(renewed.expires_at_ms > slice_a.expires_at_ms);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
