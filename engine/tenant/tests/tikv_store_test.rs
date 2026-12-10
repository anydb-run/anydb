//! Durable `<prefix>_sys` loader and cross-node quota slices.

pub mod support;
use std::error;

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, LeaseOwnerId, NodeId, RoleId, RoleScope, TenantId,
  TimeoutBudget, TimeoutCeiling, Tso,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_tenant::{
  ConnLeaseScope, ConnLeaseStore, EnabledEngineSet, EngineAllocation, Error, LeaseReq,
  PlatformRoleBinding, TenantLoader, TenantMeta, TenantRole, TenantSnapshot, TiKvTenantStore,
};
use hio::MockRuntime;
use support::*;

type TestResult = Result<(), Box<dyn error::Error>>;

fn snapshot() -> TenantSnapshot {
  let tenant_id = TenantId::new(7);
  TenantSnapshot {
    meta: TenantMeta {
      tenant_id,
      name: "acme".into(),
      timeout_ceiling: TimeoutCeiling::strict_multi_tenant(),
      max_conn: 32,
      require_tls: false,
      enabled_engine_set: EnabledEngineSet::ALL,
    },
    commit_ts: Tso::new(1),
    allocation_li: EngineKind::ALL
      .into_iter()
      .map(|engine| EngineAllocation::new(tenant_id, engine, engine as u32 + 1, 16))
      .collect(),
    role_li: vec![TenantRole {
      tenant_id,
      role_id: RoleId::new(3),
      engine: EngineKind::Pg,
      pg_oid: 0,
      allowed_db_id: None,
      can_create_db: false,
      can_create_role: false,
      name: "app".into(),
      credential: AuthCredential::ScramSha256(b"verifier".to_vec()),
      scope: RoleScope::TenantAdmin,
      can_login: true,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: 8,
      valid_until_us: Some(1_700_000_000_000_000),
      timeout_ceiling: TimeoutCeiling::default(),
    }],
    acl_li: Vec::new(),
    binding_li: vec![PlatformRoleBinding {
      tenant_id,
      engine: EngineKind::Pg,
      role_id: RoleId::new(3),
      scope: RoleScope::ClusterSuperuser,
      enabled: true,
    }],
  }
}

fn lease_req(
  scope: ConnLeaseScope,
  node_id: NodeId,
  owner_id: LeaseOwnerId,
  ttl_ms: u64,
  global_cap: u32,
) -> LeaseReq {
  LeaseReq {
    scope,
    node_id,
    owner_id,
    min_granted: 1,
    max_granted: 2,
    ttl_ms,
    global_cap,
  }
}

#[test]
fn durable_snapshot_round_trip_by_name_and_id() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvTenantStore::new(MockTiKvClient::new(cluster, codec));
    let snap = snapshot();
    let commit = store.put_snapshot(&snap, TimeoutBudget::empty()).await?;
    assert!(commit.get() > 0);

    let by_name = store
      .load_by_name("acme", TimeoutBudget::empty())
      .await?
      .expect("tenant must exist");
    assert_eq!(by_name.meta, snap.meta);
    assert_eq!(by_name.allocation_li, snap.allocation_li);
    assert_eq!(by_name.role_li, snap.role_li);
    assert_eq!(by_name.binding_li, snap.binding_li);
    assert!(by_name.commit_ts >= commit);

    let by_id = store
      .load_by_id(TenantId::new(7), TimeoutBudget::empty())
      .await?
      .expect("tenant must exist");
    assert_eq!(by_id.meta, snap.meta);

    assert!(
      store
        .load_by_name("missing", TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert!(
      store
        .load_by_id(TenantId::new(8), TimeoutBudget::empty())
        .await?
        .is_none()
    );

    store
      .delete_tenant(TenantId::new(7), TimeoutBudget::empty())
      .await?;
    assert!(
      store
        .load_by_id(TenantId::new(7), TimeoutBudget::empty())
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn a_second_node_cannot_oversell_one_scope() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let first = TiKvTenantStore::new(MockTiKvClient::new(cluster.clone(), codec.clone()));
    let second = TiKvTenantStore::new(MockTiKvClient::new(cluster.clone(), codec.clone()));
    let third = TiKvTenantStore::new(MockTiKvClient::new(cluster, codec));
    let scope = ConnLeaseScope::Tenant {
      tenant_id: TenantId::new(7),
    };
    let node_a = NodeId::new(1).expect("non-zero");
    let node_b = NodeId::new(2).expect("non-zero");
    let node_c = NodeId::new(3).expect("non-zero");
    let owner_a = LeaseOwnerId::new([1; 16]);
    let owner_b = LeaseOwnerId::new([2; 16]);
    let owner_c = LeaseOwnerId::new([3; 16]);
    assert_eq!(first.now_ms().await?, 1_000_000);

    let slice_a = first
      .reserve_slice(
        lease_req(scope, node_a, owner_a, 30_000, 4),
        TimeoutBudget::empty(),
      )
      .await?
      .expect("half of the cap must be available");
    assert_eq!(slice_a.granted, 2);
    let slice_b = second
      .reserve_slice(
        lease_req(scope, node_b, owner_b, 30_000, 4),
        TimeoutBudget::empty(),
      )
      .await?
      .expect("the second half must be available");
    assert_eq!(slice_b.granted, 2);
    assert!(
      third
        .reserve_slice(
          lease_req(scope, node_c, owner_c, 30_000, 4),
          TimeoutBudget::empty(),
        )
        .await?
        .is_none()
    );

    second
      .release_slice(&slice_b, TimeoutBudget::empty())
      .await?;
    let slice_c = third
      .reserve_slice(
        lease_req(scope, node_c, owner_c, 30_000, 4),
        TimeoutBudget::empty(),
      )
      .await?
      .expect("released capacity must be reusable");
    assert_eq!(slice_c.granted, 2);

    let renewed = first
      .renew_slice(&slice_a, 60_000, TimeoutBudget::empty())
      .await?;
    assert!(renewed.expires_at_ms >= slice_a.expires_at_ms);

    let mut stolen = slice_a;
    stolen.owner_id = LeaseOwnerId::new([9; 16]);
    assert!(matches!(
      first
        .renew_slice(&stolen, 60_000, TimeoutBudget::empty())
        .await,
      Err(Error::LeaseLost)
    ));
    assert!(matches!(
      first
        .reserve_slice(
          lease_req(scope, node_a, owner_a, 0, 4),
          TimeoutBudget::empty(),
        )
        .await,
      Err(Error::InvalidLeaseTtl)
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn local_lease_store_honors_expiry_and_owner_fencing() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let store = LocalLeaseStore::new();
    store.set_now_ms(100);
    assert_eq!(store.now_ms().await?, 100);
    let scope = ConnLeaseScope::Database {
      tenant_id: TenantId::new(7),
      engine: EngineKind::Pg,
      db_id: DatabaseId::new(9),
    };
    let node_a = NodeId::new(1).expect("non-zero");
    let owner_a = LeaseOwnerId::new([1; 16]);
    let first = store
      .reserve_slice(
        lease_req(scope, node_a, owner_a, 10, 2),
        TimeoutBudget::empty(),
      )
      .await?
      .expect("the whole cap must be available");
    assert_eq!(first.granted, 2);
    assert_eq!(first.expires_at_ms, 110);

    let renewed = store
      .renew_slice(&first, 20, TimeoutBudget::empty())
      .await?;
    assert_eq!(renewed.expires_at_ms, 120);

    let mut stolen = renewed;
    stolen.owner_id = LeaseOwnerId::new([2; 16]);
    assert!(matches!(
      store.renew_slice(&stolen, 20, TimeoutBudget::empty()).await,
      Err(Error::LeaseLost)
    ));

    // Another node cannot reserve while the live slice holds the whole cap.
    let node_b = NodeId::new(2).expect("non-zero");
    assert!(
      store
        .reserve_slice(
          lease_req(scope, node_b, LeaseOwnerId::new([2; 16]), 10, 2),
          TimeoutBudget::empty(),
        )
        .await?
        .is_none()
    );

    // Once the slice expires the sweep reclaims it and the cap is reusable.
    store.set_now_ms(120);
    assert_eq!(
      store
        .sweep_expired_slice(scope, TimeoutBudget::empty())
        .await?,
      1
    );
    let second = store
      .reserve_slice(
        lease_req(scope, node_b, LeaseOwnerId::new([2; 16]), 10, 2),
        TimeoutBudget::empty(),
      )
      .await?
      .expect("the expired slice must release its capacity");
    assert_eq!(second.granted, 2);

    let mut stale = second;
    stale.owner_id = LeaseOwnerId::new([9; 16]);
    assert!(matches!(
      store.release_slice(&stale, TimeoutBudget::empty()).await,
      Err(Error::LeaseLost)
    ));
    store.release_slice(&second, TimeoutBudget::empty()).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn stale_slice_release_cannot_delete_a_renewed_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvTenantStore::new(MockTiKvClient::new(cluster, codec));
    let scope = ConnLeaseScope::Tenant {
      tenant_id: TenantId::new(7),
    };
    let node_id = NodeId::new(1).expect("non-zero");
    let old = store
      .reserve_slice(
        lease_req(scope, node_id, LeaseOwnerId::new([1; 16]), 30_000, 4),
        TimeoutBudget::empty(),
      )
      .await?
      .expect("first slice");
    let renewed = store
      .renew_slice(&old, 60_000, TimeoutBudget::empty())
      .await?;
    assert!(matches!(
      store.release_slice(&old, TimeoutBudget::empty()).await,
      Err(Error::LeaseLost)
    ));
    let kept = store
      .renew_slice(&renewed, 60_000, TimeoutBudget::empty())
      .await?;
    assert_eq!(kept.granted, renewed.granted);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn stale_slice_release_cannot_delete_a_refenced_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let first = TiKvTenantStore::new(MockTiKvClient::new(cluster.clone(), codec.clone()));
    let second = TiKvTenantStore::new(MockTiKvClient::new(cluster, codec));
    let scope = ConnLeaseScope::Tenant {
      tenant_id: TenantId::new(7),
    };
    let node_id = NodeId::new(1).expect("non-zero");
    let old = first
      .reserve_slice(
        lease_req(scope, node_id, LeaseOwnerId::new([1; 16]), 30_000, 4),
        TimeoutBudget::empty(),
      )
      .await?
      .expect("first slice");
    let fenced = second
      .reserve_slice(
        lease_req(scope, node_id, LeaseOwnerId::new([2; 16]), 30_000, 4),
        TimeoutBudget::empty(),
      )
      .await?
      .expect("a fresh incarnation takes the slice over");
    assert_ne!(fenced.owner_id, old.owner_id);
    assert!(matches!(
      first.release_slice(&old, TimeoutBudget::empty()).await,
      Err(Error::LeaseLost)
    ));
    let kept = second
      .renew_slice(&fenced, 60_000, TimeoutBudget::empty())
      .await?;
    assert_eq!(kept.owner_id, fenced.owner_id);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
