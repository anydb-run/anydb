//! Durable `<prefix>_sys` loader and cross-node quota slices.

pub mod support;
use std::error;

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, LeaseOwnerId, NodeId, RoleId, RoleScope, TenantId,
  TimeoutBudget, TimeoutCeiling, Tso,
};
use anydb_catalog::{Catalog, NodeLease, commit_mutation_li, node_lease_key};
use anydb_kv::MutationEntry;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_tenant::{
  ConnLeaseScope, ConnLeaseSlice, ConnLeaseStore, EnabledEngineSet, EngineAllocation, Error,
  LeaseReq, PlatformRoleBinding, REQUEST_SOURCE, TenantLoader, TenantMeta, TenantRole,
  TenantSnapshot, TiKvTenantStore, conn_lease_key, worker_node_id,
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
      user_id: None,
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
    let client = MockTiKvClient::new(cluster, codec);
    let store = TiKvTenantStore::new(client.clone());
    let snap = snapshot();
    let commit = write_snapshot(&client, None, &snap, TimeoutBudget::empty()).await?;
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

#[test]
fn expired_host_lease_reclaims_every_worker_slice() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster.clone(), codec.clone()))?;
    let store = TiKvTenantStore::new(MockTiKvClient::new(cluster, codec));
    let scope = ConnLeaseScope::Engine {
      tenant_id: TenantId::new(7),
      engine: EngineKind::Pg,
    };
    let host_id = 5_u32;
    let dead_worker = worker_node_id(host_id, 0).expect("dead worker");
    let live_worker = worker_node_id(host_id, 1).expect("live worker");
    catalog
      .put_raw(
        &node_lease_key(u64::from(host_id)),
        &NodeLease {
          node_id: NodeId::new(u64::from(host_id)).expect("non-zero"),
          owner_id: LeaseOwnerId::new([5; 16]),
          expire_ts_ms: 0,
          applied_schema_ver: 0,
          oldest_active_start_ts: 0,
        }
        .encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    catalog
      .put_raw(
        &conn_lease_key(scope, dead_worker),
        &ConnLeaseSlice {
          scope,
          node_id: dead_worker,
          owner_id: LeaseOwnerId::new([4; 16]),
          granted: 2,
          expires_at_ms: u64::MAX,
        }
        .encode()?,
        TimeoutBudget::empty(),
      )
      .await?;

    // The host heartbeat is expired, so the crashed worker's slice must be
    // reclaimed even though its durable row has not reached its own TTL.
    let slice = store
      .reserve_slice(
        lease_req(scope, live_worker, LeaseOwnerId::new([6; 16]), 30_000, 2),
        TimeoutBudget::empty(),
      )
      .await?
      .expect("a dead worker's slice must not pin the whole scope");
    assert_eq!(slice.granted, 2);
    assert!(
      catalog
        .get_raw(&conn_lease_key(scope, dead_worker), TimeoutBudget::empty())
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn create_role_rejects_a_missing_parent_tenant() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvTenantStore::new(MockTiKvClient::new(cluster, codec));
    let mut role = snapshot().role_li[0].clone();
    role.tenant_id = TenantId::new(99);
    assert!(matches!(
      store.create_role(&role, TimeoutBudget::empty()).await,
      Err(Error::UnknownTenant)
    ));
    assert!(
      store
        .get_role(
          role.tenant_id,
          role.engine,
          role.role_id,
          TimeoutBudget::empty()
        )
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Two live hosts and a cluster full of unrelated nodes: reconciliation must
/// read only the leases of the hosts that own slices in this scope.
#[test]
fn lease_reconciliation_reads_only_slice_owner_leases() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = support::recording_client::RecordingClient::new(cluster, codec);
    let catalog = Catalog::new(client.clone())?;
    let store = TiKvTenantStore::new(client.clone());
    let scope = ConnLeaseScope::Engine {
      tenant_id: TenantId::new(7),
      engine: EngineKind::Pg,
    };
    for host in [5_u32, 6] {
      catalog
        .put_raw(
          &node_lease_key(u64::from(host)),
          &NodeLease {
            node_id: NodeId::new(u64::from(host)).expect("non-zero"),
            owner_id: LeaseOwnerId::new([5; 16]),
            expire_ts_ms: u64::MAX,
            applied_schema_ver: 0,
            oldest_active_start_ts: 0,
          }
          .encode(),
          TimeoutBudget::empty(),
        )
        .await?;
    }
    let peer_a = worker_node_id(5, 0).expect("peer a");
    let peer_b = worker_node_id(6, 0).expect("peer b");
    for (peer, owner) in [(peer_a, [4_u8; 16]), (peer_b, [8_u8; 16])] {
      catalog
        .put_raw(
          &conn_lease_key(scope, peer),
          &ConnLeaseSlice {
            scope,
            node_id: peer,
            owner_id: LeaseOwnerId::new(owner),
            granted: 2,
            expires_at_ms: u64::MAX,
          }
          .encode()?,
          TimeoutBudget::empty(),
        )
        .await?;
    }

    // Ten thousand live nodes in the cluster must not be scanned.
    const UNRELATED: usize = 10_000;
    let mut mutation_li = Vec::with_capacity(UNRELATED);
    for offset in 0..UNRELATED {
      let node_id = 100_000 + offset as u64;
      let lease = NodeLease {
        node_id: NodeId::new(node_id).expect("non-zero"),
        owner_id: LeaseOwnerId::new([1; 16]),
        expire_ts_ms: u64::MAX,
        applied_schema_ver: 0,
        oldest_active_start_ts: 0,
      };
      mutation_li.push(
        MutationEntry::put(&node_lease_key(node_id), &lease.encode())
          .with_assertion(Assertion::NotExist),
      );
    }
    let primary = node_lease_key(100_000);
    commit_mutation_li(
      &client,
      mutation_li,
      &primary,
      TimeoutBudget::empty(),
      REQUEST_SOURCE,
    )
    .await?;

    let worker = worker_node_id(5, 1).expect("worker");
    client.reset_lease_read_cnt();
    let slice = store
      .reserve_slice(
        lease_req(scope, worker, LeaseOwnerId::new([9; 16]), 30_000, 10),
        TimeoutBudget::empty(),
      )
      .await?
      .expect("capacity");
    assert_eq!(slice.granted, 2);
    // Two peer slices contribute their host and their raw identifier, so four
    // point reads in one batch replace the former whole-cluster node scan.
    assert_eq!(
      client.node_lease_read_cnt(),
      4,
      "reservation must read only the two owners' leases"
    );
    assert_eq!(
      client.node_lease_batch_cnt(),
      1,
      "owner leases must be read in one bounded batch"
    );
    assert_eq!(client.lease_round_cnt(), 1, "no conflict was injected");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// The diagnostic counters must not weaken the store's threading contract.
#[test]
fn tenant_store_stays_send_and_sync() {
  fn assert_send_sync<T: Send + Sync>() {}
  assert_send_sync::<TiKvTenantStore<support::sync_client::SyncClient>>();
}

/// An empty scope has no owner to reconcile, so it must not touch the node
/// lease table at all.
#[test]
fn empty_scope_reservation_reads_no_node_leases() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = support::recording_client::RecordingClient::new(cluster, codec);
    let catalog = Catalog::new(client.clone())?;
    let store = TiKvTenantStore::new(client.clone());
    let scope = ConnLeaseScope::Engine {
      tenant_id: TenantId::new(7),
      engine: EngineKind::Pg,
    };
    for node_id in [5_u64, 6, 7] {
      catalog
        .put_raw(
          &node_lease_key(node_id),
          &NodeLease {
            node_id: NodeId::new(node_id).expect("non-zero"),
            owner_id: LeaseOwnerId::new([5; 16]),
            expire_ts_ms: u64::MAX,
            applied_schema_ver: 0,
            oldest_active_start_ts: 0,
          }
          .encode(),
          TimeoutBudget::empty(),
        )
        .await?;
    }

    let worker = worker_node_id(5, 0).expect("worker");
    client.reset_lease_read_cnt();
    let slice = store
      .reserve_slice(
        lease_req(scope, worker, LeaseOwnerId::new([9; 16]), 30_000, 10),
        TimeoutBudget::empty(),
      )
      .await?
      .expect("capacity");
    assert_eq!(slice.granted, 2);
    assert_eq!(client.node_lease_read_cnt(), 0);
    assert_eq!(client.node_lease_batch_cnt(), 0);
    assert_eq!(client.lease_round_cnt(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn explicit_user_binding_survives_reload_but_not_login_recreation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let store = TiKvTenantStore::new(client.clone());
    let snap = snapshot();
    let tenant = snap.meta.tenant_id;
    let budget = TimeoutBudget::empty();
    write_snapshot(&client, None, &snap, budget).await?;
    let mut vk = snap.role_li[0].clone();
    vk.engine = EngineKind::Valkey;
    vk.credential = AuthCredential::ValkeySha256([5; 32]);
    store.create_role(&vk, budget).await?;
    let pg_login = (EngineKind::Pg, vk.role_id);
    let vk_login = (EngineKind::Valkey, vk.role_id);
    let (owner, commit) = store.bind_user(tenant, pg_login, None, budget).await?;
    assert!(commit.is_some());
    assert_eq!(
      store.bind_user(tenant, pg_login, None, budget).await?,
      (owner, None)
    );
    let reload = |engine| store.load_identity("acme", engine, "app", budget);
    assert_eq!(
      reload(EngineKind::Valkey).await?.unwrap().role_li[0].user_id,
      None
    );
    let (linked, commit) = store
      .bind_user(tenant, vk_login, Some(pg_login), budget)
      .await?;
    assert!(commit.is_some());
    assert_eq!(linked, owner);
    for engine in [EngineKind::Pg, EngineKind::Valkey] {
      assert_eq!(
        reload(engine).await?.unwrap().role_li[0].user_id,
        Some(owner)
      );
    }
    assert!(store.alter_role(&vk, budget).await.is_err());
    assert!(
      store
        .bind_user(TenantId::new(8), vk_login, Some(pg_login), budget)
        .await
        .is_err()
    );
    store
      .drop_role(tenant, vk.engine, vk.role_id, budget)
      .await?;
    store.create_role(&vk, budget).await?;
    let (next, _) = store.bind_user(tenant, vk_login, None, budget).await?;
    assert_ne!(owner, next);
    assert!(
      store
        .bind_user(tenant, vk_login, Some(pg_login), budget)
        .await
        .is_err()
    );
    assert_eq!(
      reload(EngineKind::Valkey).await?.unwrap().role_li[0].user_id,
      Some(next)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
