//! Atomic snapshot replacement, expired-slice sweeping and heartbeat renewal.

//!
//! The durable mock backend exercises the same transaction kernel as a real
//! TiKV cluster, so the rename, delete and unique-index assertions below run
//! through the production prewrite path.

pub mod support;
use std::{error, rc::Rc};

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, LeaseOwnerId, NodeId, RoleId, RoleScope, TenantId,
  TimeoutBudget, TimeoutCeiling, Tso,
};
use anydb_catalog::commit_mutation_li;
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv::MutationEntry;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_tenant::{
  AclRecord, ConnLeaseScope, ConnLeaseSlice, ConnLeaseStore, EnabledEngineSet, EngineAllocation,
  Error as TenantError, LEASE_TTL_MS, LeaseReq, PlatformRoleBinding, TenantLoader, TenantMeta,
  TenantPlane, TenantRole, TenantSnapshot, TiKvTenantStore, conn_lease_key,
};
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::*;

type TestResult = Result<(), Box<dyn error::Error>>;

fn credential() -> AuthCredential {
  AuthCredential::ScramSha256(b"verifier".to_vec())
}

fn req<'a>(engine: EngineKind, role_name: &'a str, database_name: &'a str) -> EngineLoginReq<'a> {
  EngineLoginReq {
    engine,
    role_name,
    database_name,
    tenant_hint: None,
    sni_host: None,
    is_tls: false,
    default_tenant: None,
  }
}

/// One snapshot specification used by the write-path tests.
struct SnapSpec<'a> {
  tenant_id: u64,
  name: &'a str,
  role_name: &'a str,
  with_role: bool,
  with_acl: bool,
  with_binding: bool,
}

fn snapshot_of(spec: &SnapSpec<'_>) -> TenantSnapshot {
  let tenant_id = TenantId::new(spec.tenant_id);
  TenantSnapshot {
    meta: TenantMeta {
      tenant_id,
      name: spec.name.into(),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
      enabled_engine_set: EnabledEngineSet::ALL,
    },
    commit_ts: Tso::new(1),
    allocation_li: vec![EngineAllocation::new(tenant_id, EngineKind::Pg, 1, 0)],
    role_li: if spec.with_role {
      vec![TenantRole {
        user_id: None,
        tenant_id,
        role_id: RoleId::new(3),
        engine: EngineKind::Pg,
        pg_oid: 0,
        allowed_db_id: None,
        can_create_db: false,
        can_create_role: false,
        name: spec.role_name.into(),
        credential: credential(),
        scope: RoleScope::DatabaseScoped,
        can_login: true,
        bypass_rls: false,
        can_replicate: false,
        conn_limit: -1,
        valid_until_us: None,
        timeout_ceiling: TimeoutCeiling::default(),
      }]
    } else {
      Vec::new()
    },
    acl_li: if spec.with_acl {
      vec![AclRecord {
        tenant_id,
        engine: EngineKind::Pg,
        role_id: RoleId::new(3),
        pattern: "~orders:*".into(),
        flag: 1,
        credential: credential(),
      }]
    } else {
      Vec::new()
    },
    binding_li: if spec.with_binding {
      vec![PlatformRoleBinding {
        tenant_id,
        engine: EngineKind::Pg,
        role_id: RoleId::new(3),
        scope: RoleScope::TenantAdmin,
        enabled: true,
      }]
    } else {
      Vec::new()
    },
  }
}

/// One snapshot with a single login role and no ACL or binding.
fn auth_snapshot(tenant_cap: u32, alloc_cap: u32, role_limit: i32) -> TenantSnapshot {
  let mut snapshot = snapshot_of(&SnapSpec {
    tenant_id: 7,
    name: "acme",
    role_name: "app",
    with_role: true,
    with_acl: false,
    with_binding: false,
  });
  snapshot.meta.max_conn = tenant_cap;
  snapshot.allocation_li[0].max_conn = alloc_cap;
  if let Some(role) = snapshot.role_li.first_mut() {
    role.conn_limit = role_limit;
  }
  snapshot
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
fn snapshot_replacement_drops_old_route_and_child_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster, codec);
    let store = TiKvTenantStore::new(client.clone());
    let base = snapshot_of(&SnapSpec {
      tenant_id: 7,
      name: "acme",
      role_name: "app",
      with_role: true,
      with_acl: true,
      with_binding: true,
    });
    write_snapshot(&client, None, &base, TimeoutBudget::empty()).await?;

    let mut changed = snapshot_of(&SnapSpec {
      tenant_id: 7,
      name: "beta",
      role_name: "app2",
      with_role: true,
      with_acl: false,
      with_binding: false,
    });
    changed.commit_ts = Tso::new(2);
    write_snapshot(&client, Some(&base), &changed, TimeoutBudget::empty()).await?;

    assert!(
      store
        .load_by_name("acme", TimeoutBudget::empty())
        .await?
        .is_none()
    );
    let loaded = store
      .load_by_name("beta", TimeoutBudget::empty())
      .await?
      .expect("renamed tenant must exist");
    assert_eq!(loaded.meta.name.as_str(), "beta");
    assert_eq!(loaded.role_li[0].name.as_str(), "app2");
    assert!(loaded.acl_li.is_empty());
    assert!(loaded.binding_li.is_empty());

    // Removing the role deletes both the primary row and its name index.
    let without_role = snapshot_of(&SnapSpec {
      tenant_id: 7,
      name: "beta",
      role_name: "app2",
      with_role: false,
      with_acl: false,
      with_binding: false,
    });
    write_snapshot(
      &client,
      Some(&changed),
      &without_role,
      TimeoutBudget::empty(),
    )
    .await?;
    let loaded = store
      .load_by_id(TenantId::new(7), TimeoutBudget::empty())
      .await?
      .expect("tenant must exist");
    assert!(loaded.role_li.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn snapshot_replacement_rejects_a_stolen_route_name() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster, codec);
    let store = TiKvTenantStore::new(client.clone());
    let first = snapshot_of(&SnapSpec {
      tenant_id: 7,
      name: "acme",
      role_name: "app",
      with_role: true,
      with_acl: false,
      with_binding: false,
    });
    write_snapshot(&client, None, &first, TimeoutBudget::empty()).await?;

    let second = snapshot_of(&SnapSpec {
      tenant_id: 8,
      name: "acme",
      role_name: "app",
      with_role: true,
      with_acl: false,
      with_binding: false,
    });
    assert!(matches!(
      write_snapshot(&client, None, &second, TimeoutBudget::empty()).await,
      Err(TenantError::Kv(_))
    ));
    assert!(
      store
        .load_by_id(TenantId::new(8), TimeoutBudget::empty())
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn sweep_expired_slice_removes_only_a_dead_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster, codec);
    let store = TiKvTenantStore::new(client.clone());
    let scope = ConnLeaseScope::Tenant {
      tenant_id: TenantId::new(7),
    };
    let node_id = NodeId::new(1).expect("non-zero");
    let expired = ConnLeaseSlice {
      scope,
      node_id,
      owner_id: LeaseOwnerId::default(),
      granted: 1,
      expires_at_ms: 0,
    };
    let expired_key = conn_lease_key(scope, node_id);
    commit_mutation_li(
      &client,
      vec![MutationEntry::put(&expired_key, &expired.encode()?)],
      &expired_key,
      TimeoutBudget::empty(),
      "test",
    )
    .await?;
    assert_eq!(
      store
        .sweep_expired_slice(scope, TimeoutBudget::empty())
        .await?,
      1
    );

    let live = ConnLeaseSlice {
      expires_at_ms: 1_000_001,
      ..expired
    };
    commit_mutation_li(
      &client,
      vec![MutationEntry::put(&expired_key, &live.encode()?)],
      &expired_key,
      TimeoutBudget::empty(),
      "test",
    )
    .await?;
    assert_eq!(
      store
        .sweep_expired_slice(scope, TimeoutBudget::empty())
        .await?,
      0
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn crashed_owner_slice_is_taken_over_on_the_same_node() -> TestResult {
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
    let old_owner = LeaseOwnerId::new([1; 16]);
    let new_owner = LeaseOwnerId::new([2; 16]);
    let old = first
      .reserve_slice(
        lease_req(scope, node_id, old_owner, 30_000, 4),
        TimeoutBudget::empty(),
      )
      .await?
      .expect("first slice");
    assert_eq!(old.granted, 2);

    let new = second
      .reserve_slice(
        lease_req(scope, node_id, new_owner, 30_000, 4),
        TimeoutBudget::empty(),
      )
      .await?
      .expect("fresh incarnation must take its node slice over");
    assert_eq!(new.owner_id, new_owner);
    assert!(matches!(
      first
        .renew_slice(&old, 30_000, TimeoutBudget::empty())
        .await,
      Err(TenantError::LeaseLost)
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn reserve_slice_retries_a_prewrite_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvTenantStore::new(MockTiKvClient::new(cluster.clone(), codec));
    let scope = ConnLeaseScope::Tenant {
      tenant_id: TenantId::new(7),
    };
    cluster.inject_prewrite_conflict();
    let slice = store
      .reserve_slice(
        lease_req(
          scope,
          NodeId::new(1).expect("non-zero"),
          LeaseOwnerId::default(),
          30_000,
          4,
        ),
        TimeoutBudget::empty(),
      )
      .await?
      .expect("the retry must succeed");
    assert_eq!(slice.granted, 2);
    assert!(cluster.prewrite_call_cnt() >= 2);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn distributed_plane(
  snapshot: TenantSnapshot,
) -> Result<TenantPlane<NoopLoader, LocalLeaseStore>, TenantError> {
  let plane = TenantPlane::with_store(
    8,
    NoopLoader,
    LocalLeaseStore::new(),
    NodeId::new(1).expect("non-zero"),
    LeaseOwnerId::default(),
  )?;
  // These tests assert the durable slice is released synchronously.
  plane.set_disconnect_grace_ms(0);
  plane.install_snapshot(snapshot);
  Ok(plane)
}

#[test]
fn renewal_extends_a_slice_inside_the_margin() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plane = distributed_plane(auth_snapshot(8, 4, -1))?;
    let abort = AbortSource::new();
    let token = abort.token();
    let lookup = plane
      .resolve_auth(
        &req(EngineKind::Pg, "app@acme", "1"),
        TimeoutBudget::empty(),
        &token,
      )
      .await?;
    let lease = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    // Only the tenant and engine layers are finite; the unlimited database and
    // role layers own neither a counter nor a slice.
    assert_eq!(plane.active_lease_cnt(), 2);
    let tenant_scope = ConnLeaseScope::Tenant {
      tenant_id: TenantId::new(7),
    };
    let engine_scope = ConnLeaseScope::Engine {
      tenant_id: TenantId::new(7),
      engine: EngineKind::Pg,
    };
    plane.store().set_now_ms(LEASE_TTL_MS - 5_000);
    let renewed = plane
      .renew_active_lease_li(TimeoutBudget::empty(), &token)
      .await?;
    assert_eq!(renewed, 2);
    let tenant_slice = plane.lease_slice(tenant_scope).expect("tenant slice");
    assert_eq!(
      tenant_slice.expires_at_ms,
      LEASE_TTL_MS + (LEASE_TTL_MS - 5_000)
    );
    assert_eq!(
      plane
        .lease_slice(engine_scope)
        .expect("engine slice")
        .granted,
      1
    );
    plane.release_conn_lease(lease).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn renewal_after_expiry_refences_the_slice() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plane = distributed_plane(auth_snapshot(8, 4, -1))?;
    let abort = AbortSource::new();
    let token = abort.token();
    let lookup = plane
      .resolve_auth(
        &req(EngineKind::Pg, "app@acme", "1"),
        TimeoutBudget::empty(),
        &token,
      )
      .await?;
    let lease = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    plane.store().set_now_ms(LEASE_TTL_MS);
    let renewed = plane
      .renew_active_lease_li(TimeoutBudget::empty(), &token)
      .await?;
    assert_eq!(renewed, 2);
    let tenant_scope = ConnLeaseScope::Tenant {
      tenant_id: TenantId::new(7),
    };
    let tenant_slice = plane.lease_slice(tenant_scope).expect("tenant slice");
    assert_eq!(tenant_slice.expires_at_ms, LEASE_TTL_MS * 2);
    assert!(tenant_slice.granted > 0);
    plane.release_conn_lease(lease).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn renewal_reports_lease_lost_when_the_cap_is_exhausted() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plane = distributed_plane(auth_snapshot(0, 4, -1))?;
    let tenant_id = TenantId::new(7);
    let engine = EngineKind::Pg;
    let engine_scope = ConnLeaseScope::Engine { tenant_id, engine };
    let node_id = NodeId::new(1).expect("non-zero");
    let owner_id = LeaseOwnerId::default();
    plane.install_conn_slice(ConnLeaseSlice {
      scope: engine_scope,
      node_id,
      owner_id,
      granted: 3,
      expires_at_ms: 100,
    });
    for _ in 0..3 {
      let _ = plane.acquire_conn(engine, tenant_id, DatabaseId::new(1), RoleId::new(3), 0)?;
    }
    plane.store().set_now_ms(150);
    let other_owner = LeaseOwnerId::new([9; 16]);
    let other = plane
      .store()
      .reserve_slice(
        LeaseReq {
          scope: engine_scope,
          node_id: NodeId::new(2).expect("non-zero"),
          owner_id: other_owner,
          min_granted: 1,
          max_granted: 3,
          ttl_ms: 60_000,
          global_cap: 4,
        },
        TimeoutBudget::empty(),
      )
      .await?
      .expect("another node fills the remaining capacity");
    assert_eq!(other.granted, 3);
    let expired = plane.lease_slice(engine_scope).expect("resident slice");
    let abort = AbortSource::new();
    assert!(matches!(
      plane
        .renew_active_lease_li(TimeoutBudget::empty(), &abort.token())
        .await,
      Err(TenantError::LeaseLost)
    ));
    // A failed re-fence keeps the resident handle instead of losing it, so a
    // later stop can still return whatever the cluster row still holds.
    assert_eq!(plane.lease_slice(engine_scope), Some(expired));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn release_serializes_a_same_scope_acquisition() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let gate = GateState::new();
    let node_id = NodeId::new(1).expect("non-zero");
    let plane = TenantPlane::with_store(
      8,
      NoopLoader,
      GateStore::new(Rc::clone(&gate)),
      node_id,
      LeaseOwnerId::default(),
    )?;
    plane.set_disconnect_grace_ms(0);
    plane.install_snapshot(auth_snapshot(8, 4, -1));
    let abort = AbortSource::new();
    let token = abort.token();
    let lookup = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1"))?;
    let first = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    let tenant_id = TenantId::new(7);
    let tenant_scope = ConnLeaseScope::Tenant { tenant_id };
    let engine_scope = ConnLeaseScope::Engine {
      tenant_id,
      engine: EngineKind::Pg,
    };
    let old = gate.slice_of(tenant_scope, node_id).expect("tenant slice");
    gate.now_ms.set(LEASE_TTL_MS / 2);
    gate.pause_on(PausePhase::Release, tenant_scope);

    let (released, acquired) = hio::join(plane.release_conn_lease(first), async {
      gate.entered.notified().await;
      let (result, ()) = hio::join(
        plane.acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token),
        async {
          gate.opened.notify_one();
        },
      )
      .await;
      result
    })
    .await;
    released?;
    let _ = acquired?;
    assert!(gate.release_done.get());
    let fresh = gate
      .slice_of(tenant_scope, node_id)
      .expect("fresh tenant slice");
    assert_ne!(fresh, old);
    assert_eq!(
      fresh,
      plane.lease_slice(tenant_scope).expect("plane tenant slice")
    );
    assert_eq!(
      gate.slice_of(engine_scope, node_id),
      plane.lease_slice(engine_scope)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn release_spares_a_slice_reoccupied_while_waiting() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let gate = GateState::new();
    let node_id = NodeId::new(1).expect("non-zero");
    let plane = TenantPlane::with_store(
      8,
      NoopLoader,
      GateStore::new(Rc::clone(&gate)),
      node_id,
      LeaseOwnerId::default(),
    )?;
    // Only the role layer has a finite cap, so one scope serializes the race.
    plane.install_snapshot(auth_snapshot(0, 0, 2));
    let abort = AbortSource::new();
    let token = abort.token();
    let lookup = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1"))?;
    let first = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    let role_scope = ConnLeaseScope::Role {
      tenant_id: TenantId::new(7),
      engine: EngineKind::Pg,
      role_id: RoleId::new(3),
    };
    assert_eq!(
      gate
        .slice_of(role_scope, node_id)
        .expect("role slice")
        .granted,
      1
    );
    gate.pause_on(PausePhase::Reserve, role_scope);

    let (acquired, released) = hio::join(
      plane.acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token),
      async {
        gate.entered.notified().await;
        let (result, ()) = hio::join(plane.release_conn_lease(first), async {
          gate.opened.notify_one();
        })
        .await;
        result
      },
    )
    .await;
    let _ = acquired?;
    released?;
    assert_eq!(gate.release_cnt.get(), 0);
    let kept = gate
      .slice_of(role_scope, node_id)
      .expect("reoccupied slice");
    assert_eq!(kept.granted, 2);
    assert_eq!(
      kept,
      plane.lease_slice(role_scope).expect("plane role slice")
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn multi_layer_release_spares_a_reserved_first_scope() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let gate = GateState::new();
    let node_id = NodeId::new(1).expect("non-zero");
    let plane = TenantPlane::with_store(
      8,
      NoopLoader,
      GateStore::new(Rc::clone(&gate)),
      node_id,
      LeaseOwnerId::default(),
    )?;
    plane.set_disconnect_grace_ms(0);
    plane.install_snapshot(auth_snapshot(8, 4, -1));
    let abort = AbortSource::new();
    let token = abort.token();
    let lookup = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1"))?;
    let first = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    let tenant_id = TenantId::new(7);
    let tenant_scope = ConnLeaseScope::Tenant { tenant_id };
    let engine_scope = ConnLeaseScope::Engine {
      tenant_id,
      engine: EngineKind::Pg,
    };
    gate.now_ms.set(LEASE_TTL_MS + 1);
    // The login path reads the local monotonic clock; seed it with the expired
    // instant the durable store also observes so the slices are re-fenced.
    plane.set_now_ms(LEASE_TTL_MS + 1);
    gate.pause_on(PausePhase::Reserve, engine_scope);

    let (acquired, released) = hio::join(
      plane.acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token),
      async {
        gate.entered.notified().await;
        let (result, ()) = hio::join(plane.release_conn_lease(first), async {
          hio::yield_now().await;
          gate.opened.notify_one();
        })
        .await;
        result
      },
    )
    .await;
    let second = acquired?;
    released?;
    assert_eq!(gate.release_cnt.get(), 0);
    let kept_tenant = gate
      .slice_of(tenant_scope, node_id)
      .expect("tenant slice kept");
    let kept_engine = gate
      .slice_of(engine_scope, node_id)
      .expect("engine slice kept");
    assert!(kept_tenant.is_live(LEASE_TTL_MS + 1));
    assert!(kept_engine.is_live(LEASE_TTL_MS + 1));
    assert_eq!(plane.lease_slice(tenant_scope), Some(kept_tenant));
    assert_eq!(plane.lease_slice(engine_scope), Some(kept_engine));

    plane.release_conn_lease(second).await?;
    assert_eq!(gate.release_cnt.get(), 2);
    assert!(gate.slice_of(tenant_scope, node_id).is_none());
    assert!(gate.slice_of(engine_scope, node_id).is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
