//! Cached ACL truth, generic ACL documents, local fast path and grace release.

pub mod support;
use std::{cell::Cell, error, rc::Rc, thread, time::Duration};

use anydb_base::{
  AuthCredential, EngineKind, LeaseOwnerId, NodeId, RoleId, RoleScope, TenantId, TimeoutBudget,
  TimeoutCeiling, Tso,
};
use anydb_catalog::Catalog;
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_tenant::{
  AclDoc, AclDocKind, AclRecord, ConnLeaseScope, ConnLeaseSlice, ConnLeaseStore, EnabledEngineSet,
  EngineAllocation, LeaseReq, TenantInvalidationTarget, TenantLoader, TenantMeta, TenantPlane,
  TenantRole, TenantSnapshot, TenantStream, TiKvTenantStore, acl_doc_key, acl_doc_prefix, acl_key,
  conn_lease_key, host_match,
};
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::*;

type TestResult = Result<(), Box<dyn error::Error>>;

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

fn snapshot(acl_li: Vec<AclRecord>) -> TenantSnapshot {
  let tenant_id = TenantId::new(7);
  TenantSnapshot {
    meta: TenantMeta {
      tenant_id,
      name: "acme".into(),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
      enabled_engine_set: EnabledEngineSet::ALL,
    },
    commit_ts: Tso::new(1),
    allocation_li: vec![EngineAllocation::new(tenant_id, EngineKind::Pg, 1, 4)],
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
      credential: AuthCredential::ScramSha256(b"base".to_vec()),
      scope: RoleScope::DatabaseScoped,
      can_login: true,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      timeout_ceiling: TimeoutCeiling::default(),
    }],
    acl_li,
    binding_li: Vec::new(),
  }
}

#[test]
fn host_match_handles_globs_and_cidr() {
  assert!(host_match("%", "127.0.0.1"));
  assert!(host_match("127.0.0.%", "127.0.0.42"));
  assert!(host_match("127.0.0._", "127.0.0.1"));
  assert!(!host_match("127.0.0._", "127.0.0.10"));
  assert!(host_match("10.0.0.0/8", "10.4.5.6"));
  assert!(!host_match("10.0.0.0/8", "11.4.5.6"));
}

#[test]
fn plane_exposes_cached_acl_li_and_host_credentials() -> TestResult {
  let tenant_id = TenantId::new(7);
  let role_id = RoleId::new(3);
  let acl = AclRecord {
    tenant_id,
    engine: EngineKind::Pg,
    role_id,
    pattern: "127.0.0.%".into(),
    flag: 1,
    credential: AuthCredential::ScramSha256(b"acl".to_vec()),
  };
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot(vec![acl]));
  let cached = plane.acl_li(tenant_id, EngineKind::Pg, role_id);
  assert_eq!(cached.len(), 1);
  assert_eq!(cached[0].pattern.as_str(), "127.0.0.%");

  let lookup = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1"))?;
  assert_eq!(lookup.acl_li().len(), 1);
  assert!(lookup.host_match("127.0.0.5", "127.0.0.5"));
  assert_eq!(
    lookup.credential_for_host(Some("127.0.0.5")),
    Some(&AuthCredential::ScramSha256(b"acl".to_vec()))
  );
  // Once a host ACL restricts the role, a foreign host has no credential.
  assert!(lookup.credential_for_host(Some("10.0.0.5")).is_none());
  Ok(())
}

fn store(cluster: &MockCluster) -> Result<TiKvTenantStore<MockTiKvClient>, Box<dyn error::Error>> {
  Ok(TiKvTenantStore::new(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  )))
}

#[test]
fn acl_and_document_rows_round_trip_and_project_invalidations() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let store = TiKvTenantStore::new(client.clone());
    let tenant_id = TenantId::new(7);
    write_snapshot(&client, None, &snapshot(Vec::new()), TimeoutBudget::empty()).await?;

    let record = AclRecord {
      tenant_id,
      engine: EngineKind::Valkey,
      role_id: RoleId::new(3),
      pattern: "~b:*".into(),
      flag: 2,
      credential: AuthCredential::ValkeySha256([9; 32]),
    };
    let commit_ts = store.upsert_acl(&record, TimeoutBudget::empty()).await?;
    assert!(commit_ts.get() > 0);
    let loaded = store
      .load_by_id(tenant_id, TimeoutBudget::empty())
      .await?
      .ok_or("tenant missing")?;
    assert_eq!(loaded.acl_li, vec![record.clone()]);
    let invalidation = TenantStream::invalidation(
      &acl_key(tenant_id, EngineKind::Valkey, RoleId::new(3), "~b:*"),
      commit_ts,
    )
    .ok_or("ACL row must invalidate")?;
    assert_eq!(
      invalidation.target,
      TenantInvalidationTarget::Tenant(tenant_id)
    );

    store
      .delete_acl(
        tenant_id,
        EngineKind::Valkey,
        RoleId::new(3),
        "~b:*",
        TimeoutBudget::empty(),
      )
      .await?;
    let loaded = store
      .load_by_id(tenant_id, TimeoutBudget::empty())
      .await?
      .ok_or("tenant missing")?;
    assert!(loaded.acl_li.is_empty());

    let doc = AclDoc {
      tenant_id,
      engine: EngineKind::Valkey,
      kind: AclDocKind::User,
      name: "builder".into(),
      verifier_li: vec![AuthCredential::ScramSha256(b"one".to_vec())],
      selector_li: vec!["~b:*".into(), "~c:*".into()],
      rbac_role_li: vec!["admin".into()],
      rule_raw: vec![1, 2, 3],
      commit_ts: Tso::ZERO,
    };
    let doc_ts = store.upsert_acl_doc(&doc, TimeoutBudget::empty()).await?;
    assert!(doc_ts.get() > 0);
    let doc_li = store
      .acl_doc_li(tenant_id, EngineKind::Valkey, TimeoutBudget::empty())
      .await?;
    assert_eq!(doc_li.len(), 1);
    assert_eq!(doc_li[0].name.as_str(), "builder");
    assert_eq!(doc_li[0].verifier_li.len(), 1);
    assert_eq!(doc_li[0].selector_li.len(), 2);
    assert!(
      acl_doc_key(tenant_id, EngineKind::Valkey, 0, "builder")
        .starts_with(&acl_doc_prefix(tenant_id, EngineKind::Valkey))
    );
    assert!(
      TenantStream::invalidation(
        &acl_doc_key(tenant_id, EngineKind::Valkey, 0, "builder"),
        doc_ts
      )
      .is_some()
    );
    store
      .delete_acl_doc(
        tenant_id,
        EngineKind::Valkey,
        AclDocKind::User,
        "builder",
        TimeoutBudget::empty(),
      )
      .await?;
    assert!(
      store
        .acl_doc_li(tenant_id, EngineKind::Valkey, TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn expired_node_lease_slice_is_reclaimed() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let catalog = Catalog::new(MockTiKvClient::new(
      cluster.clone(),
      cluster.codec("anydb")?,
    ))?;
    let store = store(&cluster)?;
    let tenant_id = TenantId::new(7);
    let scope = ConnLeaseScope::Engine {
      tenant_id,
      engine: EngineKind::Pg,
    };
    let dead_node = NodeId::new(2).ok_or("non-zero")?;
    catalog
      .put_raw(
        &anydb_catalog::node_lease_key(dead_node.get()),
        &anydb_catalog::NodeLease {
          node_id: dead_node,
          owner_id: LeaseOwnerId::new([2; 16]),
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
        &conn_lease_key(scope, dead_node),
        &ConnLeaseSlice {
          scope,
          node_id: dead_node,
          owner_id: LeaseOwnerId::new([2; 16]),
          granted: 4,
          expires_at_ms: u64::MAX,
        }
        .encode()?,
        TimeoutBudget::empty(),
      )
      .await?;

    let req = LeaseReq {
      scope,
      node_id: NodeId::new(1).ok_or("non-zero")?,
      owner_id: LeaseOwnerId::new([1; 16]),
      min_granted: 1,
      max_granted: 2,
      ttl_ms: 60_000,
      global_cap: 4,
    };
    let slice = store
      .reserve_slice(req, TimeoutBudget::empty())
      .await?
      .ok_or("dead slice must be reclaimed")?;
    assert_eq!(slice.granted, 2);
    assert!(
      catalog
        .get_raw(&conn_lease_key(scope, dead_node), TimeoutBudget::empty())
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Store that counts PD-clock reads of the login fast path.
struct CountingStore {
  inner: LocalLeaseStore,
  now_call: Rc<Cell<u32>>,
}

impl ConnLeaseStore for CountingStore {
  async fn now_ms(&self) -> Result<u64, anydb_tenant::Error> {
    self.now_call.set(self.now_call.get().saturating_add(1));
    self.inner.now_ms().await
  }

  async fn reserve_slice(
    &self,
    req: LeaseReq,
    budget: TimeoutBudget,
  ) -> Result<Option<ConnLeaseSlice>, anydb_tenant::Error> {
    self.inner.reserve_slice(req, budget).await
  }

  async fn renew_slice(
    &self,
    slice: &ConnLeaseSlice,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<ConnLeaseSlice, anydb_tenant::Error> {
    self.inner.renew_slice(slice, ttl_ms, budget).await
  }

  async fn release_slice(
    &self,
    slice: &ConnLeaseSlice,
    budget: TimeoutBudget,
  ) -> Result<(), anydb_tenant::Error> {
    self.inner.release_slice(slice, budget).await
  }

  async fn sweep_expired_slice(
    &self,
    scope: ConnLeaseScope,
    budget: TimeoutBudget,
  ) -> Result<u32, anydb_tenant::Error> {
    self.inner.sweep_expired_slice(scope, budget).await
  }
}

#[test]
fn login_fast_path_reads_the_pd_clock_only_once() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let count = Rc::new(Cell::new(0));
    let plane = TenantPlane::with_store(
      4,
      NoopLoader,
      CountingStore {
        inner: LocalLeaseStore::new(),
        now_call: Rc::clone(&count),
      },
      NodeId::new(1).ok_or("non-zero")?,
      LeaseOwnerId::new([1; 16]),
    )?;
    plane.install_snapshot(snapshot(Vec::new()));
    let lookup = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1"))?;
    let abort = AbortSource::new();
    let token = abort.token();
    let first = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    let second = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    assert_eq!(count.get(), 1, "later logins use the local monotonic clock");
    plane.release_conn_lease(first).await?;
    plane.release_conn_lease(second).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn disconnect_grace_keeps_then_releases_an_idle_slice() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let plane = TenantPlane::with_store(
      4,
      NoopLoader,
      LocalLeaseStore::new(),
      NodeId::new(1).ok_or("non-zero")?,
      LeaseOwnerId::new([1; 16]),
    )?;
    plane.install_snapshot(snapshot(Vec::new()));
    plane.set_disconnect_grace_ms(1);
    let lookup = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1"))?;
    let abort = AbortSource::new();
    let token = abort.token();
    let lease = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    let scope = ConnLeaseScope::Engine {
      tenant_id: TenantId::new(7),
      engine: EngineKind::Pg,
    };
    assert!(plane.lease_slice(scope).is_some());
    plane.release_conn_lease(lease).await?;
    assert!(
      plane.lease_slice(scope).is_some(),
      "the grace window keeps the grant for a reconnect"
    );
    // The grace deadline uses the real monotonic clock, so wait on it directly
    // instead of the mock executor's virtual timer.
    thread::sleep(Duration::from_millis(5));
    assert_eq!(
      plane
        .flush_disconnect_grace(TimeoutBudget::empty(), &token)
        .await?,
      1
    );
    assert!(plane.lease_slice(scope).is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
