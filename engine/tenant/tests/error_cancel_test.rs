//! Cancellation, error classification and negative-cache behaviour.

//!
//! The pending loader and pending store never complete, so the joint budget and
//! abort race is the only path that can finish `resolve_auth` or
//! `acquire_conn_lease`.

pub mod support;
use core::future::pending;
use std::{
  error,
  thread::sleep,
  time::{Duration, Instant},
};

use anydb_base::{
  AuthCredential, EngineKind, Error as BaseError, LeaseOwnerId, NodeId, RoleId, RoleScope,
  TenantId, TimeoutBudget, TimeoutCeiling, TimeoutKind, Tso,
};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv::KvError;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_tenant::{
  AclRecord, ConnLeaseScope, ConnLeaseSlice, ConnLeaseStore, DEFAULT_NEG_CACHE_TTL_MS,
  EnabledEngineSet, EngineAllocation, Error as TenantError, LeaseReq, PlatformRoleBinding,
  TenantCache, TenantLoader, TenantMeta, TenantPlane, TenantRole, TenantSnapshot, TiKvTenantStore,
  worker_node_id,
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

/// One snapshot specification used by the negative-cache tests.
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

struct PendingLoader;

impl TenantLoader for PendingLoader {
  async fn load_by_name(
    &self,
    _name: &str,
    _budget: TimeoutBudget,
  ) -> Result<Option<TenantSnapshot>, TenantError> {
    pending::<()>().await;
    Ok(None)
  }

  async fn load_by_id(
    &self,
    _tenant_id: TenantId,
    _budget: TimeoutBudget,
  ) -> Result<Option<TenantSnapshot>, TenantError> {
    pending::<()>().await;
    Ok(None)
  }
}

struct PendingStore;

impl ConnLeaseStore for PendingStore {
  async fn now_ms(&self) -> Result<u64, TenantError> {
    pending::<()>().await;
    Ok(0)
  }

  async fn reserve_slice(
    &self,
    _req: LeaseReq,
    _budget: TimeoutBudget,
  ) -> Result<Option<ConnLeaseSlice>, TenantError> {
    Err(TenantError::LeaseLost)
  }

  async fn renew_slice(
    &self,
    _slice: &ConnLeaseSlice,
    _ttl_ms: u64,
    _budget: TimeoutBudget,
  ) -> Result<ConnLeaseSlice, TenantError> {
    Err(TenantError::LeaseLost)
  }

  async fn release_slice(
    &self,
    _slice: &ConnLeaseSlice,
    _budget: TimeoutBudget,
  ) -> Result<(), TenantError> {
    Ok(())
  }

  async fn sweep_expired_slice(
    &self,
    _scope: ConnLeaseScope,
    _budget: TimeoutBudget,
  ) -> Result<u32, TenantError> {
    Ok(0)
  }
}

#[test]
fn resolve_auth_reports_a_statement_timeout() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plane = plane_with_loader(4, PendingLoader)?;
    let abort = AbortSource::new();
    let budget = TimeoutBudget::new(Some(Instant::now()), None, None);
    let result = plane
      .resolve_auth(
        &req(EngineKind::Pg, "app@acme", "1"),
        budget,
        &abort.token(),
      )
      .await;
    assert!(matches!(
      result,
      Err(BaseError::Timeout(TimeoutKind::Statement))
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn resolve_auth_reports_abort_as_canceled() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plane = plane_with_loader(4, PendingLoader)?;
    let abort = AbortSource::new();
    let token = abort.token();
    let request = req(EngineKind::Pg, "app@acme", "1");
    let (result, ()) = hio::join(
      plane.resolve_auth(&request, TimeoutBudget::empty(), &token),
      async {
        abort.abort();
      },
    )
    .await;
    assert!(matches!(result, Err(BaseError::Canceled)));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn acquire_conn_lease_reports_a_statement_timeout() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plane = TenantPlane::with_store(
      4,
      NoopLoader,
      PendingStore,
      NodeId::new(1).expect("non-zero"),
      LeaseOwnerId::default(),
    )?;
    plane.install_snapshot(auth_snapshot(8, 4, -1));
    let lookup = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1"))?;
    let abort = AbortSource::new();
    let budget = TimeoutBudget::new(Some(Instant::now()), None, None);
    let result = plane
      .acquire_conn_lease(&lookup, budget, &abort.token())
      .await;
    assert!(matches!(
      result,
      Err(BaseError::Timeout(TimeoutKind::Statement))
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn acquire_conn_lease_reports_abort_as_canceled() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plane = TenantPlane::with_store(
      4,
      NoopLoader,
      PendingStore,
      NodeId::new(1).expect("non-zero"),
      LeaseOwnerId::default(),
    )?;
    plane.install_snapshot(auth_snapshot(8, 4, -1));
    let lookup = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1"))?;
    let abort = AbortSource::new();
    let token = abort.token();
    let (result, ()) = hio::join(
      plane.acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token),
      async {
        abort.abort();
      },
    )
    .await;
    assert!(matches!(result, Err(BaseError::Canceled)));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn tenant_error_classification_matrix() {
  let case_li = vec![
    (TenantError::Capacity { cap: 4 }, "54000", false, None),
    (TenantError::CorruptValue, "22000", false, None),
    (TenantError::CorruptKey, "22000", false, None),
    (TenantError::UnknownTenant, "28000", false, None),
    (TenantError::TenantNotResident, "08P01", false, None),
    (
      TenantError::EngineDisabled {
        engine: EngineKind::Pg,
        tenant_id: TenantId::new(7),
      },
      "28000",
      false,
      None,
    ),
    (
      TenantError::TlsRequired {
        tenant_id: TenantId::new(7),
      },
      "28000",
      false,
      None,
    ),
    (TenantError::RoleNotAuthorized, "28000", false, None),
    (TenantError::InvalidDatabaseId, "22023", false, None),
    (
      TenantError::ConnLimitExceeded {
        tenant_id: TenantId::new(7),
        cap: 1,
        used: 1,
      },
      "53300",
      false,
      None,
    ),
    (TenantError::LeaseUnderflow, "08P01", false, None),
    (TenantError::LeaseLost, "08P01", false, None),
    (TenantError::InvalidLeaseTtl, "22023", false, None),
    (TenantError::InvalidWorkerId, "22023", false, None),
    (
      TenantError::Timeout(TimeoutKind::Lock),
      TimeoutKind::Lock.sqlstate(),
      false,
      Some(TimeoutKind::Lock),
    ),
    (TenantError::Canceled, "57014", false, None),
    (TenantError::Conflict { attempt: 3 }, "40001", true, None),
    (TenantError::Kv(KvError::Conflict), "40001", true, None),
    (
      TenantError::Kv(KvError::Timeout(TimeoutKind::Statement)),
      TimeoutKind::Statement.sqlstate(),
      false,
      Some(TimeoutKind::Statement),
    ),
  ];
  for (error, sqlstate, retryable, kind) in case_li {
    let debug = format!("{error:?}");
    assert_eq!(error.sqlstate(), sqlstate, "{debug}");
    assert_eq!(error.is_retryable(), retryable, "{debug}");
    assert_eq!(error.timeout_kind(), kind, "{debug}");
  }
}

#[test]
fn tenant_error_maps_onto_the_protocol_neutral_error() {
  assert!(matches!(
    TenantError::Capacity { cap: 4 }.to_base(),
    BaseError::LimitExceeded(_)
  ));
  assert!(matches!(
    TenantError::CorruptValue.to_base(),
    BaseError::Codec(_)
  ));
  assert!(matches!(
    TenantError::CorruptKey.to_base(),
    BaseError::Codec(_)
  ));
  assert!(matches!(
    TenantError::TenantNotResident.to_base(),
    BaseError::Protocol(_)
  ));
  assert!(matches!(
    TenantError::InvalidDatabaseId.to_base(),
    BaseError::Protocol(_)
  ));
  assert!(matches!(
    TenantError::InvalidLeaseTtl.to_base(),
    BaseError::InvalidParameter(_)
  ));
  assert!(matches!(
    TenantError::InvalidWorkerId.to_base(),
    BaseError::InvalidParameter(_)
  ));
  assert!(matches!(
    TenantError::UnknownTenant.to_base(),
    BaseError::Auth
  ));
  assert!(matches!(
    TenantError::ConnLimitExceeded {
      tenant_id: TenantId::new(7),
      cap: 1,
      used: 1,
    }
    .to_base(),
    BaseError::LimitExceeded(_)
  ));
  assert!(matches!(
    TenantError::LeaseUnderflow.to_base(),
    BaseError::Protocol(_)
  ));
  assert!(matches!(
    TenantError::LeaseLost.to_base(),
    BaseError::Protocol(_)
  ));
  assert!(matches!(
    TenantError::Timeout(TimeoutKind::Transaction).to_base(),
    BaseError::Timeout(TimeoutKind::Transaction)
  ));
  assert!(matches!(
    TenantError::Canceled.to_base(),
    BaseError::Canceled
  ));
  assert!(matches!(
    TenantError::Conflict { attempt: 2 }.to_base(),
    BaseError::Conflict
  ));
  assert!(matches!(
    TenantError::Kv(KvError::Conflict).to_base(),
    BaseError::Conflict
  ));
}

#[test]
fn negative_cache_ignores_a_resident_snapshot() -> TestResult {
  let cache = TenantCache::new(4)?;
  cache.install(auth_snapshot(0, 0, -1));
  cache.mark_absent("acme");
  assert!(!cache.is_absent("acme"));
  Ok(())
}

#[test]
fn negative_cache_entry_expires() -> TestResult {
  let cache = TenantCache::new(4)?;
  cache.mark_absent("ghost");
  assert!(cache.is_absent("ghost"));
  sleep(Duration::from_millis(DEFAULT_NEG_CACHE_TTL_MS + 100));
  assert!(!cache.is_absent("ghost"));
  Ok(())
}

#[test]
fn worker_node_id_keeps_each_worker_core_distinct() -> TestResult {
  let pair_li = [
    (0_u32, 0_u32),
    (0, 1),
    (1, 0),
    (u32::MAX, 0),
    (u32::MAX, u32::MAX - 1),
  ];
  let mut id_li = Vec::new();
  for (cluster_node_id, core_id) in pair_li {
    let node_id = worker_node_id(cluster_node_id, core_id)
      .expect("every pair except the all-ones pair must map");
    assert_ne!(node_id.get(), 0);
    assert!(
      !id_li.contains(&node_id),
      "duplicate node id for {cluster_node_id}/{core_id}"
    );
    id_li.push(node_id);
  }
  assert!(worker_node_id(u32::MAX, u32::MAX).is_none());
  assert_eq!(worker_node_id(1, 0), worker_node_id(1, 0));
  let cluster = MockCluster::new();
  let store = TiKvTenantStore::new(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  ));
  assert!(matches!(
    TenantPlane::with_node(
      4,
      store.clone(),
      store,
      u32::MAX,
      u32::MAX,
      LeaseOwnerId::default(),
    ),
    Err(TenantError::InvalidWorkerId)
  ));
  Ok(())
}
