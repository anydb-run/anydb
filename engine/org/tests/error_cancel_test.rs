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
  AuthCredential, EngineKind, Error as BaseError, LeaseOwnerId, NodeId, OrgId, RoleId, RoleScope,
  TimeoutBudget, TimeoutCeiling, TimeoutKind, Tso,
};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv::KvError;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{
  AclRecord, ConnLeaseScope, ConnLeaseSlice, ConnLeaseStore, DEFAULT_NEG_CACHE_TTL_MS,
  EnabledEngineSet, EngineAllocation, Error as OrgError, LeaseReq, OrgCache, OrgLoader, OrgMeta,
  OrgPlane, OrgRole, OrgSnapshot, PlatformRoleBinding, TiKvOrgStore, worker_node_id,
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
    org_hint: None,
    sni_host: None,
    is_tls: false,
    default_org: None,
  }
}

/// One snapshot specification used by the negative-cache tests.
struct SnapSpec<'a> {
  org_id: u64,
  name: &'a str,
  role_name: &'a str,
  with_role: bool,
  with_acl: bool,
  with_binding: bool,
}

fn snapshot_of(spec: &SnapSpec<'_>) -> OrgSnapshot {
  let org_id = OrgId::new(spec.org_id);
  OrgSnapshot {
    meta: OrgMeta {
      org_id,
      name: spec.name.into(),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
      enabled_engine_set: EnabledEngineSet::ALL,
    },
    commit_ts: Tso::new(1),
    allocation_li: vec![EngineAllocation::new(org_id, EngineKind::Pg, 1, 0)],
    role_li: if spec.with_role {
      vec![OrgRole {
        user_id: None,
        org_id,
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
        org_id,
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
        org_id,
        engine: EngineKind::Pg,
        role_id: RoleId::new(3),
        scope: RoleScope::OrgAdmin,
        enabled: true,
      }]
    } else {
      Vec::new()
    },
  }
}

/// One snapshot with a single login role and no ACL or binding.
fn auth_snapshot(org_cap: u32, alloc_cap: u32, role_limit: i32) -> OrgSnapshot {
  let mut snapshot = snapshot_of(&SnapSpec {
    org_id: 7,
    name: "acme",
    role_name: "app",
    with_role: true,
    with_acl: false,
    with_binding: false,
  });
  snapshot.meta.max_conn = org_cap;
  snapshot.allocation_li[0].max_conn = alloc_cap;
  if let Some(role) = snapshot.role_li.first_mut() {
    role.conn_limit = role_limit;
  }
  snapshot
}

struct PendingLoader;

impl OrgLoader for PendingLoader {
  async fn load_by_name(
    &self,
    _name: &str,
    _budget: TimeoutBudget,
  ) -> Result<Option<OrgSnapshot>, OrgError> {
    pending::<()>().await;
    Ok(None)
  }

  async fn load_by_id(
    &self,
    _org_id: OrgId,
    _budget: TimeoutBudget,
  ) -> Result<Option<OrgSnapshot>, OrgError> {
    pending::<()>().await;
    Ok(None)
  }
}

struct PendingStore;

impl ConnLeaseStore for PendingStore {
  async fn now_ms(&self) -> Result<u64, OrgError> {
    pending::<()>().await;
    Ok(0)
  }

  async fn reserve_slice(
    &self,
    _req: LeaseReq,
    _budget: TimeoutBudget,
  ) -> Result<Option<ConnLeaseSlice>, OrgError> {
    Err(OrgError::LeaseLost)
  }

  async fn renew_slice(
    &self,
    _slice: &ConnLeaseSlice,
    _ttl_ms: u64,
    _budget: TimeoutBudget,
  ) -> Result<ConnLeaseSlice, OrgError> {
    Err(OrgError::LeaseLost)
  }

  async fn release_slice(
    &self,
    _slice: &ConnLeaseSlice,
    _budget: TimeoutBudget,
  ) -> Result<(), OrgError> {
    Ok(())
  }

  async fn sweep_expired_slice(
    &self,
    _scope: ConnLeaseScope,
    _budget: TimeoutBudget,
  ) -> Result<u32, OrgError> {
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
    let plane = OrgPlane::with_store(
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
    let plane = OrgPlane::with_store(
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
fn org_error_classification_matrix() {
  let case_li = vec![
    (OrgError::Capacity { cap: 4 }, "54000", false, None),
    (OrgError::CorruptValue, "22000", false, None),
    (OrgError::CorruptKey, "22000", false, None),
    (OrgError::UnknownOrg, "28000", false, None),
    (OrgError::OrgNotResident, "08P01", false, None),
    (
      OrgError::EngineDisabled {
        engine: EngineKind::Pg,
        org_id: OrgId::new(7),
      },
      "28000",
      false,
      None,
    ),
    (
      OrgError::TlsRequired {
        org_id: OrgId::new(7),
      },
      "28000",
      false,
      None,
    ),
    (OrgError::RoleNotAuthorized, "28000", false, None),
    (OrgError::InvalidDatabaseId, "22023", false, None),
    (
      OrgError::ConnLimitExceeded {
        org_id: OrgId::new(7),
        cap: 1,
        used: 1,
      },
      "53300",
      false,
      None,
    ),
    (OrgError::LeaseUnderflow, "08P01", false, None),
    (OrgError::LeaseLost, "08P01", false, None),
    (OrgError::InvalidLeaseTtl, "22023", false, None),
    (OrgError::InvalidWorkerId, "22023", false, None),
    (
      OrgError::Timeout(TimeoutKind::Lock),
      TimeoutKind::Lock.sqlstate(),
      false,
      Some(TimeoutKind::Lock),
    ),
    (OrgError::Canceled, "57014", false, None),
    (OrgError::Conflict { attempt: 3 }, "40001", true, None),
    (OrgError::Kv(KvError::Conflict), "40001", true, None),
    (
      OrgError::Kv(KvError::Timeout(TimeoutKind::Statement)),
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
fn org_error_maps_onto_the_protocol_neutral_error() {
  assert!(matches!(
    OrgError::Capacity { cap: 4 }.to_base(),
    BaseError::LimitExceeded(_)
  ));
  assert!(matches!(
    OrgError::CorruptValue.to_base(),
    BaseError::Codec(_)
  ));
  assert!(matches!(
    OrgError::CorruptKey.to_base(),
    BaseError::Codec(_)
  ));
  assert!(matches!(
    OrgError::OrgNotResident.to_base(),
    BaseError::Protocol(_)
  ));
  assert!(matches!(
    OrgError::InvalidDatabaseId.to_base(),
    BaseError::Protocol(_)
  ));
  assert!(matches!(
    OrgError::InvalidLeaseTtl.to_base(),
    BaseError::InvalidParameter(_)
  ));
  assert!(matches!(
    OrgError::InvalidWorkerId.to_base(),
    BaseError::InvalidParameter(_)
  ));
  assert!(matches!(OrgError::UnknownOrg.to_base(), BaseError::Auth));
  assert!(matches!(
    OrgError::ConnLimitExceeded {
      org_id: OrgId::new(7),
      cap: 1,
      used: 1,
    }
    .to_base(),
    BaseError::LimitExceeded(_)
  ));
  assert!(matches!(
    OrgError::LeaseUnderflow.to_base(),
    BaseError::Protocol(_)
  ));
  assert!(matches!(
    OrgError::LeaseLost.to_base(),
    BaseError::Protocol(_)
  ));
  assert!(matches!(
    OrgError::Timeout(TimeoutKind::Transaction).to_base(),
    BaseError::Timeout(TimeoutKind::Transaction)
  ));
  assert!(matches!(OrgError::Canceled.to_base(), BaseError::Canceled));
  assert!(matches!(
    OrgError::Conflict { attempt: 2 }.to_base(),
    BaseError::Conflict
  ));
  assert!(matches!(
    OrgError::Kv(KvError::Conflict).to_base(),
    BaseError::Conflict
  ));
}

#[test]
fn negative_cache_ignores_a_resident_snapshot() -> TestResult {
  let cache = OrgCache::new(4)?;
  cache.install(auth_snapshot(0, 0, -1));
  cache.mark_absent("acme");
  assert!(!cache.is_absent("acme"));
  Ok(())
}

#[test]
fn negative_cache_entry_expires() -> TestResult {
  let cache = OrgCache::new(4)?;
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
  let store = TiKvOrgStore::new(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  ));
  assert!(matches!(
    OrgPlane::with_node(
      4,
      store.clone(),
      store,
      u32::MAX,
      u32::MAX,
      LeaseOwnerId::default(),
    ),
    Err(OrgError::InvalidWorkerId)
  ));
  Ok(())
}
