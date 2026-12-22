//! Cancellation, error classification and negative-cache behaviour.

//!
//! The pending loader and pending store never complete, so the joint budget and
//! abort race is the only path that can finish `resolve_auth` or
//! `acquire_conn_lease`.

use core::future::pending;
use std::{
  error,
  thread::sleep,
  time::{Duration, Instant},
};

use anydb_base::{
  EngineKind, Error as BaseError, LeaseOwnerId, NodeId, OrgId, TimeoutBudget, TimeoutKind,
};
use anydb_engine_spi::EngineAuthSpi;
use anydb_kv_mock::spi::MockKvCluster;
use anydb_kv_spi::KvErr;
use anydb_org::{
  ConnLeaseScope, ConnLeaseSlice, ConnLeaseStore, DEFAULT_NEG_CACHE_TTL_MS, Error as OrgError,
  LeaseReq, OrgCache, OrgLoader, OrgPlane, OrgSnapshot, OrgStore, worker_node_id,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support::{
  login::{auth_snapshot, login_req},
  *,
};

type TestResult = Result<(), Box<dyn error::Error>>;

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
        &login_req(EngineKind::Pg, "app@acme", "1"),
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
    let request = login_req(EngineKind::Pg, "app@acme", "1");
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
    let lookup = plane.resolve_login(&login_req(EngineKind::Pg, "app@acme", "1"))?;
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
    let lookup = plane.resolve_login(&login_req(EngineKind::Pg, "app@acme", "1"))?;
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
    (OrgError::Kv(KvErr::Conflict), "40001", true, None),
    (
      OrgError::Kv(KvErr::LockTimeout),
      TimeoutKind::Lock.sqlstate(),
      false,
      Some(TimeoutKind::Lock),
    ),
    (
      OrgError::Base(BaseError::Timeout(TimeoutKind::Statement)),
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
    OrgError::Kv(KvErr::Conflict).to_base(),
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
  let cluster = MockKvCluster::new();
  let store = OrgStore::new(cluster.scoped_by_name("anydb")?);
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
