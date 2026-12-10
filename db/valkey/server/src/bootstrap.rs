//! Idempotent cluster-wide Valkey default-tenant bootstrap over `<prefix>_sys`.
//!
//! Parallel worker cores and compute nodes converge on the same persisted
//! tenant, Valkey allocation, and `default` role without overwriting operator
//! credentials or relying on any in-memory snapshot shadow. Only a conflict
//! with a concurrent sibling, a transient storage failure or a startup
//! deadline is retried; a fatal rejection fails the pass immediately.

use core::{result::Result as CoreResult, time::Duration};

use anydb_base::{
  AuthCredential, EngineKind, Error as BaseError, KeyspaceId, RoleId, RoleScope, TenantId,
  TimeoutBudget, TimeoutCeiling,
};
use anydb_kv::KvClient;
use anydb_net::Shutdown;
use anydb_tenant::{
  EnabledEngineSet, EngineAllocation, Error as TenantError, TenantMeta, TenantRole,
};
use hio::time::sleep;
use hipstr::LocalHipStr;
use ihash::hash64;

use crate::{Error, Result, ValkeyTenantStore, sha256};

/// Result of one bootstrap pass over the tenant control plane.
type TenantResult<T> = CoreResult<T, TenantError>;

/// Maximum bootstrap attempts granted when sibling cores or nodes race at startup.
const BOOTSTRAP_ATTEMPT_CNT: u32 = 16;
/// First backoff between retryable bootstrap failures, in milliseconds.
const BOOTSTRAP_RETRY_BASE_MS: u64 = 20;
/// Largest backoff between retryable bootstrap failures, in milliseconds.
const BOOTSTRAP_RETRY_CAP_MS: u64 = 200;
/// Default Valkey login role name.
const DEFAULT_ROLE_NAME: &str = "default";
/// Identifier of the persisted default Valkey role.
const DEFAULT_ROLE_ID: RoleId = RoleId::new(1);
/// Wire OID assigned to the default Valkey role.
const DEFAULT_ROLE_OID: u32 = 10;
/// Identifier probes tried before the default role is declared unplaceable.
const DEFAULT_ROLE_ID_PROBE_CNT: u64 = 256;

/// Deployment parameters for seeding the default Valkey tenant and role.
pub struct ValkeyBootstrapReq<'a> {
  /// Default tenant routing name when the client omits a tenant prefix.
  pub tenant_name: &'a str,
  /// TiKV API v2 keyspace identifier backing Valkey data keys.
  pub keyspace_id: KeyspaceId,
  /// Optional startup password hashed into `AuthCredential::ValkeySha256`.
  pub password: Option<&'a str>,
  /// Hard timeout ceiling installed when creating a missing default tenant.
  pub timeout_ceiling: TimeoutCeiling,
}

/// Derives the deterministic tenant identifier matching PostgreSQL seeding.
#[must_use]
pub fn seed_tenant_id(name: &str) -> TenantId {
  let mut raw = Vec::with_capacity("tenant@".len() + name.len());
  raw.extend_from_slice(b"tenant@");
  raw.extend_from_slice(name.as_bytes());
  TenantId::new((hash64(&raw) & 0x7fff_ffff_ffff_ffff).max(1))
}

/// Picks the lowest free role identifier for the default role.
///
/// `RoleId(1)` is only a preference: an operator may already have used it for
/// another role, so the probe walks a deterministic window from it upward.
async fn default_role_id<B: KvClient + 'static>(
  store: &ValkeyTenantStore<B>,
  tenant_id: TenantId,
  budget: TimeoutBudget,
) -> TenantResult<RoleId> {
  for offset in 0..DEFAULT_ROLE_ID_PROBE_CNT {
    let role_id = RoleId::new(DEFAULT_ROLE_ID.get().saturating_add(offset));
    if store
      .get_role(tenant_id, EngineKind::Valkey, role_id, budget)
      .await?
      .is_none()
    {
      return Ok(role_id);
    }
  }
  Err(TenantError::InvalidRole {
    reason: "no free default Valkey role identifier",
  })
}

/// Performs one idempotent bootstrap pass without overwriting existing rows.
async fn bootstrap_once<B: KvClient + 'static>(
  store: &ValkeyTenantStore<B>,
  req: &ValkeyBootstrapReq<'_>,
) -> TenantResult<()> {
  let budget = TimeoutBudget::empty();
  let meta = TenantMeta {
    tenant_id: seed_tenant_id(req.tenant_name),
    name: LocalHipStr::from(req.tenant_name.to_owned()),
    timeout_ceiling: req.timeout_ceiling,
    max_conn: 0,
    require_tls: false,
    enabled_engine_set: EnabledEngineSet::ALL,
  };
  let tenant_id = store.ensure_tenant(&meta, budget).await?.tenant_id;
  let allocation = EngineAllocation::new(tenant_id, EngineKind::Valkey, req.keyspace_id.get(), 0);
  store.ensure_allocation(&allocation, budget).await?;
  if store
    .get_role_by_name(tenant_id, EngineKind::Valkey, DEFAULT_ROLE_NAME, budget)
    .await?
    .is_some()
  {
    return Ok(());
  }
  let credential = match req.password {
    Some(pw) if !pw.is_empty() => AuthCredential::ValkeySha256(sha256(pw.as_bytes())),
    _ => AuthCredential::None,
  };
  let role = TenantRole {
    tenant_id,
    role_id: default_role_id(store, tenant_id, budget).await?,
    engine: EngineKind::Valkey,
    pg_oid: DEFAULT_ROLE_OID,
    name: LocalHipStr::from(DEFAULT_ROLE_NAME),
    credential,
    scope: RoleScope::TenantAdmin,
    allowed_db_id: None,
    can_login: true,
    can_create_db: false,
    can_create_role: false,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: None,
    timeout_ceiling: TimeoutCeiling::default(),
  };
  match store.create_role(&role, budget).await {
    Ok(_) => Ok(()),
    // A sibling may claim the same name or the probed identifier between the
    // check and the commit. A present default role means the goal is reached;
    // otherwise the retry re-probes the namespace.
    Err(err @ TenantError::RoleExists { .. }) => {
      if store
        .get_role_by_name(tenant_id, EngineKind::Valkey, DEFAULT_ROLE_NAME, budget)
        .await?
        .is_some()
      {
        Ok(())
      } else {
        Err(err)
      }
    }
    Err(err) => Err(err),
  }
}

/// Whether replaying one bootstrap pass may make progress.
///
/// A concurrent create (CAS conflict or role-exists race), a retryable storage
/// failure and a startup deadline are replayable. Cancellation, invalid policy
/// and limit violations fail immediately instead of spinning.
fn retryable(err: &TenantError) -> bool {
  match err {
    TenantError::Conflict { .. } | TenantError::RoleExists { .. } => true,
    TenantError::Kv(inner) => inner.is_retryable(),
    TenantError::Timeout(_) => true,
    TenantError::Base(_)
    | TenantError::Capacity { .. }
    | TenantError::CorruptValue
    | TenantError::CorruptKey
    | TenantError::UnknownTenant
    | TenantError::TenantNotResident
    | TenantError::EngineDisabled { .. }
    | TenantError::TlsRequired { .. }
    | TenantError::RoleNotAuthorized
    | TenantError::RoleNotFound { .. }
    | TenantError::InvalidRole { .. }
    | TenantError::LimitExceedsTenant { .. }
    | TenantError::ConnLimitExceedsTenant { .. }
    | TenantError::InvalidDatabaseId
    | TenantError::ConnLimitExceeded { .. }
    | TenantError::LeaseUnderflow
    | TenantError::LeaseLost
    | TenantError::InvalidLeaseTtl
    | TenantError::InvalidWorkerId
    | TenantError::TenantNameTaken { .. }
    | TenantError::Canceled => false,
  }
}

/// Odd golden-ratio step of the deterministic bootstrap jitter sequence.
const BOOTSTRAP_JITTER_STEP: u64 = 0x9E37_79B9_7F4A_7C15;

/// Sleeps one bounded, fully jittered delay before the next attempt.
///
/// The jitter is a deterministic PRNG step over the attempt number, so a
/// failed entropy source can never collapse the delay to its bare lower bound.
async fn backoff(attempt: u32) {
  let ceiling = BOOTSTRAP_RETRY_BASE_MS
    .checked_shl(attempt.min(5))
    .unwrap_or(BOOTSTRAP_RETRY_CAP_MS)
    .min(BOOTSTRAP_RETRY_CAP_MS);
  let jitter = BOOTSTRAP_JITTER_STEP.wrapping_mul(u64::from(attempt).wrapping_add(1));
  sleep(Duration::from_millis(1 + jitter % ceiling)).await;
}

/// Idempotently seeds the default Valkey tenant, allocation, and `default` role in `<prefix>_sys`.
///
/// `stop` is polled before every attempt and after every backoff, so a
/// shutting-down core abandons the bootstrap instead of waiting out its budget.
///
/// # Errors
///
/// Returns the first fatal control-plane error, [`BaseError::Canceled`] once
/// `stop` is hit, or the last retryable error when the attempt budget ends.
pub async fn bootstrap_default_valkey<B: KvClient + 'static>(
  store: &ValkeyTenantStore<B>,
  req: &ValkeyBootstrapReq<'_>,
  stop: &Shutdown,
) -> Result<()> {
  let mut attempt = 0;
  loop {
    if stop.hit() {
      return Err(Error::Base(BaseError::Canceled));
    }
    match bootstrap_once(store, req).await {
      Ok(()) => return Ok(()),
      Err(err) if attempt + 1 < BOOTSTRAP_ATTEMPT_CNT && retryable(&err) => {
        backoff(attempt).await;
        attempt += 1;
      }
      Err(err) => return Err(Error::Base(err.to_base())),
    }
  }
}
