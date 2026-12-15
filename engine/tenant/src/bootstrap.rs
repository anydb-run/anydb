//! Idempotent cluster-wide default-tenant bootstrap over `<prefix>_sys`.
//!
//! Parallel worker cores and compute nodes converge on the same persisted
//! tenant, engine allocation, and default login role without overwriting
//! operator credentials. Only a conflict with a concurrent sibling, a transient
//! storage failure or a startup deadline is retried; a fatal rejection fails
//! immediately.

use core::time::Duration;

use anydb_base::{
  AuthCredential, EngineKind, KeyspaceId, RoleId, RoleScope, TenantId, TimeoutBudget,
  TimeoutCeiling, Tso,
};
use anydb_kv::KvClient;
use hio::time::sleep;
use hipstr::LocalHipStr;
use ihash::hash64;

use crate::{
  EnabledEngineSet, EngineAllocation, Error, Result, TenantMeta, TenantRole, TenantSnapshot,
  TiKvTenantStore,
};

/// Default deployment tenant name shared across protocol engines.
pub const DEFAULT_TENANT: &str = "anydb";
/// Wire OID assigned to a bootstrapped default role.
pub const DEFAULT_ROLE_OID: u32 = 10;

/// Maximum bootstrap attempts granted when sibling cores or nodes race at startup.
const BOOTSTRAP_ATTEMPT_CNT: u32 = 16;
/// First backoff between retryable bootstrap failures, in milliseconds.
const BOOTSTRAP_RETRY_BASE_MS: u64 = 20;
/// Largest backoff between retryable bootstrap failures, in milliseconds.
const BOOTSTRAP_RETRY_CAP_MS: u64 = 200;
/// Preferred identifier of a bootstrapped default role.
const DEFAULT_ROLE_ID: RoleId = RoleId::new(1);
/// Identifier probes tried before the default role is declared unplaceable.
const DEFAULT_ROLE_ID_PROBE_CNT: u64 = 256;
/// Odd golden-ratio step of the deterministic bootstrap jitter sequence.
const BOOTSTRAP_JITTER_STEP: u64 = 0x9E37_79B9_7F4A_7C15;

/// Deployment parameters for seeding one engine's default tenant, allocation,
/// and initial login role.
pub struct EngineBootstrapReq<'a> {
  /// Protocol engine whose allocation and default role are seeded.
  pub engine: EngineKind,
  /// Default tenant routing name when the client omits a tenant prefix.
  pub tenant_name: &'a str,
  /// TiKV API v2 keyspace identifier backing the engine's data keys.
  pub keyspace_id: KeyspaceId,
  /// Initial login role name.
  pub role_name: &'a str,
  /// Wire OID assigned to the initial login role.
  pub role_oid: u32,
  /// Authorization scope granted to the initial login role.
  pub role_scope: RoleScope,
  /// Pre-hashed verifier installed for the initial login role.
  pub credential: AuthCredential,
  /// Whether the initial role may create databases.
  pub can_create_db: bool,
  /// Whether the initial role may create roles.
  pub can_create_role: bool,
  /// Hard timeout ceiling installed when creating a missing default tenant.
  pub timeout_ceiling: TimeoutCeiling,
}

impl EngineBootstrapReq<'_> {
  /// Builds an in-memory single-engine [`TenantSnapshot`] matching this request.
  #[must_use]
  pub fn into_snapshot(&self, tenant_id: TenantId) -> TenantSnapshot {
    let mut enabled = EnabledEngineSet::NONE;
    enabled.insert(self.engine);
    TenantSnapshot {
      meta: TenantMeta {
        tenant_id,
        name: LocalHipStr::from(self.tenant_name),
        timeout_ceiling: self.timeout_ceiling,
        max_conn: 0,
        require_tls: false,
        enabled_engine_set: enabled,
      },
      commit_ts: Tso::ZERO,
      allocation_li: vec![EngineAllocation::new(
        tenant_id,
        self.engine,
        self.keyspace_id.get(),
        0,
      )],
      role_li: vec![self.role(tenant_id, DEFAULT_ROLE_ID)],
      acl_li: Vec::new(),
      binding_li: Vec::new(),
    }
  }

  /// Builds the [`TenantRole`] descriptor for `tenant_id` and `role_id`.
  fn role(&self, tenant_id: TenantId, role_id: RoleId) -> TenantRole {
    TenantRole {
      user_id: None,
      tenant_id,
      role_id,
      engine: self.engine,
      pg_oid: self.role_oid,
      name: LocalHipStr::from(self.role_name),
      credential: self.credential.clone(),
      scope: self.role_scope,
      allowed_db_id: None,
      can_login: true,
      can_create_db: self.can_create_db,
      can_create_role: self.can_create_role,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      timeout_ceiling: TimeoutCeiling::default(),
    }
  }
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
  store: &TiKvTenantStore<B>,
  tenant_id: TenantId,
  engine: EngineKind,
  budget: TimeoutBudget,
) -> Result<RoleId> {
  for offset in 0..DEFAULT_ROLE_ID_PROBE_CNT {
    let role_id = RoleId::new(DEFAULT_ROLE_ID.get().saturating_add(offset));
    if store
      .get_role(tenant_id, engine, role_id, budget)
      .await?
      .is_none()
    {
      return Ok(role_id);
    }
  }
  Err(Error::InvalidRole {
    reason: "no free default role identifier",
  })
}

/// Performs one idempotent bootstrap pass without overwriting existing rows.
async fn bootstrap_once<B: KvClient + 'static>(
  store: &TiKvTenantStore<B>,
  req: &EngineBootstrapReq<'_>,
) -> Result<TenantId> {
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
  let allocation = EngineAllocation::new(tenant_id, req.engine, req.keyspace_id.get(), 0);
  store.ensure_allocation(&allocation, budget).await?;
  if store
    .get_role_by_name(tenant_id, req.engine, req.role_name, budget)
    .await?
    .is_some()
  {
    return Ok(tenant_id);
  }
  let role_id = default_role_id(store, tenant_id, req.engine, budget).await?;
  let role = req.role(tenant_id, role_id);
  match store.create_role(&role, budget).await {
    Ok(_) => Ok(tenant_id),
    // A sibling may claim the same name or the probed identifier between the
    // check and the commit. A present default role means the goal is reached;
    // otherwise the retry re-probes the namespace.
    Err(err @ Error::RoleExists { .. }) => {
      if store
        .get_role_by_name(tenant_id, req.engine, req.role_name, budget)
        .await?
        .is_some()
      {
        Ok(tenant_id)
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
fn retryable(err: &Error) -> bool {
  match err {
    Error::Conflict { .. } | Error::RoleExists { .. } | Error::Timeout(_) => true,
    Error::Kv(inner) => inner.is_retryable(),
    Error::Base(_)
    | Error::Capacity { .. }
    | Error::CorruptValue
    | Error::CorruptKey
    | Error::UnknownTenant
    | Error::TenantNotResident
    | Error::EngineDisabled { .. }
    | Error::TlsRequired { .. }
    | Error::RoleNotAuthorized
    | Error::RoleNotFound { .. }
    | Error::InvalidRole { .. }
    | Error::LimitExceedsTenant { .. }
    | Error::ConnLimitExceedsTenant { .. }
    | Error::InvalidDatabaseId
    | Error::ConnLimitExceeded { .. }
    | Error::LeaseUnderflow
    | Error::LeaseLost
    | Error::InvalidLeaseTtl
    | Error::InvalidWorkerId
    | Error::TenantNameTaken { .. }
    | Error::Canceled => false,
  }
}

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

/// Idempotently seeds the default tenant, allocation, and login role in `<prefix>_sys`.
///
/// `is_stopped` is polled before every attempt and after every backoff, so a
/// shutting-down core abandons the bootstrap instead of waiting out its budget.
///
/// # Errors
///
/// Returns the first fatal control-plane error, [`Error::Canceled`] once
/// `is_stopped` returns `true`, or the last retryable error when the attempt
/// budget ends.
pub async fn bootstrap_default_engine<B: KvClient + 'static>(
  store: &TiKvTenantStore<B>,
  req: &EngineBootstrapReq<'_>,
  is_stopped: impl Fn() -> bool,
) -> Result<TenantId> {
  let mut attempt = 0;
  loop {
    if is_stopped() {
      return Err(Error::Canceled);
    }
    match bootstrap_once(store, req).await {
      Ok(tenant_id) => return Ok(tenant_id),
      Err(err) if attempt + 1 < BOOTSTRAP_ATTEMPT_CNT && retryable(&err) => {
        backoff(attempt).await;
        attempt += 1;
      }
      Err(err) => return Err(err),
    }
  }
}
