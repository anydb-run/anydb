//! Idempotent cluster-wide default-org bootstrap over `<prefix>_sys`.
//!
//! Parallel worker cores and compute nodes converge on the same persisted
//! org, engine allocation, and default login role without overwriting
//! operator credentials. Only a conflict with a concurrent sibling, a transient
//! storage failure or a startup deadline is retried; a fatal rejection fails
//! immediately.

use anydb_base::{
  AuthCredential, EngineKind, ExpBackoff, KeyspaceId, OrgId, RoleId, RoleScope, TimeoutBudget,
  TimeoutCeiling, Tso,
};
use anydb_kv::KvClient;
use hio::time::sleep;
use hipstr::LocalHipStr;
use ihash::hash64;

use crate::{
  EnabledEngineSet, EngineAllocation, Error, OrgMeta, OrgRole, OrgMetaRecorder, OrgSnapshot,
  Result, TiKvOrgStore,
};

/// Default deployment org name shared across protocol engines.
pub const DEFAULT_ORG: &str = "anydb";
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
/// Fully jittered exponential backoff policy for concurrent startup races.
const BOOTSTRAP_BACKOFF: ExpBackoff = ExpBackoff::new(
  BOOTSTRAP_RETRY_BASE_MS * 1_000,
  BOOTSTRAP_RETRY_CAP_MS * 1_000,
  5,
);

/// Deployment parameters for seeding one engine's default org, allocation,
/// and initial login role.
pub struct EngineBootstrapReq<'a> {
  /// Protocol engine whose allocation and default role are seeded.
  pub engine: EngineKind,
  /// Default org routing name when the client omits an org prefix.
  pub org_name: &'a str,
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
  /// Hard timeout ceiling installed when creating a missing default org.
  pub timeout_ceiling: TimeoutCeiling,
}

impl EngineBootstrapReq<'_> {
  /// Builds an in-memory single-engine [`OrgSnapshot`] matching this request.
  #[must_use]
  pub fn into_snapshot(&self, org_id: OrgId) -> OrgSnapshot {
    let mut enabled = EnabledEngineSet::NONE;
    enabled.insert(self.engine);
    OrgSnapshot {
      meta: OrgMeta {
        org_id,
        name: LocalHipStr::from(self.org_name),
        timeout_ceiling: self.timeout_ceiling,
        max_conn: 0,
        require_tls: false,
        suspended: false,
        enabled_engine_set: enabled,
      },
      commit_ts: Tso::ZERO,
      allocation_li: vec![EngineAllocation::new(
        org_id,
        self.engine,
        self.keyspace_id.get(),
        0,
      )],
      role_li: vec![self.role(org_id, DEFAULT_ROLE_ID)],
      acl_li: Vec::new(),
      binding_li: Vec::new(),
      user_li: Vec::new(),
      grant_li: Vec::new(),
    }
  }

  /// Builds the [`OrgRole`] descriptor for `org_id` and `role_id`.
  fn role(&self, org_id: OrgId, role_id: RoleId) -> OrgRole {
    OrgRole {
      user_id: None,
      org_id,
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

/// Derives the deterministic org identifier matching PostgreSQL seeding.
#[must_use]
pub fn seed_org_id(name: &str) -> OrgId {
  let mut raw = Vec::with_capacity("org@".len() + name.len());
  raw.extend_from_slice(b"org@");
  raw.extend_from_slice(name.as_bytes());
  OrgId::new((hash64(&raw) & 0x7fff_ffff_ffff_ffff).max(1))
}

/// Picks the lowest free role identifier for the default role.
///
/// `RoleId(1)` is only a preference: an operator may already have used it for
/// another role, so the probe walks a deterministic window from it upward.
async fn default_role_id<B: KvClient + 'static, R: OrgMetaRecorder>(
  store: &TiKvOrgStore<B, R>,
  org_id: OrgId,
  engine: EngineKind,
  budget: TimeoutBudget,
) -> Result<RoleId> {
  let id_li = store
    .role_id_in_window(
      org_id,
      engine,
      DEFAULT_ROLE_ID,
      DEFAULT_ROLE_ID_PROBE_CNT,
      budget,
    )
    .await?;
  let mut used = [false; DEFAULT_ROLE_ID_PROBE_CNT as usize];
  for role_id in id_li {
    let Some(offset) = role_id.get().checked_sub(DEFAULT_ROLE_ID.get()) else {
      continue;
    };
    if let Ok(slot) = usize::try_from(offset)
      && let Some(entry) = used.get_mut(slot)
    {
      *entry = true;
    }
  }
  if let Some(offset) = used.iter().position(|taken| !*taken) {
    return Ok(RoleId::new(DEFAULT_ROLE_ID.get() + offset as u64));
  }
  Err(Error::InvalidRole {
    reason: "no free default role identifier",
  })
}

/// Performs one idempotent bootstrap pass without overwriting existing rows.
async fn bootstrap_once<B: KvClient + 'static, R: OrgMetaRecorder>(
  store: &TiKvOrgStore<B, R>,
  req: &EngineBootstrapReq<'_>,
) -> Result<OrgId> {
  let budget = TimeoutBudget::empty();
  let meta = OrgMeta {
    org_id: seed_org_id(req.org_name),
    name: LocalHipStr::from(req.org_name.to_owned()),
    timeout_ceiling: req.timeout_ceiling,
    max_conn: 0,
    require_tls: false,
    suspended: false,
    enabled_engine_set: EnabledEngineSet::ALL,
  };
  let org_id = store.ensure_org(&meta, budget).await?.org_id;
  let allocation = EngineAllocation::new(org_id, req.engine, req.keyspace_id.get(), 0);
  store.ensure_allocation(&allocation, budget).await?;
  if store
    .get_role_by_name(org_id, req.engine, req.role_name, budget)
    .await?
    .is_some()
  {
    return Ok(org_id);
  }
  let role_id = default_role_id(store, org_id, req.engine, budget).await?;
  let role = req.role(org_id, role_id);
  match store.create_role(&role, budget).await {
    Ok(_) => Ok(org_id),
    // A sibling may claim the same name or the probed identifier between the
    // check and the commit. A present default role means the goal is reached;
    // otherwise the retry re-probes the namespace.
    Err(err @ Error::RoleExists { .. }) => {
      if store
        .get_role_by_name(org_id, req.engine, req.role_name, budget)
        .await?
        .is_some()
      {
        Ok(org_id)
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
  err.is_retryable() || matches!(err, Error::RoleExists { .. } | Error::Timeout(_))
}

/// Sleeps one bounded, randomly jittered delay before the next attempt to
/// spread concurrent cores and nodes instead of waking in lockstep.
async fn backoff(attempt: u32) {
  sleep(BOOTSTRAP_BACKOFF.delay(attempt)).await;
}

/// Idempotently seeds the default org, allocation, and login role in `<prefix>_sys`.
///
/// `is_stopped` is polled before every attempt and after every backoff, so a
/// shutting-down core abandons the bootstrap instead of waiting out its budget.
///
/// # Errors
///
/// Returns the first fatal control-plane error, [`Error::Canceled`] once
/// `is_stopped` returns `true`, or the last retryable error when the attempt
/// budget ends.
pub async fn bootstrap_default_engine<B: KvClient + 'static, R: OrgMetaRecorder>(
  store: &TiKvOrgStore<B, R>,
  req: &EngineBootstrapReq<'_>,
  is_stopped: impl Fn() -> bool,
) -> Result<OrgId> {
  let mut attempt = 0;
  loop {
    if is_stopped() {
      return Err(Error::Canceled);
    }
    match bootstrap_once(store, req).await {
      Ok(org_id) => return Ok(org_id),
      Err(err) if attempt + 1 < BOOTSTRAP_ATTEMPT_CNT && retryable(&err) => {
        backoff(attempt).await;
        attempt += 1;
      }
      Err(err) => return Err(err),
    }
  }
}
