//! Idempotent cluster-wide Valkey default-tenant bootstrap over `<prefix>_sys`.
//!
//! Parallel worker cores and compute nodes converge on the same persisted
//! tenant, Valkey allocation, and `default` role without overwriting operator
//! credentials or relying on any in-memory snapshot shadow.

use core::time::Duration;

use anydb_base::{
  AuthCredential, EngineKind, Error as BaseError, KeyspaceId, RoleId, RoleScope, TenantId,
  TimeoutBudget, TimeoutCeiling,
};
use anydb_kv::KvClient;
use anydb_tenant::{EnabledEngineSet, EngineAllocation, TenantLoader, TenantMeta, TenantRole};
use hio::time::sleep;
use hipstr::LocalHipStr;
use ihash::hash64;

use crate::{Result, ValkeyTenantStore, sha256};

/// Maximum bootstrap attempts granted when sibling cores or nodes race at startup.
const BOOTSTRAP_ATTEMPT_CNT: usize = 16;
/// Backoff between conflicting bootstrap transactions.
const BOOTSTRAP_RETRY_DELAY: Duration = Duration::from_millis(200);
/// Default Valkey login role name.
const DEFAULT_ROLE_NAME: &str = "default";
/// Identifier of the persisted default Valkey role.
const DEFAULT_ROLE_ID: RoleId = RoleId::new(1);
/// Wire OID assigned to the default Valkey role.
const DEFAULT_ROLE_OID: u32 = 10;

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
fn seed_tenant_id(name: &str) -> TenantId {
  let mut raw = Vec::with_capacity("tenant@".len() + name.len());
  raw.extend_from_slice(b"tenant@");
  raw.extend_from_slice(name.as_bytes());
  TenantId::new((hash64(&raw) & 0x7fff_ffff_ffff_ffff).max(1))
}

/// Performs one idempotent bootstrap pass without overwriting existing rows.
async fn bootstrap_once<B: KvClient>(
  store: &ValkeyTenantStore<B>,
  req: &ValkeyBootstrapReq<'_>,
) -> Result<()> {
  let budget = TimeoutBudget::empty();
  let tenant_id = match TenantLoader::load_by_name(store, req.tenant_name, budget)
    .await
    .map_err(BaseError::from)?
  {
    Some(snapshot) => snapshot.meta.tenant_id,
    None => {
      let tenant_id = seed_tenant_id(req.tenant_name);
      let meta = TenantMeta {
        tenant_id,
        name: LocalHipStr::from(req.tenant_name.to_owned()),
        timeout_ceiling: req.timeout_ceiling,
        max_conn: 0,
        require_tls: false,
        enabled_engine_set: EnabledEngineSet::ALL,
      };
      store
        .upsert_tenant(&meta, budget)
        .await
        .map_err(BaseError::from)?;
      tenant_id
    }
  };
  let allocation = EngineAllocation::new(tenant_id, EngineKind::Valkey, req.keyspace_id.get(), 0);
  let _ = store
    .ensure_allocation(&allocation, budget)
    .await
    .map_err(BaseError::from)?;
  if store
    .get_role_by_name(tenant_id, EngineKind::Valkey, DEFAULT_ROLE_NAME, budget)
    .await
    .map_err(BaseError::from)?
    .is_none()
  {
    let credential = match req.password {
      Some(pw) if !pw.is_empty() => AuthCredential::ValkeySha256(sha256(pw.as_bytes())),
      _ => AuthCredential::None,
    };
    let role = TenantRole {
      tenant_id,
      role_id: DEFAULT_ROLE_ID,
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
    store
      .create_role(&role, budget)
      .await
      .map_err(BaseError::from)?;
  }
  Ok(())
}

/// Idempotently seeds the default Valkey tenant, allocation, and `default` role in `<prefix>_sys`.
///
/// # Errors
///
/// Returns the last control-plane error if concurrent bootstrap retries are exhausted.
pub async fn bootstrap_default_valkey<B: KvClient>(
  store: &ValkeyTenantStore<B>,
  req: &ValkeyBootstrapReq<'_>,
) -> Result<()> {
  let mut attempt = 1;
  loop {
    match bootstrap_once(store, req).await {
      Ok(()) => return Ok(()),
      Err(_) if attempt < BOOTSTRAP_ATTEMPT_CNT => {
        attempt += 1;
        sleep(BOOTSTRAP_RETRY_DELAY).await;
      }
      Err(err) => return Err(err),
    }
  }
}
