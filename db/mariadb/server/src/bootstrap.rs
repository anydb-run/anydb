//! Idempotent cluster-wide MariaDB default-tenant and database bootstrap.
//!
//! Parallel worker cores and compute nodes converge on the same persisted
//! tenant, MariaDB allocation, default `anydb` role, and initial `anydb`
//! database without overwriting operator credentials.

use core::time::Duration;

use anydb_base::{
  AuthCredential, EngineKind, Error as BaseError, KeyspaceId, RoleScope, TenantId, TimeoutBudget,
  TimeoutCeiling,
};
use anydb_kv::KvClient;
use anydb_mariadb_proto::sha1_digest;
use anydb_net::Shutdown;
use anydb_tenant::{DEFAULT_ROLE_OID, EngineBootstrapReq, bootstrap_default_engine};
use hio::time::sleep;

use crate::{Error, MariaDbTenantStore, Result, engine::MariaDbEngine};

/// Default MariaDB login role name.
pub const DEFAULT_MARIADB_ROLE: &str = "anydb";
/// Default MariaDB database created on bootstrap.
pub const DEFAULT_MARIADB_DATABASE: &str = "anydb";

/// Maximum attempts granted when sibling cores race to create the default database.
const DB_ATTEMPT_CNT: u32 = 16;
/// Delay between concurrent database bootstrap retries, in milliseconds.
const DB_RETRY_DELAY_MS: u64 = 25;

/// Deployment parameters for seeding the default MariaDB tenant and role.
pub struct MariaDbBootstrapReq<'a> {
  /// Default tenant routing name when the client omits a tenant prefix.
  pub tenant_name: &'a str,
  /// TiKV API v2 keyspace identifier backing MariaDB data keys.
  pub keyspace_id: KeyspaceId,
  /// Initial login role name.
  pub role_name: &'a str,
  /// Startup password hashed into `AuthCredential::MysqlNative`.
  pub password: &'a str,
  /// Hard timeout ceiling installed when creating a missing default tenant.
  pub timeout_ceiling: TimeoutCeiling,
}

/// Computes the `mysql_native_password` double-SHA1 credential for `password`.
#[must_use]
pub fn mysql_native_credential(password: &str) -> AuthCredential {
  let stage1 = sha1_digest(password.as_bytes());
  let stage2 = sha1_digest(&stage1);
  AuthCredential::MysqlNative(stage2)
}

/// Idempotently seeds the default MariaDB tenant, allocation, and role in `<prefix>_sys`.
///
/// # Errors
///
/// Returns [`Error::Auth`] when `req.password` is empty, [`BaseError::Canceled`]
/// once `stop` is hit, or the control-plane error.
pub async fn bootstrap_default_mariadb<B: KvClient + 'static>(
  store: &MariaDbTenantStore<B>,
  req: &MariaDbBootstrapReq<'_>,
  stop: &Shutdown,
) -> Result<TenantId> {
  if req.password.is_empty() {
    return Err(Error::Auth);
  }
  let engine_req = EngineBootstrapReq {
    engine: EngineKind::MariaDb,
    tenant_name: req.tenant_name,
    keyspace_id: req.keyspace_id,
    role_name: req.role_name,
    role_oid: DEFAULT_ROLE_OID,
    role_scope: RoleScope::TenantAdmin,
    credential: mysql_native_credential(req.password),
    can_create_db: true,
    can_create_role: true,
    timeout_ceiling: req.timeout_ceiling,
  };
  bootstrap_default_engine(store, &engine_req, || stop.hit())
    .await
    .map_err(|err| Error::Base(err.to_base()))
}

/// Idempotently ensures `db_name` exists for `tenant_id` in the MariaDB catalog.
///
/// # Errors
///
/// Returns [`BaseError::Canceled`] once `stop` is hit or the last catalog error.
pub async fn ensure_default_database<B: KvClient>(
  engine: &MariaDbEngine<B>,
  tenant_id: TenantId,
  db_name: &str,
  stop: &Shutdown,
) -> Result<()> {
  for attempt in 0..DB_ATTEMPT_CNT {
    if stop.hit() {
      return Err(Error::Base(BaseError::Canceled));
    }
    let budget = TimeoutBudget::empty();
    match engine.ensure_database(tenant_id, db_name, budget).await {
      Ok(_) => return Ok(()),
      Err(err) => {
        if engine.ensure_tenant(tenant_id, budget).await.is_ok()
          && engine.database(tenant_id, db_name).is_some()
        {
          return Ok(());
        }
        if attempt + 1 >= DB_ATTEMPT_CNT {
          return Err(Error::Protocol(match err.code {
            1007 => "default MariaDB database creation raced",
            _ => "failed to initialize default MariaDB database",
          }));
        }
        sleep(Duration::from_millis(DB_RETRY_DELAY_MS)).await;
      }
    }
  }
  Ok(())
}
