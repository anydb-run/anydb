//! Login must not report a failover-window storage failure as a bad password.

use anydb_base::{DatabaseId, Error as BaseError, TenantId, TimeoutKind};
use anydb_catalog::Error as CatalogError;
use anydb_kv::KvError;
use anydb_pg_engine::auth::resolve_auth_error;
use anydb_runtime::Error as RuntimeError;
use anydb_tenant::Error as TenantError;

type TestResult = Result<(), String>;

#[test]
fn missing_identity_maps_to_auth() {
  assert!(matches!(
    resolve_auth_error(RuntimeError::Tenant(Box::new(TenantError::UnknownTenant))),
    BaseError::Auth
  ));
  assert!(matches!(
    resolve_auth_error(RuntimeError::Tenant(Box::new(
      TenantError::RoleNotAuthorized
    ))),
    BaseError::Auth
  ));
  assert!(matches!(
    resolve_auth_error(RuntimeError::Catalog(Box::new(
      CatalogError::DatabaseNotFound {
        tenant_id: TenantId::new(1),
        db_id: DatabaseId::new(2),
      }
    ))),
    BaseError::Auth
  ));
}

#[test]
fn transient_storage_failures_keep_their_semantics() -> TestResult {
  let timeout = resolve_auth_error(RuntimeError::Tenant(Box::new(TenantError::Timeout(
    TimeoutKind::Statement,
  ))));
  assert!(
    matches!(timeout, BaseError::Timeout(TimeoutKind::Statement)),
    "a tenant read deadline must stay a timeout"
  );
  assert!(matches!(
    resolve_auth_error(RuntimeError::Tenant(Box::new(TenantError::Canceled))),
    BaseError::Canceled
  ));
  assert!(matches!(
    resolve_auth_error(RuntimeError::Kv(Box::new(KvError::Timeout(
      TimeoutKind::Lock
    )))),
    BaseError::Timeout(TimeoutKind::Lock)
  ));
  assert!(matches!(
    resolve_auth_error(RuntimeError::Kv(Box::new(KvError::Conflict))),
    BaseError::Conflict
  ));
  assert!(
    matches!(
      resolve_auth_error(RuntimeError::Tenant(Box::new(
        TenantError::TenantNotResident
      ))),
      BaseError::Protocol(_)
    ),
    "a local cache miss is not an authentication failure"
  );
  Ok(())
}
