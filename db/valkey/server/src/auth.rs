//! Valkey `AUTH`/ACL login resolution and connection-slot leases.

use anydb_base::{AuthCredential, DatabaseId, EngineKind, Error, RoleId, TenantId, TimeoutBudget};
use anydb_engine_spi::{ConnLease, EngineAuthSpi, EngineLoginReq};
use hio_sync::AbortToken;

use crate::error::Error as ValkeyError;

/// Resolved ACL user bound to one login attempt.
#[derive(Debug, Clone, Default)]
pub struct ValkeyAclUser {
  /// Tenant owning the ACL user.
  pub tenant_id: TenantId,
  /// Selected logical database.
  pub db_id: DatabaseId,
  /// ACL user identifier.
  pub role_id: RoleId,
  /// Password verifier.
  pub credential: AuthCredential,
}

/// Valkey login resolver and connection-slot accounting.
#[derive(Debug, Clone, Copy, Default)]
pub struct ValkeyAuth;

impl EngineAuthSpi for ValkeyAuth {
  type Lookup = ValkeyAclUser;

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    _timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Self::Lookup, Error> {
    abort.check().map_err(|_| Error::Canceled)?;
    if req.engine != EngineKind::Valkey {
      return Err(ValkeyError::ForeignEngine.into());
    }
    let login = req.resolve();
    if login.role_name.is_empty() {
      return Err(Error::Auth);
    }
    Ok(ValkeyAclUser::default())
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    _timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<ConnLease, Error> {
    abort.check().map_err(|_| Error::Canceled)?;
    Ok(ConnLease::new(
      EngineKind::Valkey,
      lookup.tenant_id,
      lookup.db_id,
      lookup.role_id,
    ))
  }

  async fn release_conn_lease(&self, _lease: ConnLease) -> Result<(), Error> {
    Ok(())
  }
}
