//! Oracle TNS login resolution and connection-slot leases.

use anydb_base::{AuthCredential, DatabaseId, EngineKind, Error, RoleId, TenantId, TimeoutBudget};
use anydb_engine_spi::{ConnLease, EngineAuthSpi, EngineLoginReq};
use hio_sync::AbortToken;

use crate::error::Error as OracleError;

/// Resolved Oracle user bound to one login attempt.
#[derive(Debug, Clone, Default)]
pub struct OracleUser {
  /// Tenant owning the user.
  pub tenant_id: TenantId,
  /// Selected pluggable database.
  pub db_id: DatabaseId,
  /// Oracle user identifier.
  pub role_id: RoleId,
  /// Password verifier.
  pub credential: AuthCredential,
}

/// Oracle login resolver and connection-slot accounting.
#[derive(Debug, Clone, Copy, Default)]
pub struct OracleAuth;

impl EngineAuthSpi for OracleAuth {
  type Lookup = OracleUser;

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    _timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Self::Lookup, Error> {
    abort.check().map_err(|_| Error::Canceled)?;
    if req.engine != EngineKind::Oracle {
      return Err(OracleError::ForeignEngine.into());
    }
    let login = req.resolve();
    if login.role_name.is_empty() {
      return Err(Error::Auth);
    }
    Ok(OracleUser::default())
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    _timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<ConnLease, Error> {
    abort.check().map_err(|_| Error::Canceled)?;
    Ok(ConnLease::new(
      EngineKind::Oracle,
      lookup.tenant_id,
      lookup.db_id,
      lookup.role_id,
    ))
  }

  async fn release_conn_lease(&self, _lease: ConnLease) -> Result<(), Error> {
    Ok(())
  }
}
