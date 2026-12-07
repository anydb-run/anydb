use anydb_base::{DatabaseId, EngineKind, Error, RoleId, TenantId, TimeoutBudget};
use anydb_engine_spi::{ConnLease, EngineAuthSpi, EngineLoginReq};
use hio_sync::AbortToken;

/// MariaDB login resolver and connection-slot accounting.
///
/// The concrete `'user'@'host'` catalogue lookup lands with the authentication
/// wave; this scaffold validates the engine binding and issues linear leases.
#[derive(Debug, Clone, Copy, Default)]
pub struct MariaDbAuth;

impl EngineAuthSpi for MariaDbAuth {
  type Lookup = EngineKind;

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    _timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Self::Lookup, Error> {
    abort.check().map_err(|_| Error::Canceled)?;
    if req.engine != EngineKind::MariaDb {
      return Err(Error::Protocol(
        "MariaDB listener received a foreign engine login",
      ));
    }
    Ok(EngineKind::MariaDb)
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    _timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<ConnLease, Error> {
    abort.check().map_err(|_| Error::Canceled)?;
    Ok(ConnLease::new(
      *lookup,
      TenantId::new(0),
      DatabaseId::new(0),
      RoleId::new(0),
    ))
  }

  async fn release_conn_lease(&self, _lease: ConnLease) -> Result<(), Error> {
    Ok(())
  }
}
