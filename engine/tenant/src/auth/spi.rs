//! Static [`EngineAuthSpi`] implementation of one per-core tenant plane.
//!
//! A login first probes the resident snapshot. Only a genuine local miss
//! consults the negative cache and triggers a reload, so a negative-cache entry
//! can never shadow a snapshot that another task already installed.

use core::result::Result as CoreResult;

use anydb_base::{Error as BaseError, TimeoutBudget};
use anydb_engine_spi::{ConnLease, EngineAuthSpi, EngineLoginReq};
use hio_sync::AbortToken;

use super::TenantPlane;
use crate::{
  error::Error,
  lookup::{AuthLookup, TenantLoader},
  quota::lease_scope_slot,
  tikv::ConnLeaseStore,
};

impl<L: TenantLoader, S: ConnLeaseStore> EngineAuthSpi for TenantPlane<L, S> {
  type Lookup = AuthLookup;

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> CoreResult<Self::Lookup, BaseError> {
    if abort.is_aborted() {
      return Err(BaseError::Canceled);
    }
    match self.resolve_login(req) {
      Ok(lookup) => Ok(lookup),
      Err(Error::TenantNotResident) => {
        // The resident probe wins over any negative-cache hint: a name that
        // resolves locally must never be reported as unknown.
        let resolved = req.resolve();
        if let Some(name) = resolved.tenant_name
          && self.cache.is_absent(name)
        {
          return Err(Error::UnknownTenant.into());
        }
        self
          .reload_login(req, timeout, abort)
          .await
          .map_err(BaseError::from)
      }
      Err(error) => Err(error.into()),
    }
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> CoreResult<ConnLease, BaseError> {
    if abort.is_aborted() {
      return Err(BaseError::Canceled);
    }
    match self.acquire_with_lookup(lookup, timeout, abort).await {
      Ok(lease) => Ok(lease),
      Err(Error::TenantNotResident) => self
        .reload_conn(lookup, timeout, abort)
        .await
        .map_err(BaseError::from),
      Err(error) => Err(error.into()),
    }
  }

  async fn release_conn_lease(&self, lease: ConnLease) -> CoreResult<(), BaseError> {
    let scope_slot = lease_scope_slot(
      lease.engine(),
      lease.tenant_id(),
      lease.db_id(),
      lease.role_id(),
    );
    self.release_conn(lease)?;
    let release_li = {
      let conn = self.conn.borrow();
      let mut release_li = Vec::new();
      for scope in scope_slot {
        if conn.get(&scope).is_none_or(|slot| slot.used == 0) {
          release_li.push(scope);
        }
      }
      release_li
    };
    for scope in release_li {
      let _lead = self.acquire_lease_flight_unbounded(scope).await;
      // A fresh connection may have re-entered this scope, or pinned it while
      // awaiting another quota layer; the slice it reserved must survive.
      {
        let conn = self.conn.borrow();
        let Some(slot) = conn.get(&scope) else {
          continue;
        };
        if slot.used > 0 || slot.pin > 0 {
          continue;
        }
      }
      // Keep the slice for the disconnect grace so an immediate reconnect
      // reuses the grant instead of reserving and releasing it again.
      if self.defer_release(scope) {
        continue;
      }
      let slice = {
        let mut conn = self.conn.borrow_mut();
        let Some(slot) = conn.get_mut(&scope) else {
          continue;
        };
        slot.cap = 0;
        slot.slice.take()
      };
      let Some(slice) = slice else {
        continue;
      };
      match self
        .store
        .release_slice(&slice, TimeoutBudget::empty())
        .await
      {
        Ok(()) | Err(Error::LeaseLost) => {}
        Err(error) => return Err(error.into()),
      }
    }
    Ok(())
  }
}
