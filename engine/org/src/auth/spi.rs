//! Static [`EngineAuthSpi`] implementation of one per-core org plane.
//!
//! A login first probes the resident snapshot. Only a genuine local miss
//! consults the negative cache and triggers a reload, so a negative-cache entry
//! can never shadow a snapshot that another task already installed.

use core::result::Result as CoreResult;

use anydb_base::{Error as BaseError, TimeoutBudget, guarded, guarded_wait};
use anydb_engine_spi::{ConnLease, EngineAuthSpi, EngineLoginReq};
use hio_sync::AbortToken;
use hipstr::LocalHipStr;

use super::{OrgPlane, RELOAD_RETRY, idle::release_budget};
use crate::{
  error::{Error, Result},
  key::ConnLeaseScope,
  lookup::{AuthLookup, OrgLoader, build_lookup},
  quota::lease_scope_slot,
  store::ConnLeaseStore,
};

impl<L: OrgLoader, S: ConnLeaseStore> OrgPlane<L, S> {
  /// Resolves one login and selects the verifier admitted for `peer_host`.
  ///
  /// This is the single host-aware entry shared by protocol engines: the cached
  /// ACL rows of the authenticated role decide which verifier may serve the
  /// peer address. A role without a restricted ACL keeps its base credential; a
  /// restricted role with no matching pattern is rejected instead of falling
  /// back to an unrestricted verifier. IPv4-mapped IPv6 peers are normalized by
  /// the shared host matcher.
  ///
  /// # Errors
  ///
  /// Returns [`BaseError::Auth`] when no ACL admits `peer_host`, and otherwise
  /// the same failures as [`EngineAuthSpi::resolve_auth`].
  pub async fn resolve_with_host(
    &self,
    req: &EngineLoginReq<'_>,
    peer_host: Option<&str>,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> CoreResult<AuthLookup, BaseError> {
    let mut lookup = EngineAuthSpi::resolve_auth(self, req, timeout, abort).await?;
    let credential = lookup
      .credential_for_host(peer_host)
      .cloned()
      .ok_or(BaseError::Auth)?;
    lookup.credential = credential;
    Ok(lookup)
  }

  /// Releases the idle slice of one scope after taking its lease flight.
  ///
  /// The local handle is only cleared by the confirmed-release path, so a
  /// timeout, backend failure or cancellation keeps the quota handle for a
  /// later retry instead of leaking the cluster grant.
  async fn release_idle_scope(
    &self,
    scope: ConnLeaseScope,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    let _lead = self.acquire_lease_flight(scope, budget, abort).await?;
    // A fresh connection may have re-entered this scope, or pinned it while
    // awaiting another quota layer; the slice it reserved must survive.
    let reentered = {
      let conn = self.conn.borrow();
      conn
        .get(&scope)
        .is_none_or(|slot| slot.used > 0 || slot.pin > 0)
    };
    if reentered {
      return Ok(());
    }
    // Keep the slice for the disconnect grace so an immediate reconnect
    // reuses the grant instead of reserving and releasing it again.
    if self.defer_release(scope) {
      return Ok(());
    }
    let slice = {
      let mut conn = self.conn.borrow_mut();
      let slot = conn.entry(scope).or_default();
      // No await separated the checks above, so the slot cannot have changed.
      let slice = slot.slice;
      if slice.is_some() {
        slot.releasing = true;
      }
      slice
    };
    let Some(slice) = slice else {
      self.drop_idle_slot(scope);
      return Ok(());
    };
    self
      .release_slice_confirmed(scope, slice, budget, abort)
      .await?;
    Ok(())
  }

  /// Resolves one cold login from the identity closure of its role.
  ///
  /// The scoped loader reads only the org row, the allocation and binding
  /// of the request engine, the named role and that role's ACLs. The result is
  /// installed only after the whole closure decoded successfully, so a failed
  /// or cancelled page never publishes a half authorization.
  async fn resolve_identity(
    &self,
    req: &EngineLoginReq<'_>,
    org_name: &str,
    role_name: &str,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<AuthLookup> {
    let hook = self.identity.as_ref().ok_or(Error::OrgNotResident)?;
    let key = (
      LocalHipStr::from(org_name),
      req.engine,
      LocalHipStr::from(role_name),
    );
    let flight = &self.cache.identity_flight;
    for _ in 0..RELOAD_RETRY {
      if abort.is_aborted() {
        return Err(Error::Canceled);
      }
      if self.cache.is_absent(org_name) {
        return Err(Error::UnknownOrg);
      }
      if let Some(entry) = self.cache.identity_entry(org_name, req.engine, role_name) {
        return build_lookup(&entry, req, role_name);
      }
      let observed = self.cache.observe_name(org_name);
      let Some(lead) = flight.enter(key.clone()) else {
        guarded_wait(flight.wait(&key), budget, abort).await?;
        if let Some(entry) = self.cache.identity_entry(org_name, req.engine, role_name) {
          return build_lookup(&entry, req, role_name);
        }
        continue;
      };
      let loaded = guarded(
        (hook.load)(&self.loader, org_name, req.engine, role_name, budget),
        budget,
        abort,
      )
      .await;
      match loaded {
        Err(error) => return Err(error.into()),
        Ok(None) => {
          if !self.cache.mark_absent_if_fresh(org_name, observed) {
            drop(lead);
            continue;
          }
          return Err(Error::UnknownOrg);
        }
        Ok(Some(snapshot)) => {
          let installed = self.cache.install_identity_if_fresh(snapshot, observed);
          drop(lead);
          let Some(entry) = installed else {
            continue;
          };
          return build_lookup(&entry, req, role_name);
        }
      }
    }
    Err(Error::OrgNotResident)
  }

  /// Rejects an expired role against the cluster-bound monotonic clock.
  async fn ensure_role_live(
    &self,
    lookup: AuthLookup,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> CoreResult<AuthLookup, BaseError> {
    let Some(until) = lookup.valid_until_us else {
      return Ok(lookup);
    };
    let now_ms = self.monotonic_now(budget, abort).await.map_err(BaseError::from)?;
    if until <= now_ms.saturating_mul(1_000) {
      return Err(BaseError::Auth);
    }
    Ok(lookup)
  }
}

impl<L: OrgLoader, S: ConnLeaseStore> EngineAuthSpi for OrgPlane<L, S> {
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
    let lookup = match self.resolve_login(req) {
      Ok(lookup) => Ok(lookup),
      Err(Error::OrgNotResident) => {
        // The resident probe wins over any negative-cache hint: a name that
        // resolves locally must never be reported as unknown.
        let resolved = req.resolve();
        if let Some(name) = resolved.org_name
          && self.cache.is_absent(name)
        {
          return Err(Error::UnknownOrg.into());
        }
        let Some(org_name) = resolved.org_name else {
          return Err(Error::UnknownOrg.into());
        };
        if let Some(entry) = self
          .cache
          .identity_entry(org_name, req.engine, resolved.role_name)
        {
          build_lookup(&entry, req, resolved.role_name).map_err(BaseError::from)
        } else if self.identity.is_some() {
          self
            .resolve_identity(req, org_name, resolved.role_name, timeout, abort)
            .await
            .map_err(BaseError::from)
        } else {
          self
            .reload_login(req, timeout, abort)
            .await
            .map_err(BaseError::from)
        }
      }
      Err(error) => Err(error.into()),
    }?;
    self.ensure_role_live(lookup, timeout, abort).await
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
      Err(Error::OrgNotResident) => self
        .reload_conn(lookup, timeout, abort)
        .await
        .map_err(BaseError::from),
      Err(error) => Err(error.into()),
    }
  }

  async fn release_conn_lease(&self, lease: ConnLease) -> CoreResult<(), BaseError> {
    let scope_slot = lease_scope_slot(
      lease.engine(),
      lease.org_id(),
      lease.db_id(),
      lease.role_id(),
    );
    // Only the layers this connection counted may release an idle slice. An
    // unlimited layer acquired earlier must never flush a grant that a newer
    // finite connection now owns.
    let counted = lease.counted_layers();
    self.release_conn(lease)?;
    let release_li = {
      let conn = self.conn.borrow();
      let mut release_li = Vec::new();
      for (layer, scope) in scope_slot.into_iter().enumerate() {
        if !counted[layer] {
          continue;
        }
        // A scope that never held a counter or a slice owns no row at all, so
        // there is nothing to release and no grace row may be created for it.
        if conn.get(&scope).is_some_and(|slot| slot.used == 0) {
          release_li.push(scope);
        }
      }
      release_li
    };
    let abort = self.release_abort.token();
    // Every scope is attempted before the first failure is reported, and each
    // attempt owns its own bound, so one stuck layer can never strand the
    // slices of the remaining layers.
    let mut failure: Option<Error> = None;
    for scope in release_li {
      if let Err(error) = self
        .release_idle_scope(scope, release_budget(), &abort)
        .await
      {
        failure.get_or_insert(error);
      }
    }
    match failure {
      Some(error) => Err(error.into()),
      None => Ok(()),
    }
  }
}
