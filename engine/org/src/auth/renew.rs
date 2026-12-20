//! Reconciliation of legacy finite slices and active-scope bookkeeping.
//!
//! Normal acquisitions bind slice liveness directly to `SYS_NODE_LEASE`
//! (`expires_at_ms == u64::MAX`), so steady-state connections require zero
//! periodic `SYS_CONN_LEASE` RPCs. When a caller explicitly installs a finite
//! slice or loses a grant, [`OrgPlane::renew_active_lease_li`] reconciles only
//! those scopes while isolating per-scope failures and falling back to the
//! persisted `ConnSlot::cap` after an `OrgCache` eviction.

use anydb_base::{TimeoutBudget, guarded};
use hio_sync::AbortToken;

use super::{HEARTBEAT_LEASE_TTL_MS, LEASE_RENEW_MARGIN_MS, OrgPlane};
use crate::{
  error::{Error, Result},
  key::ConnLeaseScope,
  lookup::OrgLoader,
  model::ConnLeaseSlice,
  quota::{conn_limit_to_cap, lease_step},
  tikv::{ConnLeaseStore, LeaseReq},
};

impl<L: OrgLoader, S: ConnLeaseStore> OrgPlane<L, S> {
  /// Number of quota scopes that currently hold at least one connection.
  #[inline]
  pub fn active_lease_cnt(&self) -> usize {
    self
      .conn
      .borrow()
      .values()
      .filter(|slot| slot.used > 0)
      .count()
  }

  /// Number of scopes currently waiting for a disconnect-grace release.
  #[inline]
  pub fn pending_grace_cnt(&self) -> usize {
    self
      .conn
      .borrow()
      .values()
      .filter(|slot| slot.release_at.is_some())
      .count()
  }

  /// Installs a freshly granted or renewed slice for one scope.
  ///
  /// Installing clears the in-flight release flag, so a retried acquisition
  /// after a cancelled release returns to the local fast path.
  pub(super) fn install_slice(&self, scope: ConnLeaseScope, slice: ConnLeaseSlice) {
    let mut conn = self.conn.borrow_mut();
    let slot = conn.entry(scope).or_default();
    slot.slice = Some(slice);
    slot.releasing = false;
  }

  /// Reconciles active scopes that do not yet carry a heartbeat-bound slice.
  ///
  /// Heartbeat-bound slices (`expires_at_ms == u64::MAX`) are skipped without
  /// issuing any TSO or TiKV RPC. Finite slices close to expiry are extended
  /// or re-reserved, and any per-scope failure is recorded without aborting
  /// the remaining scopes.
  pub async fn renew_active_lease_li(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    let active_li: Vec<ConnLeaseScope> = self
      .conn
      .borrow()
      .iter()
      .filter(|(_, slot)| {
        slot.used > 0
          && match slot.slice {
            None => true,
            Some(slice) => slice.expires_at_ms != HEARTBEAT_LEASE_TTL_MS,
          }
      })
      .map(|(scope, _)| *scope)
      .collect();
    if active_li.is_empty() {
      return Ok(0);
    }
    let now_ms = self.refresh_now(budget, abort).await?;
    let mut renewed = 0_usize;
    let mut failure: Option<Error> = None;
    for scope in active_li {
      if abort.is_aborted() {
        failure.get_or_insert(Error::Canceled);
        break;
      }
      match self.renew_one_scope(scope, now_ms, budget, abort).await {
        Ok(true) => renewed = renewed.saturating_add(1),
        Ok(false) => {}
        Err(error) => {
          failure.get_or_insert(error);
        }
      }
    }
    match failure {
      Some(error) => Err(error),
      None => Ok(renewed),
    }
  }

  /// Reconciles one active scope; `Ok(true)` counts a renewal or re-fence.
  async fn renew_one_scope(
    &self,
    scope: ConnLeaseScope,
    now_ms: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<bool> {
    let _lead = self.acquire_lease_flight(scope, budget, abort).await?;
    let (used, current) = {
      let conn = self.conn.borrow();
      let slot = conn.get(&scope);
      (
        slot.map_or(0, |slot| slot.used),
        slot.and_then(|slot| slot.slice),
      )
    };
    if used == 0 {
      return Ok(false);
    }
    let relayed = self.relay.borrow().is_some();
    if let Some(slice) = current {
      if slice.expires_at_ms == HEARTBEAT_LEASE_TTL_MS {
        return Ok(false);
      }
      if slice.is_live(now_ms)
        && slice.expires_at_ms.saturating_sub(now_ms) > LEASE_RENEW_MARGIN_MS
      {
        return Ok(false);
      }
      if !relayed {
        match guarded(
          self.store.renew_slice(&slice, HEARTBEAT_LEASE_TTL_MS, budget),
          budget,
          abort,
        )
        .await
        {
          Ok(fresh) => {
            self.install_slice(scope, fresh);
            return Ok(true);
          }
          // An expired slice must never be extended without the fence.
          Err(error) => match Error::from(error) {
            Error::LeaseLost => {}
            error => return Err(error),
          },
        }
      }
    }
    // Only a slice that must be re-reserved needs the cap. When `OrgCache`
    // evicted the org, the last known `ConnSlot::cap` keeps renewal alive
    // without triggering a `LeaseLost` cascade across sibling scopes.
    let Some(cap) = self.active_scope_cap(scope)? else {
      if let Some(slice) = current {
        self
          .release_slice_confirmed(scope, slice, budget, abort)
          .await?;
      }
      return Ok(false);
    };
    let req = LeaseReq {
      scope,
      node_id: self.node_id.get(),
      owner_id: self.owner_id,
      min_granted: used.max(1),
      max_granted: lease_step(cap).max(used),
      ttl_ms: HEARTBEAT_LEASE_TTL_MS,
      global_cap: cap,
    };
    let Some(slice) = guarded(self.relay_reserve(req, budget), budget, abort).await? else {
      return Err(Error::LeaseLost);
    };
    self.install_slice(scope, slice);
    Ok(true)
  }

  /// Cluster-wide cap of one active scope, or `None` when the layer is
  /// unlimited and therefore owns no durable slice.
  ///
  /// The resident snapshot is authoritative when present; if `OrgCache`
  /// evicted the org, the last known `ConnSlot::cap` is used instead of
  /// failing with `LeaseLost`.
  fn active_scope_cap(&self, scope: ConnLeaseScope) -> Result<Option<u32>> {
    let org_id = scope.org_id();
    let cached_slot_cap = self
      .conn
      .borrow()
      .get(&scope)
      .map(|slot| slot.cap)
      .filter(|cap| *cap > 0);
    let Some(entry) = self
      .cache
      .snapshot(org_id)
      .or_else(|| self.cache.identity_org(org_id))
    else {
      return cached_slot_cap.map(Some).ok_or(Error::LeaseLost);
    };
    let cap = match scope {
      ConnLeaseScope::Org { .. } => Some(entry.snapshot().meta.max_conn),
      ConnLeaseScope::Engine { engine, .. } => entry
        .allocation(engine)
        .map(|allocation| allocation.max_conn)
        .or_else(|| {
          self
            .cache
            .identity_engine(org_id, engine)
            .and_then(|scoped| {
              scoped
                .allocation(engine)
                .map(|allocation| allocation.max_conn)
            })
        }),
      ConnLeaseScope::Database { .. } => cached_slot_cap,
      ConnLeaseScope::Role {
        engine, role_id, ..
      } => entry
        .role_by_id(engine, role_id)
        .and_then(|role| conn_limit_to_cap(role.conn_limit))
        .or_else(|| {
          self
            .cache
            .identity_by_id(org_id, engine, role_id)
            .and_then(move |scoped| {
              scoped
                .role_by_id(engine, role_id)
                .and_then(|role| conn_limit_to_cap(role.conn_limit))
            })
        }),
    };
    Ok(cap.filter(|cap| *cap > 0))
  }
}
