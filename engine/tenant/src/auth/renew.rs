//! Heartbeat renewal and re-fencing of the durable slices held by active
//! connections.
//!
//! The synchronous login path renews a slice only when the login refreshes the
//! same scope, so a long-lived connection could otherwise outlive its grant.
//! The infra core calls [`TenantPlane::renew_active_lease_li`] periodically: it
//! renews live slices close to expiry and re-reserves an expired slice under the
//! cross-node fence instead of silently extending a grant.

use anydb_base::{TimeoutBudget, guarded};
use hio_sync::AbortToken;

use super::{LEASE_RENEW_MARGIN_MS, LEASE_TTL_MS, TenantPlane};
use crate::{
  error::{Error, Result},
  key::ConnLeaseScope,
  lookup::TenantLoader,
  model::ConnLeaseSlice,
  quota::{conn_limit_to_cap, lease_step},
  tikv::{ConnLeaseStore, LeaseReq},
};

impl<L: TenantLoader, S: ConnLeaseStore> TenantPlane<L, S> {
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

  /// Renews or re-fences every durable slice of an active scope.
  ///
  /// Returns how many slices were renewed or re-reserved. A slice that already
  /// expired, or that another node swept, is never extended in place: the
  /// plane re-reserves it under the same CAS fence that guards `reserve_slice`,
  /// so the cluster-wide cap is recomputed before local connections may continue.
  pub async fn renew_active_lease_li(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    let now_ms = self.refresh_now(budget, abort).await?;
    let active_li: Vec<ConnLeaseScope> = self
      .conn
      .borrow()
      .iter()
      .filter(|(_, slot)| slot.used > 0)
      .map(|(scope, _)| *scope)
      .collect();
    let mut renewed = 0_usize;
    for scope in active_li {
      if abort.is_aborted() {
        return Err(Error::Canceled);
      }
      let _lead = self.acquire_lease_flight(scope, budget, abort).await?;
      // The last connection of this scope may have been released while this
      // task queued behind the flight; nothing is left to renew.
      let (used, current) = {
        let conn = self.conn.borrow();
        let slot = conn.get(&scope);
        (
          slot.map_or(0, |slot| slot.used),
          slot.and_then(|slot| slot.slice),
        )
      };
      if used == 0 {
        continue;
      }
      if let Some(slice) = current {
        if slice.is_live(now_ms)
          && slice.expires_at_ms.saturating_sub(now_ms) > LEASE_RENEW_MARGIN_MS
        {
          continue;
        }
        match guarded(
          self.store.renew_slice(&slice, LEASE_TTL_MS, budget),
          budget,
          abort,
        )
        .await
        {
          Ok(fresh) => {
            self.install_slice(scope, fresh);
            renewed = renewed.saturating_add(1);
            continue;
          }
          // An expired slice must never be extended without the fence.
          Err(error) => match Error::from(error) {
            Error::LeaseLost => {}
            error => return Err(error),
          },
        }
      }
      // Only a slice that must be re-reserved needs the snapshot cap. A layer
      // that became unlimited no longer owns its old grant, so that grant is
      // released instead of being dropped from the local map.
      let Some(cap) = self.active_scope_cap(scope)? else {
        if let Some(slice) = current {
          self
            .release_slice_confirmed(scope, slice, budget, abort)
            .await?;
        }
        continue;
      };
      let req = LeaseReq {
        scope,
        node_id: self.node_id,
        owner_id: self.owner_id,
        min_granted: used.max(1),
        max_granted: lease_step(cap).max(used),
        ttl_ms: LEASE_TTL_MS,
        global_cap: cap,
      };
      let Some(slice) = guarded(self.store.reserve_slice(req, budget), budget, abort).await? else {
        return Err(Error::LeaseLost);
      };
      self.install_slice(scope, slice);
      renewed = renewed.saturating_add(1);
    }
    Ok(renewed)
  }

  /// Cluster-wide cap of one active scope, or `None` when the layer is
  /// unlimited and therefore owns no durable slice.
  ///
  /// The resident snapshot is authoritative; a missing snapshot means the
  /// plane can no longer prove its grant and reports the slice as lost. A
  /// database cap is only known from the login that opened the connection, so
  /// the value recorded with the slice is used for that layer.
  fn active_scope_cap(&self, scope: ConnLeaseScope) -> Result<Option<u32>> {
    let tenant_id = scope.tenant_id();
    let entry = self
      .cache
      .snapshot(tenant_id)
      .or_else(|| self.cache.identity_tenant(tenant_id))
      .ok_or(Error::LeaseLost)?;
    let cap = match scope {
      ConnLeaseScope::Tenant { .. } => Some(entry.snapshot().meta.max_conn),
      ConnLeaseScope::Engine { engine, .. } => entry
        .allocation(engine)
        .map(|allocation| allocation.max_conn)
        .or_else(|| {
          self
            .cache
            .identity_engine(tenant_id, engine)
            .and_then(|scoped| {
              scoped
                .allocation(engine)
                .map(|allocation| allocation.max_conn)
            })
        }),
      ConnLeaseScope::Database { .. } => self
        .conn
        .borrow()
        .get(&scope)
        .map(|slot| slot.cap)
        .filter(|cap| *cap > 0),
      ConnLeaseScope::Role {
        engine, role_id, ..
      } => entry
        .role_by_id(engine, role_id)
        .and_then(|role| conn_limit_to_cap(role.conn_limit))
        .or_else(|| {
          self
            .cache
            .identity_by_id(tenant_id, engine, role_id)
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
