//! Idle slice release, immediate shutdown flush and conn-map shrinking.

use core::time::Duration;
use std::time::Instant;

use anydb_base::{TimeoutBudget, guarded};
use hio_sync::AbortToken;
use ihash::HashMap;

use super::{
  TenantPlane,
  pin::{ConnSlot, FreshSlice},
};
use crate::{
  error::{Error, Result},
  key::ConnLeaseScope,
  lookup::TenantLoader,
  model::ConnLeaseSlice,
  tikv::ConnLeaseStore,
};

/// Deadline granted to one release that carries no caller budget.
const LEASE_RELEASE_TIMEOUT_MS: u64 = 5_000;

/// Bounded budget of one return that must outlive an aborted acquisition.
pub(super) fn release_budget() -> TimeoutBudget {
  TimeoutBudget::new(
    Instant::now().checked_add(Duration::from_millis(LEASE_RELEASE_TIMEOUT_MS)),
    None,
    None,
  )
}

impl<L: TenantLoader, S: ConnLeaseStore> TenantPlane<L, S> {
  /// Deletes every idle slice whose disconnect grace already elapsed.
  ///
  /// The infra core calls this periodically. A scope that a new connection
  /// re-entered cancels its pending release during acquisition, so the sweep only
  /// sees genuinely idle slices. A zero grace flushes a pending release on the
  /// next sweep instead of leaving it resident forever.
  pub async fn flush_disconnect_grace(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    let grace = self.grace_ms.get();
    let now = Instant::now();
    let expired_li: Vec<ConnLeaseScope> = {
      let conn = self.conn.borrow();
      conn
        .iter()
        .filter(|(_, slot)| {
          slot
            .release_at
            .is_some_and(|at| grace == 0 || now.duration_since(at).as_millis() as u64 >= grace)
        })
        .map(|(scope, _)| *scope)
        .collect()
    };
    let mut released = 0_usize;
    let mut failure: Option<Error> = None;
    for scope in expired_li {
      match self.flush_scope(scope, budget, abort).await {
        Ok(true) => released = released.saturating_add(1),
        Ok(false) => {}
        Err(error) => {
          failure.get_or_insert(error);
        }
      }
    }
    match failure {
      Some(error) => Err(error),
      None => Ok(released),
    }
  }

  /// Flushes one grace scope; `Ok(true)` counts a confirmed release.
  async fn flush_scope(
    &self,
    scope: ConnLeaseScope,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<bool> {
    let _lead = self.acquire_lease_flight(scope, budget, abort).await?;
    let slice = {
      let mut conn = self.conn.borrow_mut();
      let Some(slot) = conn.get_mut(&scope) else {
        return Ok(false);
      };
      // A reconnect may have cancelled the grace while this sweep queued.
      if slot.release_at.is_none() {
        return Ok(false);
      }
      if slot.used > 0 || slot.pin > 0 {
        slot.release_at = None;
        return Ok(false);
      }
      let slice = slot.slice;
      if slice.is_some() {
        slot.releasing = true;
      }
      slice
    };
    let Some(slice) = slice else {
      self.drop_idle_slot(scope);
      return Ok(false);
    };
    self
      .release_slice_confirmed(scope, slice, budget, abort)
      .await?;
    Ok(true)
  }

  /// Returns the slices a failed acquisition reserved but never counted.
  ///
  /// The scopes are fed through the same disconnect-grace path a normal release
  /// uses. Each scope is released only when nobody holds or pins it and it still
  /// carries the recorded generation, so a concurrent connection or a newer
  /// grant is never deleted. The seam is bounded and ignores the caller's
  /// aborted token, so a cancelled login still returns its grant.
  pub(super) async fn return_unused_li(&self, fresh: &FreshSlice) {
    let abort = self.release_abort.token();
    for (scope, slice) in fresh.iter() {
      if !self.schedule_unused(scope, slice) {
        continue;
      }
      // A failed return keeps the handle and the pending release, so the next
      // sweep retries it instead of leaking the cluster grant.
      let _ = self.flush_scope(scope, release_budget(), &abort).await;
    }
  }

  /// Schedules one unused slice for the disconnect sweep.
  fn schedule_unused(&self, scope: ConnLeaseScope, expected: ConnLeaseSlice) -> bool {
    let mut conn = self.conn.borrow_mut();
    let Some(slot) = conn.get_mut(&scope) else {
      return false;
    };
    if slot.used > 0 || slot.pin > 0 || slot.releasing || slot.slice != Some(expected) {
      return false;
    }
    slot.release_at = Some(Instant::now());
    true
  }

  /// Stops the plane and returns every resident durable slice immediately.
  ///
  /// Shutdown must not wait for the disconnect grace: the process is about to
  /// disappear, so its quota has to return to the cluster before the TTL fires.
  /// A lease another owner already replaced is counted as released.
  pub async fn stop(&self, budget: TimeoutBudget, abort: &AbortToken) -> Result<usize> {
    self.grace_ms.set(0);
    let scope_li: Vec<ConnLeaseScope> = self.conn.borrow().keys().copied().collect();
    let mut released = 0_usize;
    let mut failure: Option<Error> = None;
    for scope in scope_li {
      match self.stop_scope(scope, budget, abort).await {
        Ok(true) => released = released.saturating_add(1),
        Ok(false) => {}
        Err(error) => {
          failure.get_or_insert(error);
        }
      }
    }
    let mut conn = self.conn.borrow_mut();
    if conn.is_empty() {
      conn.shrink_to_fit();
    }
    drop(conn);
    match failure {
      Some(error) => Err(error),
      None => Ok(released),
    }
  }

  /// Flushes one shutdown scope; `Ok(true)` counts a confirmed release.
  async fn stop_scope(
    &self,
    scope: ConnLeaseScope,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<bool> {
    let _lead = self.acquire_lease_flight(scope, budget, abort).await?;
    let slice = {
      let mut conn = self.conn.borrow_mut();
      let Some(slot) = conn.get_mut(&scope) else {
        return Ok(false);
      };
      slot.used = 0;
      slot.pin = 0;
      slot.cap = 0;
      slot.release_at = None;
      slot.slice
    };
    let Some(slice) = slice else {
      self.conn.borrow_mut().remove(&scope);
      return Ok(false);
    };
    self
      .release_slice_confirmed(scope, slice, budget, abort)
      .await?;
    self.conn.borrow_mut().remove(&scope);
    Ok(true)
  }

  /// Releases one resident slice and clears its handle only after the store
  /// confirms the deletion or reports the row as lost.
  ///
  /// A timeout, backend failure or cancellation leaves `slot.slice` untouched,
  /// so a later release or sweep can still return the cluster quota.
  pub(super) async fn release_slice_confirmed(
    &self,
    scope: ConnLeaseScope,
    slice: ConnLeaseSlice,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    match guarded(self.store.release_slice(&slice, budget), budget, abort).await {
      Ok(()) => {}
      Err(error) => match Error::from(error) {
        Error::LeaseLost => {}
        error => {
          // The remote row still owns the grant, so the retained handle
          // becomes usable again for the next acquisition or retry.
          let mut conn = self.conn.borrow_mut();
          if let Some(slot) = conn.get_mut(&scope)
            && slot.slice == Some(slice)
          {
            slot.releasing = false;
          }
          drop(conn);
          return Err(error);
        }
      },
    }
    let mut conn = self.conn.borrow_mut();
    if let Some(slot) = conn.get_mut(&scope)
      && slot.slice == Some(slice)
    {
      slot.slice = None;
      slot.releasing = false;
      slot.cap = 0;
      slot.release_at = None;
    }
    drop(conn);
    self.drop_idle_slot(scope);
    Ok(())
  }

  /// Drops one scope entry once it holds neither a connection nor a slice.
  pub(super) fn drop_idle_slot(&self, scope: ConnLeaseScope) {
    drop_idle_slot(&mut self.conn.borrow_mut(), scope);
  }
}

/// Removes one scope row that carries no connection, pin, slice or grace.
pub(super) fn drop_idle_slot(conn: &mut HashMap<ConnLeaseScope, ConnSlot>, scope: ConnLeaseScope) {
  let idle = conn.get(&scope).is_some_and(|slot| {
    slot.used == 0 && slot.pin == 0 && slot.slice.is_none() && slot.release_at.is_none()
  });
  if idle {
    conn.remove(&scope);
  }
  if conn.is_empty() {
    conn.shrink_to_fit();
  }
}
