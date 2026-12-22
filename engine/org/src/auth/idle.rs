//! Idle slice release, bounded-concurrency shutdown flush and conn-map shrinking.

use core::{
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
  time::Duration,
};
use std::time::Instant;

use anydb_base::{TimeoutBudget, guarded};
use hio_sync::AbortToken;
use ihash::HashMap;

use super::{
  OrgPlane,
  pin::{ConnSlot, FreshSlice},
};
use crate::{
  error::{Error, Result},
  key::ConnLeaseScope,
  lookup::OrgLoader,
  model::ConnLeaseSlice,
  store::ConnLeaseStore,
};

/// Deadline granted to one release that carries no caller budget.
const LEASE_RELEASE_TIMEOUT_MS: u64 = 5_000;
/// Maximum number of concurrent release RPCs issued by one batch sweep.
pub(super) const BATCH_RELEASE_CONCURRENCY: usize = 32;

/// Bounded budget of one return that must outlive an aborted acquisition.
pub(super) fn release_budget() -> TimeoutBudget {
  TimeoutBudget::new(
    Instant::now().checked_add(Duration::from_millis(LEASE_RELEASE_TIMEOUT_MS)),
    None,
    None,
  )
}

/// Derives the per-item duration granted to every scope in one batch release.
///
/// Each item starts a fresh deadline from this duration when it enters the
/// concurrency window, so a slow or failing sibling never exhausts the budget
/// of later scopes.
fn per_item_duration(caller: TimeoutBudget) -> Duration {
  let default_limit = Duration::from_millis(LEASE_RELEASE_TIMEOUT_MS);
  match caller.earliest_deadline_kind() {
    Some((deadline, _)) => deadline
      .saturating_duration_since(Instant::now())
      .clamp(Duration::from_millis(1), default_limit),
    None => default_limit,
  }
}

/// Builds a fresh independent budget for one batch item.
fn item_budget(limit: Duration) -> TimeoutBudget {
  TimeoutBudget::new(Instant::now().checked_add(limit), None, None)
}

/// Polls up to `limit` futures concurrently until every item completes.
///
/// A sliding window refills finished slots immediately so one slow scope
/// never blocks the remaining slots from releasing their quotas.
async fn run_bounded<T, F, Fut>(
  item_li: Vec<T>,
  limit: usize,
  mut make: F,
) -> (usize, Option<Error>)
where
  F: FnMut(T) -> Fut,
  Fut: Future<Output = Result<bool>>,
{
  let mut iter = item_li.into_iter();
  let cap = limit.max(1);
  let mut active_li: Vec<Pin<Box<Fut>>> = Vec::with_capacity(cap);
  let mut released = 0_usize;
  let mut failure: Option<Error> = None;
  for item in iter.by_ref().take(cap) {
    active_li.push(Box::pin(make(item)));
  }
  while !active_li.is_empty() {
    let outcome_li = poll_fn(|cx| {
      let mut done_li = Vec::new();
      let mut idx = 0_usize;
      while idx < active_li.len() {
        match active_li[idx].as_mut().poll(cx) {
          Poll::Ready(res) => {
            active_li.swap_remove(idx);
            done_li.push(res);
          }
          Poll::Pending => idx = idx.saturating_add(1),
        }
      }
      if done_li.is_empty() {
        Poll::Pending
      } else {
        Poll::Ready(done_li)
      }
    })
    .await;
    for res in outcome_li {
      match res {
        Ok(true) => released = released.saturating_add(1),
        Ok(false) => {}
        Err(error) => {
          failure.get_or_insert(error);
        }
      }
    }
    while active_li.len() < cap
      && let Some(item) = iter.next()
    {
      active_li.push(Box::pin(make(item)));
    }
  }
  (released, failure)
}

impl<L: OrgLoader, S: ConnLeaseStore> OrgPlane<L, S> {
  /// Deletes every idle slice whose disconnect grace already elapsed.
  ///
  /// Releases execute with bounded concurrency and independent per-scope
  /// budgets, isolating failures so one stalled org never blocks its siblings.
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
    let limit = per_item_duration(budget);
    let (released, failure) = run_bounded(expired_li, BATCH_RELEASE_CONCURRENCY, |scope| {
      let scope_budget = item_budget(limit);
      self.flush_scope(scope, scope_budget, abort)
    })
    .await;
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
  /// Shutdown must not wait for the disconnect grace: releases execute with
  /// bounded concurrency and independent per-scope budgets, and a lease another
  /// owner already replaced is counted as released.
  pub async fn stop(&self, budget: TimeoutBudget, abort: &AbortToken) -> Result<usize> {
    self.grace_ms.set(0);
    let scope_li: Vec<ConnLeaseScope> = self.conn.borrow().keys().copied().collect();
    let limit = per_item_duration(budget);
    let (released, failure) = run_bounded(scope_li, BATCH_RELEASE_CONCURRENCY, |scope| {
      let scope_budget = item_budget(limit);
      self.stop_scope(scope, scope_budget, abort)
    })
    .await;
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
    match guarded(self.relay_release(slice, budget), budget, abort).await {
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
      if slot.used == 0 {
        slot.cap = 0;
      }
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
