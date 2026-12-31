//! In-memory per-core advisory lock state, request types, and wakeup trait.

use core::{cell::Cell, future::Future};

use anydb_base::LeaseOwnerId;
use hio_sync::Notify;
use ihash::HashMap;

use crate::{AdvisoryLockId, Error};

/// Acquisition class of one advisory lock.
///
/// The class decides when the acquisition count is released: at the end of the
/// session, at `COMMIT`, or through the engine-specific named/user facade.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LockMode {
  /// PostgreSQL session-level lock released by the session.
  Session,
  /// PostgreSQL transaction-level lock released by `COMMIT`/`ROLLBACK`.
  Transaction,
  /// MariaDB `GET_LOCK` named lock released by the session.
  Named,
  /// Oracle `DBMS_LOCK` user lock released by commit or session end.
  User,
}

impl LockMode {
  /// Whether an acquisition of this class belongs to the transaction count.
  #[inline]
  pub const fn is_transaction(self) -> bool {
    matches!(self, Self::Transaction | Self::User)
  }
}

/// Acquisition class cleared at one session boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ClearClass {
  /// Transaction-class acquisitions only.
  Xact,
  /// Session-class acquisitions only.
  Session,
  /// Both classes.
  All,
}

/// Identity of one held advisory lock.
pub(super) type HeldKey = (u64, u64, AdvisoryLockId);

/// Key and acquisition class of one advisory-lock operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LockReq {
  /// Org owning the key.
  pub org_id: u64,
  /// Database owning the key.
  pub db_id: u64,
  /// Durable advisory key.
  pub id: AdvisoryLockId,
  /// Release class of the acquisition.
  pub mode: LockMode,
  /// Owning session.
  pub session: u64,
  /// Whether the acquisition is shared rather than exclusive.
  pub shared: bool,
}

impl LockReq {
  /// Builds one fully-qualified exclusive request.
  #[inline]
  pub const fn new(
    org_id: u64,
    db_id: u64,
    id: AdvisoryLockId,
    mode: LockMode,
    session: u64,
  ) -> Self {
    Self {
      org_id,
      db_id,
      id,
      mode,
      session,
      shared: false,
    }
  }

  /// Builds one fully-qualified shared request.
  #[inline]
  pub const fn shared(
    org_id: u64,
    db_id: u64,
    id: AdvisoryLockId,
    mode: LockMode,
    session: u64,
  ) -> Self {
    Self {
      org_id,
      db_id,
      id,
      mode,
      session,
      shared: true,
    }
  }

  /// Identity of the held entry.
  #[inline]
  pub(super) const fn held_key(self) -> HeldKey {
    (self.org_id, self.db_id, self.id)
  }
}

/// Wakeup seam of one blocking advisory-lock waiter.
///
/// The production implementation awaits one `engine/cdc` watch event; tests
/// bind a deterministic stand-in and never sleep.
pub trait LockWake {
  /// Resolves `true` once the watched prefix may have changed, or `false` when
  /// the watcher closed and a wait can never make progress again.
  fn wait_for_change(&self) -> impl Future<Output = bool>;

  /// Monotonic change counter sampled before one acquisition attempt.
  ///
  /// A waiter samples it before probing the lock, then waits for a change since
  /// that sample, so a release that lands during the probe is observed instead
  /// of lost. Sources without a generation report a constant zero.
  fn epoch(&self) -> u64 {
    0
  }

  /// Resolves `true` once the source advanced past `since`.
  ///
  /// Sources without a generation fall back to [`Self::wait_for_change`].
  fn wait_for_change_since(&self, _since: u64) -> impl Future<Output = bool> {
    self.wait_for_change()
  }
}

impl LockWake for anydb_cdc::WatchWorker {
  async fn wait_for_change(&self) -> bool {
    self.recv().await.is_ok()
  }
}

/// Local advisory release signal backed by a one-slot `Cell<bool>` edge.
///
/// The cell carries one durable wake token per release while a monotonic
/// generation covers a signal that lands between registration and parking. A
/// blocking waiter therefore never loses a release that races its registration,
/// and the [`Notify`] wakes it from the executor park without polling. A single
/// core owns the signal, so the token needs no atomic and no unsafe.
pub struct MeshLockWake {
  pending: Cell<bool>,
  notify: Notify,
  generation: Cell<u64>,
}

impl MeshLockWake {
  /// Builds one local release signal on a single-core mesh.
  ///
  /// # Errors
  ///
  /// The result keeps the factory signature stable; construction never fails.
  pub fn new() -> Result<Self, Error> {
    Ok(Self {
      pending: Cell::new(false),
      notify: Notify::new(),
      generation: Cell::new(0),
    })
  }

  /// Wakes every waiter queued before this call.
  ///
  /// The durable token and the generation bump happen before the broadcast, so
  /// a waiter that registers between them observes the new generation without
  /// parking. An already pending token subsumes this release.
  pub fn signal(&self) {
    self.generation.set(self.generation.get().saturating_add(1));
    self.pending.set(true);
    self.notify.notify_waiter_li();
  }

  /// Consumes one durable wake token of the local edge.
  #[inline]
  fn take_token(&self) -> bool {
    self.pending.replace(false)
  }
}

impl LockWake for MeshLockWake {
  #[inline]
  fn epoch(&self) -> u64 {
    self.generation.get()
  }

  async fn wait_for_change(&self) -> bool {
    // A token left by a release before this call is the earliest edge.
    if self.take_token() {
      return true;
    }
    self.wait_for_change_since(self.generation.get()).await
  }

  async fn wait_for_change_since(&self, since: u64) -> bool {
    if self.generation.get() != since {
      // Leave no token behind for the next waiter: the generation already
      // proves the change, so the one-slot edge is drained, not replayed.
      let _ = self.take_token();
      return true;
    }
    // The executor only suspends at an await point, so a `signal` either lands
    // before this check (observable through the generation) or after the
    // `notified` future registered below; neither order can lose the wake.
    self.notify.notified().await;
    // The waking `signal` also pushed the durable token; drain it so the next
    // `wait_for_change` call cannot replay it as a fresh pre-signal.
    let _ = self.take_token();
    true
  }
}

/// Acquisition counts of one session inside a held lease.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct SessionCount {
  /// Session-class acquisition count.
  session_cnt: u32,
  /// Transaction-class acquisition count.
  xact_cnt: u32,
}

impl SessionCount {
  /// Whether no acquisition remains.
  #[inline]
  fn is_empty(self) -> bool {
    self.session_cnt == 0 && self.xact_cnt == 0
  }

  /// Acquisition count of one release class.
  #[inline]
  fn count_of(self, xact: bool) -> u32 {
    if xact {
      self.xact_cnt
    } else {
      self.session_cnt
    }
  }

  /// Projection of this count after clearing one release class.
  #[inline]
  fn after_clear(self, xact: bool, both: bool) -> Self {
    Self {
      session_cnt: if both || !xact { 0 } else { self.session_cnt },
      xact_cnt: if both || xact { 0 } else { self.xact_cnt },
    }
  }
}

/// Local holders of one durable advisory lease.
///
/// The 33-byte durable row still records a single owner, so every local holder
/// of one key shares that owner. The table below distinguishes the sessions and
/// the shared/exclusive classes that the durable row cannot express.
#[derive(Debug, Default)]
pub(super) struct HeldLock {
  /// Durable owner while this core holds the lease.
  pub(super) owner_id: Option<LeaseOwnerId>,
  /// Exclusive session counts; PostgreSQL allows one exclusive holder.
  excl: Option<(u64, SessionCount)>,
  /// Shared holders keyed by session.
  shared: HashMap<u64, SessionCount>,
}

impl HeldLock {
  /// Whether any shared acquisition remains on this core.
  #[inline]
  pub(super) fn has_shared(&self) -> bool {
    !self.shared.is_empty()
  }

  /// Whether any exclusive acquisition remains on this core.
  #[inline]
  pub(super) fn has_exclusive(&self) -> bool {
    self.excl.is_some()
  }

  /// Projects `(shared_remaining, exclusive_remaining)` after taking one
  /// acquisition, without mutating the slot.
  pub(super) fn take_modes(&self, session: u64, shared: bool, xact: bool) -> (bool, bool) {
    let mut shared_rem = !self.shared.is_empty();
    let mut excl_rem = self.excl.is_some();
    if shared {
      if let Some(count) = self.shared.get(&session) {
        let left = count.count_of(xact) == 1 && count.count_of(!xact) == 0;
        if left {
          shared_rem = self.shared.len() > 1;
        }
      }
    } else if let Some((owner, count)) = &self.excl
      && *owner == session
      && count.count_of(xact) == 1
      && count.count_of(!xact) == 0
    {
      excl_rem = false;
    }
    (shared_rem, excl_rem)
  }

  /// Projects `(shared_remaining, exclusive_remaining)` after clearing one
  /// session class, without mutating the slot.
  pub(super) fn clear_modes(&self, session: u64, xact: bool, both: bool) -> (bool, bool) {
    let excl_rem = self
      .excl
      .as_ref()
      .is_some_and(|(owner, count)| *owner != session || !count.after_clear(xact, both).is_empty());
    let shared_rem = self
      .shared
      .iter()
      .any(|(other, count)| *other != session || !count.after_clear(xact, both).is_empty());
    (shared_rem, excl_rem)
  }

  /// Whether no acquisition remains.
  #[inline]
  pub(super) fn is_empty(&self) -> bool {
    self.excl.is_none() && self.shared.is_empty()
  }

  /// Whether `session` still holds an acquisition of this lease.
  #[inline]
  pub(super) fn holds(&self, session: u64) -> bool {
    self.excl.is_some_and(|(owner, _)| owner == session) || self.shared.contains_key(&session)
  }

  /// Whether `session` holds at least one acquisition in the selected class.
  #[inline]
  pub(super) fn holds_class(&self, session: u64, xact: bool, both: bool) -> bool {
    if both {
      return self.holds(session);
    }
    if let Some((owner, count)) = self.excl
      && owner == session
      && count.count_of(xact) > 0
    {
      return true;
    }
    self
      .shared
      .get(&session)
      .is_some_and(|count| count.count_of(xact) > 0)
  }

  /// Acquisition count of one session in one sharing class.
  fn count_of(&self, session: u64, shared: bool) -> Option<SessionCount> {
    let count = if shared {
      self.shared.get(&session)
    } else {
      self
        .excl
        .as_ref()
        .filter(|(owner, _)| *owner == session)
        .map(|(_, count)| count)
    };
    count.copied()
  }

  /// Whether one acquisition of `session` exists in the selected class.
  pub(super) fn has_one(&self, session: u64, shared: bool, xact: bool) -> bool {
    self
      .count_of(session, shared)
      .is_some_and(|count| count.count_of(xact) > 0)
  }

  /// Whether a request of `session` conflicts with another local holder.
  pub(super) fn compatible(&self, session: u64, shared: bool) -> bool {
    if self.excl.is_some_and(|(owner, _)| owner != session) {
      return false;
    }
    shared || !self.shared.keys().any(|other| *other != session)
  }

  /// Records one acquisition count.
  pub(super) fn record(&mut self, session: u64, shared: bool, xact: bool) {
    if shared {
      let count = self.shared.entry(session).or_default();
      if xact {
        count.xact_cnt = count.xact_cnt.saturating_add(1);
      } else {
        count.session_cnt = count.session_cnt.saturating_add(1);
      }
      return;
    }
    match &mut self.excl {
      Some((owner, count)) if *owner == session => {
        if xact {
          count.xact_cnt = count.xact_cnt.saturating_add(1);
        } else {
          count.session_cnt = count.session_cnt.saturating_add(1);
        }
      }
      slot => {
        *slot = Some((
          session,
          SessionCount {
            session_cnt: u32::from(!xact),
            xact_cnt: u32::from(xact),
          },
        ));
      }
    }
  }

  /// Drops local tracking for any mode whose durable lease row vanished.
  pub(super) fn prune_dead_modes(&mut self, shared_alive: bool, excl_alive: bool) {
    if !shared_alive {
      self.shared.clear();
    }
    if !excl_alive {
      self.excl = None;
    }
  }

  /// Clears one session's counts of the selected acquisition class.
  pub(super) fn clear(&mut self, session: u64, xact: bool, both: bool) {
    let clear_count = |count: &mut SessionCount| {
      if both || xact {
        count.xact_cnt = 0;
      }
      if both || !xact {
        count.session_cnt = 0;
      }
    };
    if let Some((owner, count)) = &mut self.excl
      && *owner == session
    {
      clear_count(count);
      if count.is_empty() {
        self.excl = None;
      }
    }
    if let Some(count) = self.shared.get_mut(&session) {
      clear_count(count);
      if count.is_empty() {
        self.shared.remove(&session);
      }
    }
  }

  /// Decrements one acquisition count of `session`, returning whether it existed.
  pub(super) fn take_one(&mut self, session: u64, shared: bool, xact: bool) -> bool {
    let count = if shared {
      self.shared.get_mut(&session)
    } else {
      self
        .excl
        .as_mut()
        .filter(|(owner, _)| *owner == session)
        .map(|(_, count)| count)
    };
    let Some(count) = count else {
      return false;
    };
    let slot = if xact {
      &mut count.xact_cnt
    } else {
      &mut count.session_cnt
    };
    if *slot == 0 {
      return false;
    }
    *slot -= 1;
    if count.is_empty() {
      if shared {
        self.shared.remove(&session);
      } else {
        self.excl = None;
      }
    }
    true
  }
}
