//! In-memory per-core advisory lock state, request types, and wakeup trait.

use core::{cell::Cell, future::Future};

use anydb_base::LeaseOwnerId;
use hio_mesh::MeshSpscMatrix;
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
  /// Tenant owning the key.
  pub tenant_id: u64,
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
    tenant_id: u64,
    db_id: u64,
    id: AdvisoryLockId,
    mode: LockMode,
    session: u64,
  ) -> Self {
    Self {
      tenant_id,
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
    tenant_id: u64,
    db_id: u64,
    id: AdvisoryLockId,
    mode: LockMode,
    session: u64,
  ) -> Self {
    Self {
      tenant_id,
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
    (self.tenant_id, self.db_id, self.id)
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
}

impl LockWake for anydb_cdc::WatchWorker {
  async fn wait_for_change(&self) -> bool {
    self.recv().await.is_ok()
  }
}

/// Local advisory release signal backed by a one-slot mesh edge.
///
/// The mesh ring carries one durable wake token per release while a monotonic
/// generation covers a signal that lands between registration and parking. A
/// blocking waiter therefore never loses a release that races its registration,
/// and the [`Notify`] wakes it from the executor park without polling.
pub struct MeshLockWake {
  mesh: MeshSpscMatrix<()>,
  notify: Notify,
  generation: Cell<u64>,
}

/// Logical capacity of the local wake edge.
const MESH_WAKE_RING_CAP: usize = 64;

impl MeshLockWake {
  /// Builds one local release signal on a single-core mesh.
  ///
  /// # Errors
  ///
  /// Returns [`Error::CorruptValue`] when the fixed mesh layout is rejected.
  pub fn new() -> Result<Self, Error> {
    let mesh = MeshSpscMatrix::new(1, MESH_WAKE_RING_CAP).map_err(|_| Error::CorruptValue)?;
    Ok(Self {
      mesh,
      notify: Notify::new(),
      generation: Cell::new(0),
    })
  }

  /// Wakes every waiter queued before this call.
  ///
  /// The durable token and the generation bump happen before the broadcast, so
  /// a waiter that registers between them observes the new generation without
  /// parking. A full token ring already holds a pending wake, so a rejected
  /// push never loses the edge.
  pub fn signal(&self) {
    self.generation.set(self.generation.get().saturating_add(1));
    let _ = self.mesh.try_push(0, 0, ());
    self.notify.notify_waiter_li();
  }

  /// Consumes one durable wake token of the local edge.
  #[inline]
  fn take_token(&self) -> bool {
    matches!(self.mesh.try_pop(0, 0), Ok(Some(())))
  }
}

impl LockWake for MeshLockWake {
  async fn wait_for_change(&self) -> bool {
    let observed = self.generation.get();
    loop {
      let notified = self.notify.notified();
      if self.generation.get() != observed {
        return true;
      }
      if self.take_token() {
        return true;
      }
      notified.await;
      if self.generation.get() != observed {
        return true;
      }
      if self.take_token() {
        return true;
      }
    }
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
