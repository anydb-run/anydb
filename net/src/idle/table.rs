//! Shared single-core handle over the parked-slot table with an O(1) pid index.

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_spi_net::{IdleSessionSpi, IdleSlotMeta};
use anydb_spi_type::TenantId;
use hio_conn::{
  DehydratedOverlay as HioDehydratedOverlay, Error as HioError, IdleSession as HioIdleSession,
  IdleSlotHandle as HioIdleSlotHandle, Result as HioResult,
};
use hio_slab::SlabKey;
use hio_sync::AbortToken;
use ihash::HashMap;

/// Transparent adapter exposing [`IdleSessionSpi`] to [`hio_conn`].
#[repr(transparent)]
pub(crate) struct IdleSessionBridge<S>(pub(crate) S);

impl<S: IdleSessionSpi> HioIdleSession for IdleSessionBridge<S> {
  #[inline]
  fn idle_timeout_ms(&self) -> u64 {
    self.0.idle_timeout_ms()
  }

  #[inline]
  fn dehydrate_overlay(&mut self) -> Option<HioDehydratedOverlay> {
    self
      .0
      .dehydrate_overlay()
      .map(|overlay| HioDehydratedOverlay {
        payload: overlay.payload,
      })
  }

  #[inline]
  fn rehydrate_overlay(&mut self, payload: &[u8]) -> HioResult<()> {
    self
      .0
      .rehydrate_overlay(payload)
      .map_err(|err| HioError::Protocol(err.to_string().into_boxed_str()))
  }
}

/// Secondary pid-to-slot index kept lazily synchronized with `hio_conn`.
#[derive(Default)]
struct PidIndex {
  /// Live parked slot keyed by protocol backend process identifier.
  by_pid: HashMap<u32, SlabKey>,
}

/// Cloneable handle over one core's parked-slot table.
///
/// The cancel listener, scope-abort path and activity metrics all read through
/// this handle without owning the underlying idle socket set.
pub struct IdleSlotHandle<S> {
  /// Underlying protocol-agnostic slot table handle.
  inner: HioIdleSlotHandle<IdleSessionBridge<S>>,
  /// Lazily synchronized `pid -> SlabKey` lookup table.
  pid_idx: Rc<RefCell<PidIndex>>,
  /// Set when new slots with cancel metadata may have been parked into `inner`.
  pid_dirty: Rc<Cell<bool>>,
}

impl<S> Clone for IdleSlotHandle<S> {
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      pid_idx: Rc::clone(&self.pid_idx),
      pid_dirty: Rc::clone(&self.pid_dirty),
    }
  }
}

impl<S> Default for IdleSlotHandle<S> {
  fn default() -> Self {
    Self {
      inner: HioIdleSlotHandle::default(),
      pid_idx: Rc::new(RefCell::new(PidIndex::default())),
      pid_dirty: Rc::new(Cell::new(false)),
    }
  }
}

impl<S> IdleSlotHandle<S> {
  /// Wraps a [`hio_conn::IdleSlotHandle`] sharing a dirty flag with its driver.
  #[inline]
  pub(crate) fn from_hio(
    inner: HioIdleSlotHandle<IdleSessionBridge<S>>,
    pid_dirty: Rc<Cell<bool>>,
  ) -> Self {
    Self {
      inner,
      pid_idx: Rc::new(RefCell::new(PidIndex::default())),
      pid_dirty,
    }
  }

  /// Number of live slots.
  #[doc(hidden)]
  #[inline]
  #[must_use]
  pub fn live_cnt(&self) -> usize {
    self.inner.live_cnt()
  }

  /// Number of allocated slot pages.
  #[doc(hidden)]
  #[inline]
  #[must_use]
  pub fn page_cnt(&self) -> usize {
    self.inner.page_cnt()
  }
}

impl<S: IdleSessionSpi> IdleSlotHandle<S> {
  /// Rebuilds `by_pid` from live slots whenever a park may have updated it.
  fn sync_if_dirty(&self) {
    if !self.pid_dirty.replace(false) {
      return;
    }
    let mut idx = self.pid_idx.borrow_mut();
    idx.by_pid.clear();
    self.inner.for_each(|slot_key, slot| {
      if let Some(meta) = slot.session.0.idle_meta() {
        idx.by_pid.insert(meta.pid, slot_key);
      }
    });
  }

  /// Looks up `pid` in the O(1) index, dropping any stale generation-expired entry.
  fn live_key_for_pid(&self, pid: u32) -> Option<SlabKey> {
    self.sync_if_dirty();
    let candidate = self.pid_idx.borrow().by_pid.get(&pid).copied()?;
    let matches = self
      .inner
      .with(candidate, |slot| {
        slot
          .session
          .0
          .idle_meta()
          .is_some_and(|meta| meta.pid == pid)
      })
      .unwrap_or(false);
    if matches {
      return Some(candidate);
    }
    self.pid_idx.borrow_mut().by_pid.remove(&pid);
    None
  }

  /// Whether `pid` currently owns a parked slot.
  #[must_use]
  pub fn contains_pid(&self, pid: u32) -> bool {
    self.live_key_for_pid(pid).is_some()
  }

  /// Verifies one cancel secret against the parked slot of `pid`.
  #[must_use]
  pub fn verify_cancel(&self, pid: u32, secret: &[u8]) -> bool {
    let Some(slot_key) = self.live_key_for_pid(pid) else {
      return false;
    };
    self
      .inner
      .with(slot_key, |slot| slot.session.0.verify_cancel(secret))
      .unwrap_or(false)
  }

  /// Marks the parked slot of `pid` aborted and returns whether it matched.
  pub fn abort_pid(&self, pid: u32) -> bool {
    if let Some(slot_key) = self.live_key_for_pid(pid) {
      return self.inner.abort_slot(slot_key);
    }
    // Fallback for a slot that finished parking between sync passes.
    self.inner.abort_where(|slot| {
      slot
        .session
        .0
        .idle_meta()
        .is_some_and(|meta| meta.pid == pid)
    }) > 0
  }

  /// Marks every parked slot aborted and returns the matched count.
  pub fn abort_all(&self) -> usize {
    self.inner.abort_all()
  }

  /// Counts parked slots matching `pred`.
  #[must_use]
  pub fn count_where(&self, mut pred: impl FnMut(&S) -> bool) -> usize {
    self.inner.count_where(|slot| pred(&slot.session.0))
  }

  /// Counts parked slots owned by `tenant_id`.
  #[must_use]
  pub fn count_tenant(&self, tenant_id: TenantId) -> usize {
    self.inner.count_tenant(tenant_id.nonzero())
  }

  /// Marks every parked slot matching `pred` aborted and returns the matched count.
  pub fn abort_where(&self, mut pred: impl FnMut(&S) -> bool) -> usize {
    self.inner.abort_where(|slot| pred(&slot.session.0))
  }

  /// Marks every parked slot owned by `tenant_id` aborted and returns the matched count.
  pub fn abort_tenant(&self, tenant_id: TenantId) -> usize {
    self.inner.abort_tenant(tenant_id.nonzero())
  }

  /// Returns the tenant owning the parked slot of `pid`, if known.
  #[must_use]
  pub fn slot_tenant(&self, pid: u32) -> Option<TenantId> {
    let slot_key = self.live_key_for_pid(pid)?;
    self
      .inner
      .with(slot_key, |slot| slot.tenant_id().map(TenantId::from_nonzero))?
  }

  /// Returns the pool-relative monotonic idle deadline of `pid` (`0` = unlimited).
  #[must_use]
  pub fn slot_idle_deadline_ms(&self, pid: u32) -> Option<u64> {
    let slot_key = self.live_key_for_pid(pid)?;
    self.inner.with(slot_key, |slot| slot.idle_deadline_ms())
  }

  /// Visits every parked session in the slot table.
  pub fn for_each_session(&self, mut f: impl FnMut(&S)) {
    self.inner.for_each(|_, slot| f(&slot.session.0));
  }

  /// Appends the cancel-facing metadata of every parked slot.
  pub fn meta_li(&self, out: &mut Vec<IdleSlotMeta>) {
    self.inner.for_each(|_, slot| {
      if let Some(meta) = slot.session.0.idle_meta() {
        out.push(meta);
      }
    });
  }

  /// Creates an empty handle with no socket set, for table-level tests.
  #[doc(hidden)]
  #[must_use]
  pub fn new_test() -> Self {
    Self::default()
  }

  /// Inserts one test slot into the shared table.
  #[doc(hidden)]
  pub fn test_insert(&self, id: u64, session: S, abort_token: AbortToken) {
    let pid = session.idle_meta().map(|meta| meta.pid);
    let slot_key = self
      .inner
      .test_insert(id, IdleSessionBridge(session), abort_token);
    if let Some(pid) = pid {
      self.pid_idx.borrow_mut().by_pid.insert(pid, slot_key);
    }
  }

  /// Removes the parked slot of `pid` from the shared table.
  #[doc(hidden)]
  pub fn test_remove_pid(&self, pid: u32) -> bool {
    let Some(slot_key) = self.live_key_for_pid(pid) else {
      return false;
    };
    self.pid_idx.borrow_mut().by_pid.remove(&pid);
    self.inner.test_remove(slot_key)
  }

  /// Reports whether the parked slot of `pid` carries the abort mark.
  #[doc(hidden)]
  #[must_use]
  pub fn test_is_aborted(&self, pid: u32) -> bool {
    let Some(slot_key) = self.live_key_for_pid(pid) else {
      return false;
    };
    self.inner.test_is_aborted(slot_key)
  }
}
