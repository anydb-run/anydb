//! Shared single-core handle over the parked-slot table with an O(1) pid index.

use core::{cell::RefCell, marker::PhantomData};
use std::rc::Rc;

use anydb_spi_net::IdleSessionSpi;
use anydb_spi_type::TenantId;
use hio_conn::{
  IdleSlot as HioIdleSlot, IdleSlotHandle as HioIdleSlotHandle,
  IdleSlotObserver as HioIdleSlotObserver,
};
use hio_slab::SlabKey;
use ihash::HashMap;

/// Secondary pid-to-slot index maintained incrementally via `hio_conn::IdleSlotObserver`.
#[derive(Default)]
struct PidIndex {
  /// Live parked slot keyed by protocol backend process identifier.
  by_pid: HashMap<u32, SlabKey>,
}

struct PidIndexObserver<S> {
  pid_idx: Rc<RefCell<PidIndex>>,
  _marker: PhantomData<fn() -> S>,
}

impl<S: IdleSessionSpi> HioIdleSlotObserver<S> for PidIndexObserver<S> {
  #[inline]
  fn on_insert(&mut self, key: SlabKey, slot: &HioIdleSlot<S>) {
    if let Some(pid) = slot.session.cancel_pid() {
      self.pid_idx.borrow_mut().by_pid.insert(pid, key);
    }
  }

  #[inline]
  fn on_remove(&mut self, key: SlabKey, slot: &HioIdleSlot<S>) {
    if let Some(pid) = slot.session.cancel_pid() {
      let mut idx = self.pid_idx.borrow_mut();
      if idx.by_pid.get(&pid).copied() == Some(key) {
        idx.by_pid.remove(&pid);
      }
    }
  }

  #[inline]
  fn on_clear(&mut self) {
    self.pid_idx.borrow_mut().by_pid.clear();
  }
}

/// Cloneable handle over one core's parked-slot table.
///
/// The cancel listener, scope-abort path and activity metrics all read through
/// this handle without owning the underlying idle socket set.
pub struct IdleSlotHandle<S> {
  /// Underlying protocol-agnostic slot table handle.
  inner: HioIdleSlotHandle<S>,
  /// Synchronously maintained O(1) `pid -> SlabKey` lookup table.
  pid_idx: Rc<RefCell<PidIndex>>,
}

impl<S> Clone for IdleSlotHandle<S> {
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      pid_idx: Rc::clone(&self.pid_idx),
    }
  }
}

impl<S: IdleSessionSpi + 'static> Default for IdleSlotHandle<S> {
  fn default() -> Self {
    Self::from_hio(HioIdleSlotHandle::default())
  }
}

impl<S: IdleSessionSpi + 'static> IdleSlotHandle<S> {
  /// Wraps a [`hio_conn::IdleSlotHandle`] and attaches an incremental `pid -> SlabKey` observer.
  #[inline]
  pub fn from_hio(inner: HioIdleSlotHandle<S>) -> Self {
    let pid_idx = Rc::new(RefCell::new(PidIndex::default()));
    inner.set_observer(PidIndexObserver {
      pid_idx: Rc::clone(&pid_idx),
      _marker: PhantomData,
    });
    Self { inner, pid_idx }
  }
}

impl<S> IdleSlotHandle<S> {
  /// Number of live parked slots tracked by this handle.
  #[inline]
  #[must_use]
  pub fn live_cnt(&self) -> usize {
    self.inner.live_cnt()
  }

  /// Borrows the underlying `hio_conn` slot handle.
  #[inline]
  #[must_use]
  pub fn inner(&self) -> &HioIdleSlotHandle<S> {
    &self.inner
  }
}

impl<S: IdleSessionSpi> IdleSlotHandle<S> {
  /// Looks up `pid` in the O(1) index, dropping any stale generation-expired entry.
  fn live_key_for_pid(&self, pid: u32) -> Option<SlabKey> {
    let candidate = self.pid_idx.borrow().by_pid.get(&pid).copied()?;
    let matches = self
      .inner
      .with(candidate, |slot| slot.session.cancel_pid() == Some(pid))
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
      .with(slot_key, |slot| slot.session.verify_cancel(secret))
      .unwrap_or(false)
  }

  /// Marks the parked slot of `pid` aborted and returns whether it matched.
  pub fn abort_pid(&self, pid: u32) -> bool {
    let Some(slot_key) = self.live_key_for_pid(pid) else {
      return false;
    };
    self.inner.abort_slot(slot_key)
  }

  /// Marks every parked slot aborted and returns the matched count.
  pub fn abort_all(&self) -> usize {
    self.inner.abort_all()
  }

  /// Counts parked slots matching `pred`.
  #[must_use]
  pub fn count_where(&self, mut pred: impl FnMut(&S) -> bool) -> usize {
    self.inner.count_where(|slot| pred(&slot.session))
  }

  /// Counts parked slots owned by `tenant_id`.
  #[must_use]
  pub fn count_tenant(&self, tenant_id: TenantId) -> usize {
    self.inner.count_tenant(tenant_id.nonzero())
  }

  /// Marks every parked slot matching `pred` aborted and returns the matched count.
  pub fn abort_where(&self, mut pred: impl FnMut(&S) -> bool) -> usize {
    self.inner.abort_where(|slot| pred(&slot.session))
  }

  /// Marks every parked slot owned by `tenant_id` aborted and returns the matched count.
  pub fn abort_tenant(&self, tenant_id: TenantId) -> usize {
    self.inner.abort_tenant(tenant_id.nonzero())
  }

  /// Returns the tenant owning the parked slot of `pid`, if known.
  #[must_use]
  pub fn slot_tenant(&self, pid: u32) -> Option<TenantId> {
    let slot_key = self.live_key_for_pid(pid)?;
    self.inner.with(slot_key, |slot| {
      slot.tenant_id().map(TenantId::from_nonzero)
    })?
  }

  /// Visits every parked session in the slot table.
  pub fn for_each_session(&self, mut f: impl FnMut(&S)) {
    self.inner.for_each(|_, slot| f(&slot.session));
  }
}
