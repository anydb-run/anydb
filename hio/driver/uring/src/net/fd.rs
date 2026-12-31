#[cfg(feature = "net")]
use std::mem::replace;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds", feature = "fs"))]
use std::os::fd::RawFd;
use std::{cell::RefCell, mem::forget, os::fd::OwnedFd, rc::Rc};

use hio_slab::DeferQueue;
#[cfg(any(feature = "tcp", feature = "uds"))]
use hio_slab::Slab;

#[cfg(feature = "net")]
use super::*;
#[cfg(any(feature = "tcp", feature = "uds"))]
use crate::uring::inner::{FdEntry, release_fd_slot};
use crate::{fixedfd::NO_FIXED_IDX, uring::DriverInner};

impl SharedFd {
  /// Raw descriptor the entry owns.
  #[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
  #[inline]
  pub(crate) fn as_raw_fd(&self) -> RawFd {
    self.raw
  }

  /// Wraps a slot reference retained by the caller inside an active `DriverInner` borrow.
  #[cfg(feature = "net")]
  #[inline]
  pub(crate) fn new_retained(driver: Weak<RefCell<DriverInner>>, slot: u32, raw: RawFd) -> Self {
    Self { driver, slot, raw }
  }

  /// Takes a new slot reference and wraps it in one step.
  ///
  /// The caller must already hold the `DriverInner` borrow.
  #[cfg(feature = "net")]
  #[inline]
  pub(crate) fn retain(
    driver: &Rc<RefCell<DriverInner>>,
    inner: &mut DriverInner,
    slot: u32,
    raw: RawFd,
  ) -> Self {
    inner.retain_fd(slot);
    Self::new_retained(Rc::downgrade(driver), slot, raw)
  }

  /// Releases this reference inside an active `DriverInner` borrow and clears the slot
  /// so [`Drop`] skips a second driver borrow.
  #[cfg(feature = "net")]
  #[inline]
  pub(crate) fn take_release_in(&mut self, inner: &mut DriverInner) -> Option<OwnedFd> {
    let slot = replace(&mut self.slot, NO_FD_SLOT);
    if slot == NO_FD_SLOT {
      return None;
    }
    inner.release_fd(slot)
  }

  /// Slot of the descriptor entry.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  #[inline]
  pub(crate) fn slot(&self) -> u32 {
    self.slot
  }

  /// Whether this reference names `slot`.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  #[inline]
  pub(crate) fn eq_slot(&self, slot: u32) -> bool {
    self.slot == slot
  }

  /// Adds one reference while the caller already holds the driver borrow.
  ///
  /// Use this instead of [`Clone`] from a method that runs under
  /// `DriverInner`'s `RefCell` borrow.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  #[inline]
  pub(crate) fn clone_in(&self, inner: &mut DriverInner) -> Self {
    inner.retain_fd(self.slot);
    Self {
      driver: self.driver.clone(),
      slot: self.slot,
      raw: self.raw,
    }
  }

  /// Consumes this reference and returns the descriptor when it was the only
  /// one, or drops the reference and reports `None` while a clone remains.
  pub(crate) fn into_inner(self) -> Option<OwnedFd> {
    let fd = match self.driver.upgrade() {
      Some(rc) => {
        let mut inner = rc.borrow_mut();
        inner.release_fd(self.slot)
      }
      // The loop already released the table, so the descriptor is closed.
      None => None,
    };
    forget(self);
    fd
  }

  /// Drops this reference directly into a borrowed slot table.
  ///
  /// Methods that already hold `DriverInner` use this instead of letting the
  /// value drop, which would try to borrow the driver again.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  pub(crate) fn release_in(self, fd_slab: &mut Slab<FdEntry>) -> Option<OwnedFd> {
    let fd = release_fd_slot(fd_slab, self.slot);
    forget(self);
    fd
  }
}

impl Clone for SharedFd {
  fn clone(&self) -> Self {
    // Cloning happens before a driver borrow is taken, so the table is usually
    // reachable; a loop that is already gone released the entry and the clone
    // only keeps the number for diagnostics.
    if let Some(rc) = self.driver.upgrade() {
      let pending = match rc.try_borrow_mut() {
        Ok(mut inner) => {
          inner.retain_fd(self.slot);
          false
        }
        // A clone inside the completion pass cannot take the cell; the
        // reference rises on the next drain instead of panicking or losing
        // the retain.
        Err(_) => true,
      };
      if pending {
        let _ = PENDING_FD_RETAIN.try_with(|queue| queue.push(rc, self.slot));
      }
    }
    Self {
      driver: self.driver.clone(),
      slot: self.slot,
      raw: self.raw,
    }
  }
}

thread_local! {
  /// References whose release landed while the driver was mutably borrowed.
  ///
  /// An orphan reclaim runs inside the completion pass, which already holds the
  /// driver borrow. The reference is queued here and released once that borrow
  /// ends, so no descriptor destructor re-enters the cell.
  static PENDING_FD_RELEASE: DeferQueue<Rc<RefCell<DriverInner>>, PendingFdRelease> =
    const { DeferQueue::new() };
  /// Reference retains whose driver was mutably borrowed.
  ///
  /// A `SharedFd` clone that ran inside the completion pass queues its
  /// reference rise here; applying it before any queued release keeps the
  /// descriptor alive for the clone.
  static PENDING_FD_RETAIN: DeferQueue<Rc<RefCell<DriverInner>>, u32> =
    const { DeferQueue::new() };
}

/// Queues a deferred descriptor/multishot release.
pub(super) fn push_pending_fd_release(driver: Rc<RefCell<DriverInner>>, entry: PendingFdRelease) {
  // Dropping a handle during thread teardown may find the TLS slot already
  // destroyed, so the release is discarded instead of panicking.
  let _ = PENDING_FD_RELEASE.try_with(|queue| queue.push(driver, entry));
}

/// Applies every queued reference rise whose driver is no longer borrowed.
///
/// The release drain runs this first, so a descriptor whose clone and its
/// owner left during the same borrow is never closed under the clone.
fn drain_pending_fd_retain() {
  if !matches!(PENDING_FD_RETAIN.try_with(DeferQueue::is_empty), Ok(false)) {
    return;
  }
  let _ = PENDING_FD_RETAIN.try_with(|queue| {
    queue.drain_with(|driver, slot| {
      let Ok(mut inner) = driver.try_borrow_mut() else {
        queue.push(Rc::clone(driver), slot);
        return;
      };
      inner.retain_fd(slot);
    });
  });
}

/// One queued descriptor reference or handle teardown waiting for the driver borrow to end.
pub(super) struct PendingFdRelease {
  /// Slot whose descriptor reference or multishot state must be released.
  pub(super) slot: u32,
  /// Fixed-descriptor slot to return, or [`NO_FIXED_IDX`] when none.
  pub(super) fixed_idx: u32,
  /// Whether multishot entries bound to `slot` must be cancelled and drained.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  pub(super) drop_multi: bool,
  /// Whether one reference to `slot` in `fd_slab` must be released.
  pub(super) release_fd: bool,
}

/// Releases every queued reference whose driver is no longer borrowed.
///
/// The owner calls this after it drops its driver borrow, so a completion that
/// reclaimed an orphan descriptor inside the borrow is settled here.
pub(crate) fn drain_pending_fd_release() {
  // A retain queued by a clone under the borrow is applied first, so the
  // releases below never drop a descriptor its clone still names.
  drain_pending_fd_retain();
  if !matches!(PENDING_FD_RELEASE.try_with(DeferQueue::is_empty), Ok(false)) {
    return;
  }
  loop {
    let mut made_progress = false;
    let _ = PENDING_FD_RELEASE.try_with(|queue| {
      queue.drain_with(|driver, item| {
        let Ok(mut inner) = driver.try_borrow_mut() else {
          // A driver that is still borrowed keeps its entry for a later drain.
          queue.push(Rc::clone(driver), item);
          return;
        };
        made_progress = true;
        // The fixed slot, the multishot entries and its parked wakers leave
        // through the same transition the synchronous detach uses.
        #[cfg(any(feature = "tcp", feature = "uds"))]
        let mut waker_li = inner.release_handle_state(item.slot, item.fixed_idx, item.drop_multi);
        #[cfg(not(any(feature = "tcp", feature = "uds")))]
        inner.release_handle_state(item.slot, item.fixed_idx, false);
        let fd = (item.release_fd && item.slot != NO_FD_SLOT)
          .then(|| inner.release_fd(item.slot))
          .flatten();
        #[cfg(not(any(feature = "tcp", feature = "uds")))]
        let mut waker_li = Vec::new();
        inner.take_detach_wakers(item.slot, &mut waker_li);
        // Drop the driver borrow before closing the descriptor or waking tasks,
        // because either may re-enter the driver.
        drop(inner);
        drop(fd);
        for waker in waker_li {
          waker.wake();
        }
      });
    });
    if !made_progress || !matches!(PENDING_FD_RELEASE.try_with(DeferQueue::is_empty), Ok(false)) {
      return;
    }
  }
}

impl Drop for SharedFd {
  fn drop(&mut self) {
    if self.slot == NO_FD_SLOT {
      return;
    }
    let Some(rc) = self.driver.upgrade() else {
      // The loop and its table are gone, so the descriptor is already closed.
      return;
    };
    let slot = self.slot;
    let pending = match rc.try_borrow_mut() {
      Ok(mut inner) => {
        let fd = inner.release_fd(slot);
        let mut wake_li = Vec::new();
        if fd.is_none() {
          inner.take_detach_wakers(slot, &mut wake_li);
        }
        // The descriptor closes after the slot borrow ended.
        drop(inner);
        drop(fd);
        for waker in wake_li {
          waker.wake();
        }
        false
      }
      // The completion pass reclaims orphan tokens under the driver borrow, so
      // the reference waits for the next drain outside that borrow.
      Err(_) => true,
    };
    if pending {
      push_pending_fd_release(
        rc,
        PendingFdRelease {
          slot,
          fixed_idx: NO_FIXED_IDX,
          #[cfg(any(feature = "tcp", feature = "uds"))]
          drop_multi: false,
          release_fd: true,
        },
      );
    }
  }
}
