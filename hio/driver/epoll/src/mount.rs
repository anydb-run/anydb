#![cfg(all(target_os = "linux", feature = "watch"))]

//! `epoll` mount-table watch layer.
//!
//! `/proc/self/mountinfo` reports `EPOLLPRI` once per namespace change and
//! clears that flag as soon as it is polled, so the descriptor of one
//! [`LinuxMountWatch`] stays registered on the loop's single `epoll` descriptor
//! for the whole life of the handle. The readiness loop resolves the shared
//! mount user value, latches the notification in every open slot and wakes the
//! parked futures; no polling thread exists. Every wait first diffs the mount
//! table, so a change that landed before the first await is never missed.

use std::{
  cell::RefCell,
  future::poll_fn,
  os::fd::{AsRawFd, OwnedFd},
  rc::{Rc, Weak},
  task::{Poll, Waker},
};

use hio_linux_sys::mount::{LinuxMountWatch, snapshot_mount_li};
use hio_slab::{
  GenSlab, ReadyKey,
  wait::{WaitId, WaitSet},
};
use hio_trait::{
  IoError, IoResult, MountEvent, MountWatchDriver, TXT_FOREIGN_HANDLE, foreign_handle,
};
use libc::{EPOLLERR, EPOLLPRI};

use crate::epoll::{DriverInner, EpollDriver, MOUNT_UDATA, defer_mount_release};

/// Interest the mount descriptor registers on the loop.
///
/// `EPOLLIN` stays out of the mask even though `mounts_poll` reports it on
/// every call: a level-triggered read interest on `/proc/self/mountinfo` would
/// keep `epoll_wait` from ever sleeping.
const MOUNT_INTEREST: u32 = (EPOLLPRI | EPOLLERR) as u32;

/// One open mount watch waiting on the loop.
struct MountSlot {
  /// Whether the kernel reported a change since the last wait.
  dirty: bool,
  /// Waits parked on this slot.
  ///
  /// One watch may be awaited by several tasks at once, and even one task may
  /// wait on it more than once. The set names every registration on its own,
  /// so a cancelled wait removes exactly its own and an event wakes all the
  /// survivors; a lone wait stays on the inline slot and allocates nothing.
  wait: WaitSet,
}

impl MountSlot {
  /// A slot that observed no notification yet.
  const fn new() -> Self {
    Self {
      dirty: false,
      wait: WaitSet::new(),
    }
  }
}

/// Per-driver table of the mount watches registered on the loop.
///
/// Every interest carries the same [`MOUNT_UDATA`] user value, because a mount
/// change is a property of the namespace rather than of one descriptor: a
/// report raises every open watch, and each of them diffs the table itself.
/// The slot table therefore only tracks the waiters, not the kernel tokens.
pub(crate) struct MountState {
  /// Open slots, keyed by index and generation.
  slab: GenSlab<MountSlot>,
}

impl MountState {
  /// Empty mount table that opens its first slot on demand.
  #[inline]
  pub(crate) const fn new() -> Self {
    Self {
      slab: GenSlab::new(),
    }
  }

  /// Reserves one slot and reports its generation-guarded key.
  fn alloc(&mut self) -> ReadyKey {
    self.slab.insert(MountSlot::new())
  }

  /// Borrows the open slot named by `key`.
  fn slot_mut(&mut self, key: ReadyKey) -> Option<&mut MountSlot> {
    self.slab.get_mut(key)
  }

  /// Clears the pending notification of the open slot named by `key`.
  fn clear_dirty(&mut self, key: ReadyKey) {
    if let Some(slot) = self.slot_mut(key) {
      slot.dirty = false;
    }
  }

  /// Records one namespace change and wakes every parked task.
  pub(crate) fn on_event(&mut self, out_waker_li: &mut Vec<Waker>) {
    for (_, slot) in self.slab.iter_mut() {
      slot.dirty = true;
      slot.wait.drain(out_waker_li);
    }
  }

  /// Releases the slot named by `key`.
  ///
  /// Every parked waker leaves the slot so the caller drops it outside the loop
  /// borrow.
  /// A slot that was already released is no longer in the table, so a repeated
  /// release is a no-op.
  pub(crate) fn remove(&mut self, key: ReadyKey, out_waker_li: &mut Vec<Waker>) {
    if let Some(mut slot) = self.slab.remove(key) {
      slot.wait.drain(out_waker_li);
    }
  }

  /// Removes the registration `id` of the open slot named by `key`.
  ///
  /// The waker leaves the slot so the caller drops it outside the loop borrow.
  fn cancel(&mut self, key: ReadyKey, id: WaitId) -> Option<Waker> {
    self.slot_mut(key)?.wait.remove(id)
  }
}

/// Handle watching the Linux mount table on one [`EpollDriver`].
pub struct EpollMountWatch {
  /// Loop that owns the registration.
  inner: Weak<RefCell<DriverInner>>,
  /// Polled descriptor kept alive until the registration is removed.
  fd: Rc<OwnedFd>,
  /// Key of this watch's slot inside [`MountState`].
  slot: ReadyKey,
  /// Snapshot, close flag and diff state of the mount table.
  watch: LinuxMountWatch,
}

impl EpollMountWatch {
  /// Whether this handle is registered on `driver`.
  fn belongs_to(&self, driver: &EpollDriver) -> bool {
    self
      .inner
      .upgrade()
      .is_some_and(|owner| Rc::ptr_eq(&owner, driver.inner()))
  }
}

impl Drop for EpollMountWatch {
  fn drop(&mut self) {
    self.watch.close();
    // The descriptor stays alive while a queued release still needs it, so the
    // registration is always removed before the last reference can close it.
    let fd = Rc::clone(&self.fd);
    let Some(inner) = self.inner.upgrade() else {
      return;
    };
    let stale = match inner.try_borrow_mut() {
      Ok(mut inner) => {
        inner.unregister_fd(fd.as_raw_fd());
        let mut stale_li = Vec::new();
        inner.mount.remove(self.slot, &mut stale_li);
        stale_li
      }
      Err(_) => {
        // The handle dropped while its loop was borrowed, so the removal runs
        // on the next turn of this loop instead of re-entering the cell.
        defer_mount_release(self.inner.clone(), self.slot, fd);
        return;
      }
    };
    drop(stale);
  }
}

/// Clears the waker of a cancelled [`MountWatchDriver::mount_watch_next`].
struct MountWaitGuard<'a> {
  /// Loop that owns the slot.
  driver: &'a EpollDriver,
  /// Slot this future parks on.
  slot: ReadyKey,
  /// Registration this future wrote, so a guard only clears its own; `None`
  /// while it never parked.
  wait: WaitId,
}

impl Drop for MountWaitGuard<'_> {
  fn drop(&mut self) {
    if matches!(self.wait, WaitId::None) {
      return;
    }
    // The loop is only borrowed for the duration of one poll, so a wait that
    // drops during it leaves its stale registration behind and the slot
    // removal of the owning handle clears it with the slot.
    let stale = self
      .driver
      .inner()
      .try_borrow_mut()
      .ok()
      .and_then(|mut inner| inner.mount.cancel(self.slot, self.wait));
    drop(stale);
  }
}

/// Parks until the kernel reports a mount-table change on `watch`.
async fn wait_change(driver: &EpollDriver, watch: &EpollMountWatch) -> IoResult<()> {
  let mut guard = MountWaitGuard {
    driver,
    slot: watch.slot,
    wait: WaitId::None,
  };
  let res = poll_fn(|cx| {
    let (poll, stale) = {
      let mut inner = driver.inner().borrow_mut();
      let Some(slot) = inner.mount.slot_mut(watch.slot) else {
        return Poll::Ready(Err(IoError::closed()));
      };
      if slot.dirty {
        // The event already landed, so the diff runs without a kernel wait.
        slot.dirty = false;
        return Poll::Ready(Ok(()));
      }
      // Refreshing this wait's own registration keeps an idle re-poll free of
      // clones, and a changed waker leaves the old one for a drop after the
      // loop borrow ends. Two waits never overwrite each other.
      let (id, stale) = slot.wait.park(guard.wait, cx.waker());
      guard.wait = id;
      (Poll::Pending, stale)
    };
    drop(stale);
    poll
  })
  .await;
  drop(guard);
  res
}

/// Captures the mount table on the loop's disk worker.
#[cfg(feature = "fs")]
async fn snapshot_mount_li_async(driver: &EpollDriver) -> IoResult<Vec<MountEvent>> {
  let pool = driver.fs_pool()?;
  pool.run_blocking(snapshot_mount_li).await
}

/// Captures the mount table when the build carries no disk pool.
#[cfg(not(feature = "fs"))]
async fn snapshot_mount_li_async(_driver: &EpollDriver) -> IoResult<Vec<MountEvent>> {
  snapshot_mount_li()
}

impl MountWatchDriver for EpollDriver {
  type MountWatch = EpollMountWatch;

  fn mount_watch_open(&self) -> IoResult<Self::MountWatch> {
    let watch = LinuxMountWatch::open()?;
    // The slot is reserved and the descriptor registered under one borrow, so
    // the slot cannot be handed to another registration in between.
    let (slot, register_res) = {
      let mut inner = self.inner().borrow_mut();
      let slot = inner.mount.alloc();
      let register_res = inner.register_fd(watch.raw_fd(), MOUNT_UDATA, MOUNT_INTEREST);
      (slot, register_res)
    };
    if let Err(err) = register_res {
      let mut stale_li = Vec::new();
      self.inner().borrow_mut().mount.remove(slot, &mut stale_li);
      drop(stale_li);
      return Err(err);
    }
    Ok(EpollMountWatch {
      inner: Rc::downgrade(self.inner()),
      fd: watch.fd_rc(),
      slot,
      watch,
    })
  }

  async fn mount_watch_next(
    &self,
    watch: &Self::MountWatch,
    out_li: &mut Vec<MountEvent>,
  ) -> IoResult<usize> {
    if watch.watch.is_closed() {
      return Err(IoError::closed());
    }
    if !watch.belongs_to(self) {
      return Err(foreign_handle(TXT_FOREIGN_HANDLE));
    }
    loop {
      // A notification that arrived before this diff is about to be consumed by
      // the diff itself, so the flag is cleared first; otherwise the following
      // park would wake at once and take a second, redundant snapshot.
      self.inner().borrow_mut().mount.clear_dirty(watch.slot);
      // Diffing before parking makes a mount that landed before the first await,
      // or after an earlier wake, visible instead of being baselined away.
      let cur_li = snapshot_mount_li_async(self).await?;
      let added = watch.watch.apply_snapshot(cur_li, out_li)?;
      if added != 0 {
        return Ok(added);
      }
      if watch.watch.is_closed() {
        return Err(IoError::closed());
      }
      wait_change(self, watch).await?;
    }
  }

  fn mount_watch_close(&self, watch: Self::MountWatch) -> IoResult<()> {
    if !watch.belongs_to(self) {
      return Err(foreign_handle(TXT_FOREIGN_HANDLE));
    }
    // The handle's drop removes the registration from this loop.
    watch.watch.close();
    drop(watch);
    Ok(())
  }

  async fn mount_list(&self) -> IoResult<Vec<MountEvent>> {
    snapshot_mount_li_async(self).await
  }
}
