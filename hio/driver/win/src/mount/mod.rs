#![cfg(all(target_os = "windows", feature = "watch"))]

//! Windows drive-volume mount table watch ([`MountWatchDriver`]).
//!
//! Windows exposes no mount table file to poll. The configuration manager owns
//! the authoritative volume-interface stream, so one `CM_Register_Notification`
//! registration on `GUID_DEVINTERFACE_VOLUME` feeds this loop instead of a
//! background thread. Its callback runs on a system thread and only posts a
//! [`MOUNT_NOTIFY_KEY`] record into the loop's completion port; the loop then
//! diffs a fresh `GetLogicalDriveStringsW` snapshot against the one the watch
//! observed last, with the snapshot itself taken on the offload worker.
//!
//! # Snapshot offload
//!
//! [`snapshot_mount_li`] queries every volume with `GetDriveTypeW`,
//! `GetVolumeInformationW` and `GetDiskFreeSpaceExW`. On a stale or unreachable
//! network volume (SMB, WebDAV) the redirector blocks each query until its own
//! timeout expires, so the snapshot runs on the shared blocking worker and
//! never on the event-loop thread: the loop keeps harvesting completions,
//! wakes and timers while a dead volume answers. The first
//! [`MountWatchDriver::mount_watch_next`] therefore produces the full snapshot
//! from an empty previous list, diffing it into a batch of `Mounted` events.
//! A drive without media and a disconnected share drop out of the snapshot,
//! while every other volume-query failure aborts it and reaches the caller.
//!
//! [`MountState`] reference-counts the open [`WinMountWatch`] handles: the
//! first handle registers the notification and the last one unregisters it, so
//! a driver that never watches the mount table also never loads `cfgmgr32.dll`.

use std::{
  cell::{Cell, RefCell},
  future::poll_fn,
  rc::{Rc, Weak},
  task::{Context, Poll},
};

use hio_slab::wait::WaitId;
use hio_trait::{IoResult, MountEvent, MountWatchDriver, TXT_FOREIGN_MOUNT, diff_mount_snapshot};

use crate::{
  error::{input_error, invalid_handle},
  iocp::{DriverInner, WinDriver},
};

mod cm;
mod snapshot;
mod watch_table;

use snapshot::snapshot_mount_li;
pub(crate) use watch_table::MountState;

/// Removes the registration of a cancelled [`MountWatchDriver::mount_watch_next`].
struct MountWaitGuard<'a> {
  /// Loop that owns the slot.
  driver: &'a WinDriver,
  /// Watch identifier this future parked on.
  id: usize,
  /// Registration this future owns, so a guard removes exactly its own and
  /// never the registration of a concurrent wait; `None` while it never parked.
  wait_id: WaitId,
}

impl Drop for MountWaitGuard<'_> {
  fn drop(&mut self) {
    if matches!(self.wait_id, WaitId::None) {
      return;
    }
    // The removed waker drops outside the driver borrow; a borrow conflict
    // here means the loop topology is broken, matching `close_inner`.
    let stale = {
      let mut inner = self.driver.inner().borrow_mut();
      inner.mount.cancel_waker(self.id, self.wait_id)
    };
    drop(stale);
  }
}

/// Restores a consumed notification when an async snapshot fails or drops.
struct SnapshotGuard<'a> {
  /// Loop that owns the slot.
  driver: &'a WinDriver,
  /// Watch identifier whose notification was consumed.
  id: usize,
  /// Overflow flag consumed with the notification.
  missed: bool,
  /// Armed until the snapshot commits or is superseded by a newer one.
  armed: bool,
}

impl Drop for SnapshotGuard<'_> {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    let mut waker_li = Vec::new();
    {
      let mut inner = self.driver.inner().borrow_mut();
      inner
        .mount
        .restore_pending(self.id, self.missed, &mut waker_li);
    }
    for waker in waker_li {
      waker.wake();
    }
  }
}

/// Handle watching the Windows drive-volume mount table on one [`WinDriver`].
pub struct WinMountWatch {
  /// Identifier inside [`MountState`].
  id: usize,
  /// Idempotent close flag.
  closed: Cell<bool>,
  /// Loop this watch belongs to.
  driver: Weak<RefCell<DriverInner>>,
  /// Stamp handed to the next snapshot; grows with the offload submission order.
  next_seq: Cell<u64>,
  /// Stamp of the snapshot the baseline was last committed from, or zero while
  /// no baseline exists yet.
  prev_seq: Cell<u64>,
  /// Sorted snapshot the last delivered event batch was diffed against.
  prev_li: RefCell<Vec<MountEvent>>,
}

impl WinMountWatch {
  /// Claims the submission stamp of the next snapshot.
  ///
  /// Stamps only grow and the offload worker runs one snapshot at a time in
  /// submission order, so a larger stamp always sampled a mount table at least
  /// as new as a smaller one. Zero stays reserved for the unset baseline.
  fn claim_seq(&self) -> u64 {
    let seq = self.next_seq.get() + 1;
    self.next_seq.set(seq);
    seq
  }

  /// Folds `cur_li`, stamped `seq`, into the baseline under submission order.
  ///
  /// Concurrent waits may resume in any order. A snapshot older than the
  /// committed one observed a mount table that a newer snapshot has already
  /// folded in, so it is dropped without diffing or rewinding `prev_li`.
  fn apply_snapshot(
    &self,
    seq: u64,
    cur_li: Vec<MountEvent>,
    missed: bool,
    out_li: &mut Vec<MountEvent>,
  ) -> Option<usize> {
    if seq <= self.prev_seq.get() {
      return None;
    }
    self.prev_seq.set(seq);
    Some(diff_mount_snapshot(
      &mut self.prev_li.borrow_mut(),
      cur_li,
      missed,
      out_li,
    ))
  }

  /// Detaches this watch and unregisters the notification with the last handle.
  fn close_inner(&self) {
    if self.closed.get() {
      return;
    }
    let Some(inner_rc) = self.driver.upgrade() else {
      self.closed.set(true);
      return;
    };
    // The handle closes only outside the driver borrow. A borrow conflict means
    // the topology is broken: `close_inner` is the sole cleanup entry point, so
    // requiring the borrow surfaces the bug instead of silently leaving the
    // slot, its parked wakers and the notification registration behind.
    let mut stale_li = Vec::new();
    let notify = {
      let mut inner = inner_rc.borrow_mut();
      self.closed.set(true);
      inner.mount.close(self.id, &mut stale_li)
    };
    // Unregister before any user waker can drop: a waker destructor may release
    // the last driver reference, and the callback must never post into a closed
    // completion port. `inner_rc` still holds the loop, so the IOCP handle is
    // alive for the whole `CM_Unregister_Notification` call.
    drop(notify);
    drop(stale_li);
    drop(inner_rc);
  }
}

impl Drop for WinMountWatch {
  fn drop(&mut self) {
    self.close_inner();
  }
}

impl WinDriver {
  /// Whether this loop holds a live volume-interface notification.
  #[cfg(feature = "test-support")]
  pub fn mount_notify_active(&self) -> bool {
    self.inner().borrow().mount.is_active()
  }

  /// Notification registrations this loop unregistered so far.
  #[cfg(feature = "test-support")]
  pub fn mount_unregister_cnt(&self) -> u64 {
    self.inner().borrow().mount.unregister_cnt()
  }

  /// Raises one volume-change record as the system callback would.
  ///
  /// Tests use it to wake parked watches without a real device change.
  #[cfg(feature = "test-support")]
  pub fn mount_notify_test(&self) {
    let mut waker_li = Vec::new();
    self.inner().borrow_mut().mount.on_notify(&mut waker_li);
    for waker in waker_li {
      waker.wake();
    }
  }

  /// Polls the mount notification of `watch` and installs its waker when idle.
  fn poll_mount_notify(
    &self,
    watch: &WinMountWatch,
    cx: &mut Context<'_>,
    wait_guard: &mut MountWaitGuard<'_>,
  ) -> Poll<IoResult<(bool, u64)>> {
    if watch.closed.get() {
      return Poll::Ready(Err(invalid_handle()));
    }
    let Some(owner) = watch.driver.upgrade() else {
      return Poll::Ready(Err(invalid_handle()));
    };
    if !Rc::ptr_eq(&owner, self.inner()) {
      return Poll::Ready(Err(input_error(TXT_FOREIGN_MOUNT)));
    }
    let mut stale_waker = None;
    let outcome = {
      let mut inner = self.inner().borrow_mut();
      match inner.mount.take_notify(watch.id) {
        Some(pending) => Poll::Ready(Ok(pending)),
        // Refresh only this wait's registration; a replaced waker leaves the
        // borrow, and two concurrent waits never overwrite each other.
        None => match inner
          .mount
          .park_waker(watch.id, wait_guard.wait_id, cx.waker())
        {
          Some((wait_id, stale)) => {
            wait_guard.wait_id = wait_id;
            stale_waker = stale;
            Poll::Pending
          }
          None => Poll::Ready(Err(invalid_handle())),
        },
      }
    };
    drop(stale_waker);
    outcome
  }
}

impl MountWatchDriver for WinDriver {
  type MountWatch = WinMountWatch;

  fn mount_watch_open(&self) -> IoResult<Self::MountWatch> {
    let iocp = self.iocp_raw();
    let id = {
      let mut inner = self.inner().borrow_mut();
      inner.mount.ensure_notify(iocp)?;
      inner.mount.alloc_id()
    };
    // No snapshot runs here: the registration precedes the slot, so a change
    // that lands before the first poll marks it dirty and is part of the full
    // snapshot that poll takes.
    Ok(WinMountWatch {
      id,
      closed: Cell::new(false),
      driver: Rc::downgrade(self.inner()),
      next_seq: Cell::new(0),
      prev_seq: Cell::new(0),
      prev_li: RefCell::new(Vec::new()),
    })
  }

  async fn mount_watch_next(
    &self,
    watch: &Self::MountWatch,
    out_li: &mut Vec<MountEvent>,
  ) -> IoResult<usize> {
    loop {
      let mut wait_guard = MountWaitGuard {
        driver: self,
        id: watch.id,
        wait_id: WaitId::None,
      };
      let (missed, taken_gen) =
        poll_fn(|cx| self.poll_mount_notify(watch, cx, &mut wait_guard)).await?;
      drop(wait_guard);
      let mut snap_guard = SnapshotGuard {
        driver: self,
        id: watch.id,
        missed,
        armed: true,
      };
      let seq = watch.claim_seq();
      // Volume queries run on the offload worker; see the module doc.
      let snap = self.offload()?.run_blocking(snapshot_mount_li).await?;
      snap_guard.armed = false;
      if seq <= watch.prev_seq.get() {
        continue;
      }
      self
        .inner()
        .borrow_mut()
        .mount
        .commit_notify(watch.id, taken_gen);
      let Some(added) = watch.apply_snapshot(seq, snap, missed, out_li) else {
        continue;
      };
      if added == 0 {
        continue;
      }
      return Ok(added);
    }
  }

  fn mount_watch_close(&self, watch: Self::MountWatch) -> IoResult<()> {
    // A handle opened by another loop keeps its slot and shared registration
    // there; rejecting the close before it is marked leaves the owner to
    // release them on drop.
    if !watch.closed.get()
      && watch
        .driver
        .upgrade()
        .is_some_and(|owner| !Rc::ptr_eq(&owner, self.inner()))
    {
      return Err(input_error(TXT_FOREIGN_MOUNT));
    }
    watch.close_inner();
    drop(watch);
    Ok(())
  }

  async fn mount_list(&self) -> IoResult<Vec<MountEvent>> {
    self.offload()?.run_blocking(snapshot_mount_li).await
  }
}
