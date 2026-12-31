#![cfg(all(target_os = "linux", feature = "watch"))]

//! Mount-table watch for the `io_uring` completion loop.
//!
//! The shared [`LinuxMountWatch`] descriptor owns the snapshot, close flag and
//! diff state, while the completion loop waits on it with one `POLL_ADD` entry
//! per wait and lets the ring cancel the entry when the future is dropped. A
//! wait or close issued by a different `io_uring` driver is rejected instead of
//! polling a descriptor that loop never prepared.

use std::{
  cell::RefCell,
  os::fd::OwnedFd,
  rc::{Rc, Weak},
};

use hio_linux_sys::mount::{LinuxMountWatch, snapshot_mount_li};
use hio_posix::err::invalid_input;
use hio_trait::{IoError, IoResult, MountEvent, MountWatchDriver, TXT_FOREIGN_MOUNT};
use libc::{POLLERR, POLLPRI};

use crate::{
  cancel::OpFuture,
  uring::{DriverInner, UringDriver},
  watch::PollFdOp,
};

/// Interest one `POLL_ADD` entry waits for.
///
/// The kernel reports `EPOLLIN` on every poll of `/proc/self/mountinfo`, so a
/// read interest would complete every wait immediately; only the priority flag
/// and the error flag announce a real namespace change.
const MOUNT_POLL_MASK: u32 = POLLPRI as u32 | POLLERR as u32;

/// Mount watch opened by one `io_uring` loop.
///
/// The completion loop arms no persistent registration, so only the owner
/// token has to travel with the handle: a wait or close issued by a different
/// `io_uring` driver is rejected instead of polling a descriptor that loop
/// never prepared.
pub struct UringMountWatch {
  /// Loop that opened the watch.
  owner: Weak<RefCell<DriverInner>>,
  /// Snapshot, close flag and diff state of the mount table.
  inner: LinuxMountWatch,
}

impl UringMountWatch {
  /// Whether this handle was opened by `driver`.
  fn belongs_to(&self, driver: &UringDriver) -> bool {
    self
      .owner
      .upgrade()
      .is_some_and(|owner| Rc::ptr_eq(&owner, &driver.inner))
  }

  /// Whether the watch was closed.
  #[inline]
  fn is_closed(&self) -> bool {
    self.inner.is_closed()
  }

  /// Marks the watch closed.
  #[inline]
  fn close(&self) {
    self.inner.close();
  }

  /// Descriptor the loop polls for a mount table change.
  #[inline]
  fn fd_rc(&self) -> Rc<OwnedFd> {
    self.inner.fd_rc()
  }

  /// Re-reads the mount table and appends the changes into `out_li`.
  fn apply_snapshot(
    &self,
    cur_li: Vec<MountEvent>,
    out_li: &mut Vec<MountEvent>,
  ) -> IoResult<usize> {
    self.inner.apply_snapshot(cur_li, out_li)
  }
}

/// Captures the mount table on the loop's disk worker.
#[cfg(feature = "fs")]
async fn snapshot_mount_li_async(driver: &UringDriver) -> IoResult<Vec<MountEvent>> {
  let pool = driver.fs_pool()?;
  pool.run_blocking(snapshot_mount_li).await
}

/// Captures the mount table when the build carries no disk pool.
#[cfg(not(feature = "fs"))]
async fn snapshot_mount_li_async(_driver: &UringDriver) -> IoResult<Vec<MountEvent>> {
  snapshot_mount_li()
}

impl MountWatchDriver for UringDriver {
  type MountWatch = UringMountWatch;

  fn mount_watch_open(&self) -> IoResult<Self::MountWatch> {
    let inner = LinuxMountWatch::open()?;
    Ok(UringMountWatch {
      owner: Rc::downgrade(&self.inner),
      inner,
    })
  }

  async fn mount_watch_next(
    &self,
    watch: &Self::MountWatch,
    out_li: &mut Vec<MountEvent>,
  ) -> IoResult<usize> {
    if !watch.belongs_to(self) {
      return Err(invalid_input(TXT_FOREIGN_MOUNT));
    }
    loop {
      // The diff runs before the first submission, so a mount that landed
      // before this await is reported instead of being waited for forever.
      let cur_li = snapshot_mount_li_async(self).await?;
      let added = watch.apply_snapshot(cur_li, out_li)?;
      if added != 0 {
        return Ok(added);
      }
      if watch.is_closed() {
        return Err(IoError::closed());
      }
      // The descriptor owner travels inside the entry, so a dropped future
      // leaves the descriptor open until the kernel cancels the wait.
      OpFuture::new(&self.inner, PollFdOp::owned(watch.fd_rc(), MOUNT_POLL_MASK)).await?;
    }
  }

  fn mount_watch_close(&self, watch: Self::MountWatch) -> IoResult<()> {
    if !watch.belongs_to(self) {
      return Err(invalid_input(TXT_FOREIGN_MOUNT));
    }
    watch.close();
    drop(watch);
    Ok(())
  }

  async fn mount_list(&self) -> IoResult<Vec<MountEvent>> {
    snapshot_mount_li_async(self).await
  }
}
