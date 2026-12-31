#![cfg(all(target_os = "linux", feature = "watch"))]

//! `io_uring` watch layer: directory, process-exit and raw-descriptor waits.
//!
//! Each wait submits one `POLL_ADD` entry through [`OpFuture`], so the ring
//! wakes the parked task and no background watcher thread exists. A descriptor
//! owned by the watch travels inside the operation token, which keeps it open
//! until the completion lands even when the future is dropped and cancelled.

use std::{
  cell::RefCell,
  io,
  mem::MaybeUninit,
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  rc::Rc,
};

use hio_linux_sys::watch::{LinuxDirWatch, drive_dir_watch, wait_proc_exit, wait_raw_fd};
use hio_posix::err::retry_eintr;
use hio_slab::SlotKey;
use hio_trait::{
  DirEvent, IoError, IoResult, PathView, ProcExitStatus, RawPollKind, RawPollReady, WatchDriver,
  WatchFilter,
};
use libc::{F_DUPFD_CLOEXEC, POLLIN, fcntl};

use crate::{
  cancel::{CTX_BYTE_CNT, OpFuture, UringOp},
  uring::{DriverInner, UringDriver, abi::Sqe, op_code},
};

/// One `POLL_ADD` wait registered on the ring.
pub(crate) struct PollFdOp {
  /// Descriptor polled by the entry.
  fd: RawFd,
  /// Poll mask the kernel reports readiness for.
  mask: u32,
  /// Descriptor owner kept alive until the completion lands.
  hold: Rc<OwnedFd>,
}

impl PollFdOp {
  /// Polls a descriptor owned by `fd`, keeping it open for the whole wait.
  #[inline]
  pub(crate) fn owned(fd: Rc<OwnedFd>, mask: u32) -> Self {
    Self {
      fd: fd.as_raw_fd(),
      mask,
      hold: fd,
    }
  }
}

impl UringOp for PollFdOp {
  type Raw = Rc<OwnedFd>;
  type Output = IoResult<u32>;

  #[inline]
  fn kind(&self) -> u8 {
    op_code::OP_POLL_ADD
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let Self { fd, mask, hold } = self;
    (Sqe::prep_poll_add(fd, mask, key.encode()), hold)
  }

  /// # Safety
  ///
  /// Inherits the contract of the corresponding trait method.
  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> IoResult<u32> {
    drop(raw);
    if res < 0 {
      Err(IoError::from(io::Error::from_raw_os_error(-res)))
    } else {
      Ok(res as u32)
    }
  }

  #[inline]
  fn fail(self, err: IoError) -> IoResult<u32> {
    Err(err)
  }
}

impl WatchDriver for UringDriver {
  type DirWatch = LinuxDirWatch;
  type WatchRawHandle = RawFd;

  fn dir_watch_open(&self, path: PathView<'_>, filter: WatchFilter) -> IoResult<Self::DirWatch> {
    self.inotify_mux()?.add_watch(path, filter)
  }

  async fn dir_watch_next(
    &self,
    watch: &Self::DirWatch,
    out_li: &mut Vec<DirEvent>,
  ) -> IoResult<usize> {
    drive_dir_watch(watch, out_li, || async {
      OpFuture::new(&self.inner, PollFdOp::owned(watch.fd_rc(), POLLIN as u32)).await?;
      Ok(())
    })
    .await
  }

  fn dir_watch_close(&self, watch: Self::DirWatch) -> IoResult<()> {
    watch.close();
    drop(watch);
    Ok(())
  }

  async fn proc_wait_exit(&self, pid: u32) -> IoResult<ProcExitStatus> {
    wait_proc_exit(pid, |fd| {
      OpFuture::new(&self.inner, PollFdOp::owned(fd, POLLIN as u32))
    })
    .await
  }

  async fn raw_fd_wait(
    &self,
    handle: Self::WatchRawHandle,
    kind: RawPollKind,
  ) -> IoResult<RawPollReady> {
    // Each wait owns a private duplicate, so closing `handle` after the first
    // `Pending` cannot make the entry poll an unrelated descriptor that reused
    // its number before the ring submits the SQE.
    wait_raw_fd(handle, kind, |mask| async move {
      let dup = retry_eintr(|| {
        // SAFETY: `fcntl` reads `handle` and returns a fresh descriptor.
        unsafe { fcntl(handle, F_DUPFD_CLOEXEC, 3) }
      })?;
      // SAFETY: `dup` is a fresh descriptor this future solely owns.
      let dup = Rc::new(unsafe { OwnedFd::from_raw_fd(dup) });
      OpFuture::new(&self.inner, PollFdOp::owned(dup, mask)).await
    })
    .await
  }
}
