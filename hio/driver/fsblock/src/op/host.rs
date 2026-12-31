//! Backend contract and the pool handoff helper.

use std::{
  os::fd::{AsRawFd, OwnedFd, RawFd},
  rc::Rc,
};

use hio_posix::err::invalid_input;
use hio_trait::{IoResult, TXT_FOREIGN_FILE};

use crate::{file::BlockFile, pool::FsPool};

/// Kernel cap of one scatter/gather call, shared with the POSIX layer.
pub(super) const IOV_CAP: usize = hio_posix::MAX_IOV_CNT;

/// Message returned when an open job finished without a descriptor.
pub(super) const TXT_OPEN_NO_FD: &str = "open finished without a descriptor";

/// Backend state the generic file operations need from a readiness driver.
///
/// An implementation hands out the loop the handle belongs to and the lazily
/// started disk pool of that loop, so one operation body serves every backend
/// without naming its concrete driver type.
pub trait FsBlockHost {
  /// Type wrapped in the weak reference of a [`BlockFile`].
  type Owner;

  /// Owner shared with the file handles adopted by this loop.
  fn owner(&self) -> &Rc<Self::Owner>;

  /// Whether the disk pool of this loop has been started.
  fn fs_pool_started(&self) -> bool;

  /// Disk pool of this loop, started on its first file operation.
  fn fs_pool(&self) -> IoResult<&Rc<FsPool>>;

  /// Whether fast core-thread inline opens are allowed by host configuration.
  ///
  /// Returning `false` routes every open through the disk worker pool even when
  /// earlier worker opens were fast.
  #[inline]
  fn inline_open(&self) -> bool {
    true
  }

  /// Widens an allocation request to the granularity the platform requires.
  ///
  /// Darwin `F_PREALLOCATE` works on whole file-system blocks, so its host
  /// rounds the span; every other host keeps the exact requested range.
  #[inline]
  fn alloc_span(off: u64, len: u64) -> (u64, u64) {
    (off, len)
  }
}

/// Runs `f` on the disk worker against the descriptor of `fd_rc`.
///
/// The job carries `fd_rc` as its payload, so the core keeps the descriptor
/// open for the whole call without a duplicate: an in-flight operation pins it
/// even when the future is cancelled and the caller drops its handle.
pub async fn run_fd_blocking<T: Send + 'static>(
  pool: &Rc<FsPool>,
  fd_rc: Rc<OwnedFd>,
  f: impl FnOnce(RawFd) -> IoResult<T> + Send + 'static,
) -> IoResult<T> {
  let raw_fd = fd_rc.as_raw_fd();
  pool.run_blocking_with(fd_rc, move || f(raw_fd)).await
}

/// Runs a unit-result operation on the disk worker against `fd_rc`.
///
/// The result has no payload, so it travels in the job outcome and the call
/// avoids the result-slot allocation of [`run_fd_blocking`].
pub async fn run_fd_blocking_unit(
  pool: &Rc<FsPool>,
  fd_rc: Rc<OwnedFd>,
  f: impl FnOnce(RawFd) -> IoResult<()> + Send + 'static,
) -> IoResult<()> {
  let raw_fd = fd_rc.as_raw_fd();
  pool.run_blocking_unit_with(fd_rc, move || f(raw_fd)).await
}

/// Runs a boolean-result operation on the disk worker against `fd_rc`.
pub async fn run_fd_blocking_bool(
  pool: &Rc<FsPool>,
  fd_rc: Rc<OwnedFd>,
  f: impl FnOnce(RawFd) -> IoResult<bool> + Send + 'static,
) -> IoResult<bool> {
  let raw_fd = fd_rc.as_raw_fd();
  pool.run_blocking_bool_with(fd_rc, move || f(raw_fd)).await
}

/// Adopts the descriptor of `file` for one operation of `host`.
pub fn file_target<H: FsBlockHost>(host: &H, file: &BlockFile<H::Owner>) -> IoResult<Rc<OwnedFd>> {
  if !file.belongs_to(host.owner()) {
    return Err(invalid_input(TXT_FOREIGN_FILE));
  }
  file.cloned_fd()
}
