#![cfg(all(target_os = "macos", feature = "fs"))]

//! macOS file-system primitives on the shared blocking file engine.
//!
//! `kqueue` cannot drive a regular file, so every call that may park is handed
//! to the disk worker of the loop and its outcome returns through
//! [`hio_fsblock::FsPool`]. The generic operation bodies live in
//! [`hio_fsblock::op`], while Darwin durability, allocation, block-device and
//! discard differences stay in `hio_posix::fs`.
//!
//! A descriptor opened with `direct` or `no_cache` bypasses the unified cache
//! through `F_NOCACHE`, and every transfer over it must keep its buffer and its
//! file range on `hio_buf::io_align` granules. The buffer side is owned by
//! [`hio_buf::AlignedBuf`]; `FsDriver::file_alloc` expands its request through
//! [`FsBlockHost::alloc_span`] so the `F_PREALLOCATE` range covers whole pages
//! even when the caller asked for a sub-page span.

use std::{cell::RefCell, rc::Rc};
#[cfg(feature = "tcp")]
use std::{
  future::Future,
  os::fd::{AsRawFd, OwnedFd},
};

use hio_buf::io_align;
use hio_fsblock::{FsBlockHost, FsPool, op};
use hio_posix::fs::{block_size_byte_fd, discard_range_fd, logical_sector_byte_fd};
use hio_trait::IoResult;
#[cfg(feature = "tcp")]
use hio_trait::SendFileDriver;

use crate::{
  kqueue::{DriverInner, MacDriver},
  tune,
};

hio_fsblock::impl_fsblock_file!(MacFile, RefCell<DriverInner>);

impl FsBlockHost for MacDriver {
  type Owner = RefCell<DriverInner>;

  #[inline]
  fn owner(&self) -> &Rc<Self::Owner> {
    self.inner()
  }

  #[inline]
  fn fs_pool_started(&self) -> bool {
    MacDriver::fs_pool_started(self)
  }

  #[inline]
  fn fs_pool(&self) -> IoResult<&Rc<FsPool>> {
    MacDriver::fs_pool(self)
  }

  #[inline]
  fn inline_open(&self) -> bool {
    self.cfg().inline_open
  }

  /// Widens the request to whole `F_PREALLOCATE` blocks.
  ///
  /// A span whose rounded end would cross the signed offset bound, or is
  /// unrepresentable outright, keeps its original values so the generic range
  /// check reports the exact `EINVAL`.
  #[inline]
  fn alloc_span(off: u64, len: u64) -> (u64, u64) {
    tune::align_span(off, len, io_align() as u64).unwrap_or((off, len))
  }
}

#[cfg(feature = "tcp")]
impl MacDriver {
  /// Adopts the descriptor of `file` for one send-file operation of this loop.
  ///
  /// The returned clone keeps the descriptor open until the completion is
  /// drained, even when the caller cancels the future and drops the handle.
  pub(crate) fn file_target(&self, file: &MacFile) -> IoResult<Rc<OwnedFd>> {
    op::file_target(self, file.inner_block())
  }
}

hio_fsblock::fs_driver_impl!(
  MacDriver,
  MacFile,
  block = (block_size_byte_fd, logical_sector_byte_fd, discard_range_fd)
);

#[cfg(feature = "tcp")]
impl SendFileDriver for MacDriver {
  fn send_file_raw<'a>(
    &'a self,
    file: &'a Self::File,
    sock: &'a Self::Sock,
    off: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<u64>> + use<'a> {
    let target = self.file_target(file);
    async move {
      // The clone keeps the descriptor open across the wait for writability, so
      // a cancelled transfer can never hand the kernel a closed number.
      let fd_rc = target?;
      self.send_file_fd(fd_rc.as_raw_fd(), sock, off, len).await
    }
  }
}
