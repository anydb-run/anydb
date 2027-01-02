#![cfg(all(target_os = "linux", feature = "fs"))]

//! Linux file-system primitives on the shared blocking file engine.
//!
//! `epoll` cannot drive a regular file, so every call that may park is handed to
//! the disk worker of the loop and its outcome returns through
//! [`hio_fsblock::FsPool`]. The generic operation bodies live in
//! [`hio_fsblock::op`], so this module only binds the driver to that engine.

use std::{cell::RefCell, os::fd::OwnedFd, rc::Rc};

use hio_fsblock::{FsBlockHost, FsPool, op};
use hio_linux_sys::block::{block_size_byte_fd, discard_range_fd, logical_sector_byte_fd};
use hio_trait::IoResult;

use crate::epoll::{DriverInner, EpollDriver};

hio_fsblock::impl_fsblock_file!(EpollFile, RefCell<DriverInner>);

impl FsBlockHost for EpollDriver {
  type Owner = RefCell<DriverInner>;

  #[inline]
  fn owner(&self) -> &Rc<Self::Owner> {
    self.inner()
  }

  #[inline]
  fn fs_pool_started(&self) -> bool {
    EpollDriver::fs_pool_started(self)
  }

  #[inline]
  fn fs_pool(&self) -> IoResult<&Rc<FsPool>> {
    EpollDriver::fs_pool(self)
  }

  #[inline]
  fn inline_open(&self) -> bool {
    self.cfg().inline_open
  }
}

impl EpollDriver {
  /// Adopts a file without reopening it. An error drops the owned descriptor.
  pub fn file_from_owned_fd(&self, fd: OwnedFd) -> IoResult<EpollFile> {
    op::file_from_owned_fd(self, fd).map(EpollFile::from_block)
  }

  /// Adopts the descriptor of `file` for one send-file operation of this loop.
  #[cfg(feature = "tcp")]
  pub(crate) fn file_target(&self, file: &EpollFile) -> IoResult<Rc<OwnedFd>> {
    op::file_target(self, file.inner_block())
  }

  /// Queries the usable capacity of `file` in bytes.
  ///
  /// A block device is queried with `BLKGETSIZE64` on the disk worker, so the
  /// ioctl never runs on the event-loop thread; a regular file reports its
  /// `st_size`.
  pub async fn block_size_byte(&self, file: &EpollFile) -> IoResult<u64> {
    op::block_size_byte(self, file.inner_block(), block_size_byte_fd).await
  }

  /// Queries the logical sector size of `file` in bytes.
  ///
  /// A block device is queried with `BLKSSZGET` on the disk worker; a regular
  /// file reports the base page size.
  pub async fn logical_sector_byte(&self, file: &EpollFile) -> IoResult<u32> {
    op::logical_sector_byte(self, file.inner_block(), logical_sector_byte_fd).await
  }

  /// Discards `[offset, offset + len)` of `file`.
  ///
  /// `BLKDISCARD` on a block device and `fallocate` hole punching on a regular
  /// file both run on the disk worker, so neither syscall parks the loop.
  pub async fn discard_range(&self, file: &EpollFile, offset: u64, len: u64) -> IoResult<()> {
    op::discard_range(self, file.inner_block(), offset, len, discard_range_fd).await
  }
}

hio_fsblock::fs_driver_impl!(
  EpollDriver,
  EpollFile,
  block = (block_size_byte_fd, logical_sector_byte_fd, discard_range_fd)
);
