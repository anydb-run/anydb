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
}

hio_fsblock::fs_driver_impl!(
  EpollDriver,
  EpollFile,
  block = (block_size_byte_fd, logical_sector_byte_fd, discard_range_fd)
);
