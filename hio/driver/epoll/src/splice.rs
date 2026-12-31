#![cfg(all(target_os = "linux", feature = "fs", feature = "tcp"))]

//! Linux `sendfile` transfer from a file to a stream socket.
//!
//! `sendfile` copies a file range into a socket inside the kernel, so no byte of
//! the payload reaches user space and a chunk costs one system call instead of a
//! read followed by a write. The shared skeleton in `hio_reactor` owns the
//! range bookkeeping and the writable backpressure; this backend only supplies
//! the single kernel call and its chunk cap.

use std::{
  future::Future,
  os::fd::{AsRawFd, RawFd},
};

use hio_reactor::send_file::{SendFileHost, send_file_range};
use hio_trait::{IoResult, SendFileDriver};
use libc::{off_t, sendfile};

use crate::epoll::EpollDriver;

impl SendFileHost for EpollDriver {
  /// A wide range is split so a receiver that stops draining is noticed between
  /// chunks instead of after the whole range was handed to the kernel.
  const TRANSFER_MAX: u64 = 1 << 20;

  fn send_file_step(file_fd: RawFd, sock_fd: RawFd, off: u64, len: u64) -> (isize, u64) {
    // `off` is inside `off_t::MAX`, so the cast never makes the offset negative.
    let mut cur = off as off_t;
    // SAFETY: `sock_fd` is a live stream socket of this loop, `file_fd` owns a
    // live descriptor for the whole transfer, and `cur` is the writable offset
    // the kernel advances by the bytes it moved.
    let rc = unsafe { sendfile(sock_fd, file_fd, &raw mut cur, len as usize) };
    // A failed call leaves `cur` untouched, so it reports no progress.
    (rc, (cur as u64) - off)
  }
}

impl SendFileDriver for EpollDriver {
  fn send_file_raw<'a>(
    &'a self,
    file: &'a Self::File,
    sock: &'a Self::Sock,
    off: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<u64>> + use<'a> {
    let file_fd = self.file_target(file);
    async move {
      // The clone keeps the descriptor open across every wait, so a cancelled
      // transfer or a dropped handle can never hand the kernel a closed number.
      let file_fd = file_fd?;
      send_file_range(self, file_fd.as_raw_fd(), &sock.0, off, len).await
    }
  }
}
