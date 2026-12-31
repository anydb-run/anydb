//! Submission-entry constructors for the core ring, poll, cancel and timeout
//! operations. The networking and filesystem constructors live in [`net`] and
//! [`fs`], gated wholesale by their feature.

#[cfg(any(
  feature = "net",
  feature = "fs",
  feature = "tcp",
  feature = "udp",
  feature = "uds"
))]
use std::os::fd::RawFd;

#[cfg(any(feature = "tcp", feature = "fs"))]
use libc::iovec;

use super::*;

impl Sqe {
  /// Creates an all-zero entry.
  #[inline]
  pub(crate) const fn zeroed() -> Self {
    Self {
      opcode: 0,
      flag: 0,
      ioprio: 0,
      fd: 0,
      off: 0,
      addr: 0,
      len: 0,
      op_flag: 0,
      user_data: 0,
      buf_index: 0,
      personality: 0,
      splice_fd_in: 0,
      addr3: 0,
      pad2: 0,
    }
  }

  /// Prepares a no-op request identified by `user_data`.
  #[inline]
  pub(crate) const fn prep_nop(user_data: u64) -> Self {
    Self {
      opcode: op_code::OP_NOP,
      fd: -1,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a level poll that reports `mask` events on `fd`.
  #[inline]
  pub(crate) const fn prep_poll_add(fd: i32, mask: u32, user_data: u64) -> Self {
    Self {
      opcode: op_code::OP_POLL_ADD,
      fd,
      // The kernel swaps the two 16-bit halves of `poll32_events` on a
      // big-endian build, so the event mask goes in the upper half there.
      #[cfg(target_endian = "big")]
      op_flag: mask.rotate_left(16),
      #[cfg(target_endian = "little")]
      op_flag: mask,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a level poll for readable data on `fd`.
  #[inline]
  pub(crate) const fn prep_poll_in(fd: i32, user_data: u64) -> Self {
    Self::prep_poll_add(fd, libc::POLLIN as u32, user_data)
  }

  /// Prepares an asynchronous close of `fd`.
  #[cfg(any(feature = "net", feature = "fs"))]
  #[inline]
  pub(crate) const fn prep_close(fd: RawFd, user_data: u64) -> Self {
    Self {
      opcode: op_code::OP_CLOSE,
      fd,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Addresses a registered file index instead of a raw descriptor.
  #[cfg(any(feature = "net", feature = "fs"))]
  #[inline]
  pub(crate) const fn with_fixed_file(mut self, fixed_idx: u32) -> Self {
    self.fd = fixed_idx as RawFd;
    self.flag |= IOSQE_FIXED_FILE;
    self
  }

  /// Addresses a registered file index when one is available.
  #[cfg(any(
    feature = "tcp",
    feature = "udp",
    feature = "uds",
    feature = "net",
    feature = "fs"
  ))]
  #[inline]
  pub(crate) const fn with_maybe_fixed(self, fixed_idx: Option<u32>) -> Self {
    match fixed_idx {
      Some(idx) => self.with_fixed_file(idx),
      None => self,
    }
  }

  /// Prepares a multishot poll that stays armed after every event.
  #[inline]
  pub(crate) const fn prep_poll_in_multi(fd: i32, user_data: u64) -> Self {
    let mut sqe = Self::prep_poll_in(fd, user_data);
    sqe.len = IORING_POLL_ADD_MULTI;
    sqe
  }

  /// Prepares a message that posts one completion on another ring.
  ///
  /// The target ring receives `target_user_data` in the completion, while this
  /// entry reports through `src_user_data`. `cqe_skip` suppresses the source
  /// completion when the message is delivered.
  #[inline]
  pub(crate) const fn prep_msg_ring(
    target_fd: i32,
    target_user_data: u64,
    src_user_data: u64,
    cqe_skip: bool,
  ) -> Self {
    Self {
      opcode: op_code::OP_MSG_RING,
      flag: Self::cqe_skip_flag(cqe_skip),
      fd: target_fd,
      // `off` becomes the target completion's `user_data`; `len` becomes its
      // `res`, and a zero message carries no payload.
      off: target_user_data,
      len: 0,
      user_data: src_user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a cancel that matches the request carrying `target_user_data`.
  #[inline]
  pub(crate) const fn prep_cancel_user_data(
    target_user_data: u64,
    cancel_user_data: u64,
    cqe_skip: bool,
  ) -> Self {
    Self {
      opcode: op_code::OP_ASYNC_CANCEL,
      flag: Self::cqe_skip_flag(cqe_skip),
      fd: -1,
      addr: target_user_data,
      user_data: cancel_user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a cancel that matches every in-flight request.
  #[inline]
  pub(crate) const fn prep_cancel_any(cancel_user_data: u64) -> Self {
    Self {
      opcode: op_code::OP_ASYNC_CANCEL,
      fd: -1,
      op_flag: IORING_ASYNC_CANCEL_ANY | IORING_ASYNC_CANCEL_ALL,
      user_data: cancel_user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a relative timeout whose deadline lives at `addr`.
  ///
  /// The deadline may sit in a byte-typed slot context, so the caller passes
  /// the already-known address instead of forcing a more-aligned Rust view of
  /// those bytes; the kernel only ever reads the address.
  #[inline]
  pub(crate) fn prep_timeout(addr: u64, user_data: u64) -> Self {
    Self {
      opcode: op_code::OP_TIMEOUT,
      fd: -1,
      addr,
      // One timespec, and a zero event count so the entry acts as a pure timer
      // that only the deadline or a cancellation can finish.
      len: 1,
      off: 0,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a deadline linked to the entry immediately before it.
  ///
  /// The preceding entry must carry [`IOSQE_IO_LINK`] so the kernel ties the two
  /// together; when the deadline expires first, the kernel cancels the linked
  /// request and reports `-ECANCELED` for it. `addr` names one `KernelTimespec`
  /// with a relative deadline, which must stay valid until the request ends.
  #[inline]
  pub(crate) fn prep_link_timeout(addr: u64, user_data: u64) -> Self {
    Self {
      opcode: op_code::OP_LINK_TIMEOUT,
      fd: -1,
      addr,
      // One timespec, and no flags in the offset word.
      len: 1,
      off: 0,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a removal of the armed timeout whose entry carries
  /// `target_user_data`.
  ///
  /// The kernel matches the removal against `addr`, the target entry's
  /// `user_data` (`io_uring/timeout.c` reads `tr->addr` from `sqe->addr`), and
  /// reports `-ENOENT` when that entry already ended, which is the normal
  /// outcome of a wait finished early. `user_data` names the removal entry
  /// itself, so its completion can be reaped as an internal one.
  #[inline]
  pub(crate) const fn prep_timeout_remove(target_user_data: u64, user_data: u64) -> Self {
    Self {
      opcode: op_code::OP_TIMEOUT_REMOVE,
      fd: -1,
      addr: target_user_data,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares an update that re-arms the armed timeout whose entry carries
  /// `target_user_data` to the relative deadline at `ts_addr`.
  ///
  /// `IORING_TIMEOUT_UPDATE` turns the removal opcode into an update. The kernel
  /// reads the target tag from `addr`, exactly like a plain removal, and the new
  /// timespec from `addr2`, which shares the offset of `off`; `len` stays zero.
  /// The timespec is copied during prep, so the driver may release it once the
  /// entry is accepted. A kernel without the update form rejects the entry with
  /// `-EINVAL`, which leaves the old deadline in force instead of cancelling it.
  #[inline]
  pub(crate) const fn prep_timeout_update(
    ts_addr: u64,
    target_user_data: u64,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_TIMEOUT_REMOVE,
      fd: -1,
      addr: target_user_data,
      len: 0,
      off: ts_addr,
      op_flag: IORING_TIMEOUT_UPDATE,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Per-entry flag that suppresses a successful completion.
  #[inline]
  const fn cqe_skip_flag(cqe_skip: bool) -> u8 {
    if cqe_skip { IOSQE_CQE_SKIP_SUCCESS } else { 0 }
  }

  /// Prepares a positional vectored read at `off` into the `iov_cnt` entries at `iov`.
  #[cfg(any(feature = "tcp", feature = "fs"))]
  #[inline]
  pub(crate) fn prep_readv_at(
    fd: RawFd,
    iov: *const iovec,
    iov_cnt: u32,
    off: u64,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_READV,
      fd,
      addr: iov.addr() as u64,
      len: iov_cnt,
      off,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a positional vectored write at `off` from the `iov_cnt` entries at `iov`.
  #[cfg(any(feature = "tcp", feature = "fs"))]
  #[inline]
  pub(crate) fn prep_writev_at(
    fd: RawFd,
    iov: *const iovec,
    iov_cnt: u32,
    off: u64,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_WRITEV,
      fd,
      addr: iov.addr() as u64,
      len: iov_cnt,
      off,
      user_data,
      ..Self::zeroed()
    }
  }
}

#[cfg(feature = "fs")]
mod fs;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds", feature = "net"))]
mod net;
#[cfg(all(feature = "fs", feature = "tcp"))]
pub(crate) use net::SpliceSpec;
