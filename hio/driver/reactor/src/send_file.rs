//! Send-file retry skeleton shared by the readiness backends.
//!
//! A file range reaches a stream socket through one kernel call per chunk, so no
//! payload byte passes through user space. The policy around that call is the
//! same on every readiness loop: reject a handle this loop does not own, accept
//! only a stream socket, clamp the range to the signed kernel offset, retry a
//! short transfer from the advanced offset, stop at the file end, and park on
//! writable readiness only when the send buffer is full.
//!
//! [`SendFileHost`] supplies what actually differs: the platform call and the
//! largest range one call may move. The skeleton checks the cached writable bit
//! before every call, so a spurious wakeup never pays for a doomed call.

use std::os::fd::RawFd;

use hio_posix::{
  err::{interrupted, last_os_err, would_block},
  fs::{TXT_STREAM_ONLY, clamp_send_range},
};
use hio_trait::{IoError, IoResult, SockType};

use crate::{
  host::ReactorHost,
  net::{Sock, sock_target, wait_write},
};

/// Loop hook that moves one send-file step.
///
/// The loop owns the range bookkeeping; the backend owns the single kernel
/// call, because the argument order, the in/out offset and the way the moved
/// byte count is reported differ per platform.
pub trait SendFileHost: ReactorHost {
  /// Largest range one step moves.
  ///
  /// A backend whose kernel call already returns after a bounded amount uses
  /// `u64::MAX`; a backend with a wide kernel transfer caps it so a receiver
  /// that stops draining is noticed between chunks instead of after the whole
  /// range was handed to the kernel.
  const TRANSFER_MAX: u64;

  /// Moves one chunk of `len` bytes at `off` from `file_fd` into `sock_fd`.
  ///
  /// Returns the raw result of the kernel call and the bytes it advanced.
  /// A signal interruption is reported instead of retried here, so the skeleton
  /// classifies every failure in one place.
  fn send_file_step(file_fd: RawFd, sock_fd: RawFd, off: u64, len: u64) -> (isize, u64);
}

/// Transfers `len` bytes of the file at `file_fd` from `off` into `sock`.
///
/// The handle must belong to `driver` and still own its descriptor; the socket
/// must be a stream. A zero length returns before the range check, because a
/// zero `len` asks the kernel for "to the end of the file" and must never reach
/// it. A range clamped to nothing past the signed offset also returns zero.
pub async fn send_file_range<H: SendFileHost>(
  driver: &H,
  file_fd: RawFd,
  sock: &Sock<H>,
  off: u64,
  len: u64,
) -> IoResult<u64> {
  // Fail before the first wait when the handle is foreign or already closed.
  sock_target(driver, sock)?;
  // `sendfile` only writes to a stream socket; a datagram handle would either
  // fail at the kernel with a less useful error or silently mishandle the
  // file range.
  if sock.sock_type() != SockType::Stream {
    return Err(IoError::invalid_input(TXT_STREAM_ONLY));
  }
  if len == 0 {
    return Ok(0);
  }
  // An offset beyond the signed kernel field cannot name a byte, so the range
  // stops there instead of wrapping into a negative position.
  let mut remain = clamp_send_range(off, len)?;
  if remain == 0 {
    return Ok(0);
  }
  let ready = sock.ready();
  let mut sent = 0u64;
  // A partially accepted range leaves the cached write bit set, and a signal
  // interruption consumed nothing, so both retry the kernel directly; only a
  // `WouldBlock` clears the bit and parks on the next turn.
  while remain > 0 {
    if !ready.has(H::WRITE_MASK) {
      wait_write(sock).await?;
    }
    // A close takes the descriptor away from the handle, so the number is
    // re-read after every wait instead of staying cached across it.
    let sock_fd = sock_target(driver, sock)?;
    let chunk = remain.min(H::TRANSFER_MAX);
    // `clamp_send_range` keeps `off + sent` inside the signed offset, and the
    // step never advances further than the chunk it was handed.
    let (rc, moved) = H::send_file_step(file_fd, sock_fd, off + sent, chunk);
    debug_assert!(moved <= chunk, "a step advances at most its chunk");
    sent += moved;
    remain -= moved;
    if remain == 0 {
      break;
    }
    if rc >= 0 {
      if moved == 0 {
        // The file ended before the requested range was produced.
        break;
      }
      continue;
    }
    let err = last_os_err();
    if interrupted(&err) {
      continue;
    }
    if would_block(&err) {
      // The send buffer is full, which is ordinary backpressure: clear the
      // cached writable bit so the next turn parks until the loop reports it.
      ready.clear(H::CLEAR_WRITE);
      continue;
    }
    return Err(err);
  }
  Ok(sent)
}
