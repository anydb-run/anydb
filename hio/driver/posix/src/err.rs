//! POSIX error conversion and syscall retry helpers.
//!
//! Every backend maps kernel failures the same way: the errno is captured by
//! [`last_os_err`], a signal interruption is retried in place, and a rejected
//! argument becomes an `InvalidInput` error with a static message.

use std::io;

use hio_trait::{IoError, IoResult};
use libc::{ECANCELED, EINTR, c_int};

/// Error reported by an operation that was cancelled before it ran.
#[inline]
pub fn cancelled_error() -> IoError {
  IoError::from(io::Error::from_raw_os_error(ECANCELED))
}

/// Whether a failed call must be retried because a signal interrupted it.
#[inline]
pub fn interrupted(err: &IoError) -> bool {
  err.kind() == io::ErrorKind::Interrupted
}

/// Builds one invalid-input error for a rejected argument.
#[inline]
pub fn invalid_input(txt: &'static str) -> IoError {
  IoError::invalid_input(txt)
}

/// Message returned when a scatter/gather table is wider than the kernel cap.
const TXT_IOV_LIMIT: &str = "scatter/gather slice count exceeds IOV_MAX";

/// Builds the error for a scatter/gather table wider than the kernel cap.
#[inline]
pub fn iov_limit_err() -> IoError {
  invalid_input(TXT_IOV_LIMIT)
}

/// Captures the error of the system call that just failed.
#[inline]
pub fn last_os_err() -> IoError {
  IoError::from(io::Error::last_os_error())
}

/// Builds the error the kernel reports for a range outside its offset type.
#[inline]
pub fn range_error() -> IoError {
  IoError::from(io::Error::from_raw_os_error(libc::EINVAL))
}

/// Runs one call and retries while a signal interrupts it.
///
/// The closure reports the failure as an [`IoError`], so a call of any return
/// type shares the same interruption loop.
pub fn retry_eintr_io<T>(mut call: impl FnMut() -> IoResult<T>) -> IoResult<T> {
  loop {
    match call() {
      Err(err) if err.raw_os_error() == Some(EINTR) => {}
      res => return res,
    }
  }
}

/// Runs one `c_int`-returning system call and retries an interruption.
pub fn retry_eintr(mut call: impl FnMut() -> c_int) -> IoResult<c_int> {
  retry_eintr_io(|| {
    let res = call();
    if res >= 0 {
      Ok(res)
    } else {
      Err(last_os_err())
    }
  })
}

/// Runs one `isize`-returning system call and retries an interruption.
pub fn retry_eintr_size(mut call: impl FnMut() -> isize) -> IoResult<usize> {
  retry_eintr_io(|| {
    let res = call();
    if res >= 0 {
      Ok(res as usize)
    } else {
      Err(last_os_err())
    }
  })
}

/// Whether a call would block.
///
/// This is also how `accept` reports an empty backlog and how `readv`/`writev`
/// report a full or empty socket buffer.
#[inline]
pub fn would_block(err: &IoError) -> bool {
  err.kind() == io::ErrorKind::WouldBlock
}
