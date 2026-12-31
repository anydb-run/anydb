//! Non-blocking send and receive on descriptors parked outside the main loop.
//!
//! Both the Linux and the macOS idle watch park connections behind a bare
//! descriptor, so the retry-and-classify loop lives here instead of in each
//! backend.

use std::os::fd::RawFd;

use hio_trait::IoResult;
#[cfg(target_os = "linux")]
use libc::MSG_NOSIGNAL;
use libc::{c_int, recv, send};

use crate::err::retry_eintr_size;

/// Send flag suppressing `SIGPIPE` where the platform supports it.
#[cfg(target_os = "linux")]
const SEND_FLAG: c_int = MSG_NOSIGNAL;
/// macOS has no `MSG_NOSIGNAL`; the loop ignores `SIGPIPE` on its own.
#[cfg(not(target_os = "linux"))]
const SEND_FLAG: c_int = 0;

/// Issues one non-blocking receive on `fd`, retrying an interruption.
///
/// A `WouldBlock` failure keeps its portable kind, because [`IoError`] maps the
/// standard classification directly.
///
/// [`IoError`]: hio_trait::IoError
///
/// # Errors
///
/// Reports a would-block when no bytes are queued, or a socket error.
pub fn try_recv(fd: RawFd, buf: &mut [u8]) -> IoResult<usize> {
  retry_eintr_size(|| {
    // SAFETY: `fd` is a live non-blocking socket and `buf` offers `buf.len()`
    // writable bytes for the duration of the call.
    unsafe { recv(fd, buf.as_mut_ptr().cast(), buf.len(), 0) }
  })
}

/// Issues one non-blocking send on `fd`, retrying an interruption.
///
/// # Errors
///
/// Reports a would-block when the send buffer is full, or a socket error.
pub fn try_send(fd: RawFd, buf: &[u8]) -> IoResult<usize> {
  retry_eintr_size(|| {
    // SAFETY: `fd` is a live non-blocking socket and `buf` offers `buf.len()`
    // readable bytes for the duration of the call.
    unsafe { send(fd, buf.as_ptr().cast(), buf.len(), SEND_FLAG) }
  })
}
