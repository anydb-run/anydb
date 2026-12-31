//! POSIX terminal geometry and raw-mode guard ([`TtyDriver`](hio_trait::TtyDriver)).
//!
//! The helpers only inspect `isatty` and `winsize`, and switch a terminal into
//! `cfmakeraw` mode behind an RAII guard that restores the prior `termios`
//! attributes when it drops. Process signal waiting lives in the orthogonal
//! `signal` feature, so enabling `tty` never pulls in signal handling.

use std::{mem::MaybeUninit, os::fd::RawFd};

use hio_trait::{IoError, IoResult, TtyInfo};
use libc::{
  EBADF, TCSANOW, TIOCGWINSZ, cfmakeraw, ioctl, isatty, tcgetattr, tcsetattr, termios, winsize,
};

use crate::err::{last_os_err, retry_eintr};

/// RAII terminal guard that restores the prior [`termios`] attributes on drop.
pub struct PosixRawGuard {
  fd: RawFd,
  orig: termios,
}

impl PosixRawGuard {
  /// Underlying terminal descriptor governed by this guard.
  #[inline]
  pub fn raw_fd(&self) -> RawFd {
    self.fd
  }
}

impl Drop for PosixRawGuard {
  fn drop(&mut self) {
    // SAFETY: `self.orig` was captured from `tcgetattr(self.fd)` when entering raw
    // mode, and `self.fd` is still the terminal this guard governs.
    let _ = retry_eintr(|| unsafe { tcsetattr(self.fd, TCSANOW, &raw const self.orig) });
  }
}

/// Inspects whether `handle` is a terminal and reads its current columns/rows.
pub fn tty_info(handle: RawFd) -> IoResult<TtyInfo> {
  if handle < 0 {
    return Err(IoError::closed());
  }
  // SAFETY: `isatty` validates `handle` without dereferencing any pointer.
  if unsafe { isatty(handle) } == 0 {
    let err = last_os_err();
    if err.raw_os_error() == Some(EBADF) {
      return Err(err);
    }
    return Ok(TtyInfo::default());
  }
  let mut ws = MaybeUninit::<winsize>::zeroed();
  // SAFETY: `TIOCGWINSZ` writes one `winsize` structure cleanly into `ws`.
  retry_eintr(|| unsafe { ioctl(handle, TIOCGWINSZ, ws.as_mut_ptr()) })?;
  // SAFETY: a successful `ioctl` initialized every byte of `ws`.
  let ws = unsafe { ws.assume_init() };
  Ok(TtyInfo {
    is_tty: true,
    col: ws.ws_col,
    row: ws.ws_row,
  })
}

/// Switches `handle` into raw unbuffered mode until the returned guard drops.
pub fn tty_set_raw(handle: RawFd) -> IoResult<PosixRawGuard> {
  if handle < 0 {
    return Err(IoError::closed());
  }
  let mut orig = MaybeUninit::<termios>::zeroed();
  // SAFETY: `orig` is zero-initialized writable storage of
  // `size_of::<termios>()` bytes, so every byte is valid for `tcgetattr` to
  // overwrite.
  retry_eintr(|| unsafe { tcgetattr(handle, orig.as_mut_ptr()) })?;
  // SAFETY: zero-initialization guarantees every byte of `orig` is initialized;
  // `tcgetattr` only writes the kernel fields, so the musl `c_cc` tail beyond
  // the kernel `NCCS` count keeps its zero bytes.
  let orig = unsafe { orig.assume_init() };
  let mut raw = orig;
  // SAFETY: `raw` is an initialized local `termios` structure.
  unsafe { cfmakeraw(&raw mut raw) };
  // SAFETY: `raw` points to the configured local `termios` structure; a signal
  // interruption is retried in place.
  retry_eintr(|| unsafe { tcsetattr(handle, TCSANOW, &raw const raw) })?;
  Ok(PosixRawGuard { fd: handle, orig })
}

/// Implements [`hio_trait::TtyDriver`] for one POSIX backend driver.
///
/// Every POSIX loop binds the same terminal inspection and raw-mode guard, so
/// one declarative expansion keeps the forwarded contract in one place.
#[macro_export]
macro_rules! tty_driver_impl {
  ($driver:ty) => {
    impl ::hio_trait::TtyDriver for $driver {
      type RawHandle = ::std::os::fd::RawFd;
      type RawGuard = $crate::tty::PosixRawGuard;

      #[inline]
      fn tty_info(&self, handle: Self::RawHandle) -> ::hio_trait::IoResult<::hio_trait::TtyInfo> {
        $crate::tty::tty_info(handle)
      }

      #[inline]
      fn tty_set_raw(&self, handle: Self::RawHandle) -> ::hio_trait::IoResult<Self::RawGuard> {
        $crate::tty::tty_set_raw(handle)
      }
    }
  };
}
