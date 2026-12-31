#![cfg(all(target_os = "macos", feature = "udp"))]

//! macOS datagram primitives on top of the shared readiness engine.
//!
//! Darwin has no `recvmmsg`/`sendmmsg`, but XNU exposes the private
//! `recvmsg_x` and `sendmsg_x` system calls, which move up to 64 independent
//! datagrams in one call. Both symbols are resolved at run time through
//! `dlsym(RTLD_DEFAULT, ...)` and cached per loop thread, so a stripped sandbox
//! that hides them degrades to one `recvmsg` or `sendmsg` per datagram instead
//! of failing. A kernel that answers `ENOSYS` or `EOPNOTSUPP` takes the same
//! fallback.
//!
//! The shared engine owns the message headers, the batch tables, the ECN
//! decoder and the retry policy; this module only supplies the batched calls
//! and binds the driver to the shared contract.

#[cfg(debug_assertions)]
use std::env;
use std::{
  cell::Cell,
  ffi::CStr,
  mem::{align_of, size_of},
  os::fd::RawFd,
};

use hio_posix::err::{retry_eintr_size, would_block};
use hio_reactor::udp::{MsghdrX, UdpBatchHost, recv_msg_loop, send_msg_loop};
use hio_trait::{IoError, IoResult};
use libc::{ENOSYS, ENOTSUP, EOPNOTSUPP, MSG_DONTWAIT, RTLD_DEFAULT, c_int, c_uint, c_void, dlsym};

use crate::{kqueue::MacDriver, net::MacSock};

/// Environment variable that forces the per-message fallback in debug builds.
///
/// The integration tests set it for a child process, which lets them drive both
/// the batched calls and the fallback on a kernel that offers the batched calls.
#[cfg(debug_assertions)]
const ENV_NO_MSG_X: &str = "HIO_MAC_UDP_NO_MSG_X";

/// Signature of XNU `recvmsg_x`.
pub type RecvX = unsafe extern "C" fn(c_int, *mut MsghdrX, c_uint, c_int) -> isize;

/// Signature of XNU `sendmsg_x`.
pub type SendX = unsafe extern "C" fn(c_int, *const MsghdrX, c_uint, c_int) -> isize;

/// Batched-call symbols resolved for this process.
#[derive(Clone, Copy)]
pub struct MsgXFn {
  /// `recvmsg_x`, or `None` when the sandbox hides it.
  pub recv: Option<RecvX>,
  /// `sendmsg_x`, or `None` when the sandbox hides it.
  pub send: Option<SendX>,
}

thread_local! {
  /// Batched-call symbols of this loop thread, resolved on first use.
  ///
  /// A runtime owns one loop per thread, so resolving per thread is the same
  /// as resolving per loop, and a thread-local read costs no atomic step on
  /// the batch entry.
  static MSG_X: Cell<Option<MsgXFn>> = const { Cell::new(None) };
}

/// Looks up one private batched-call symbol at run time.
#[inline]
fn probe_fn<T: Copy>(name: &CStr) -> Option<T> {
  // A symbol resolves to a plain code pointer, so a type with another size or a
  // stricter alignment could not be read back from that pointer safely.
  const {
    assert!(
      size_of::<T>() == size_of::<*mut c_void>() && align_of::<T>() <= align_of::<*mut c_void>()
    );
  }
  // SAFETY: `dlsym` only reads the symbol table of the global scope the process
  // already has open.
  let sym = unsafe { dlsym(RTLD_DEFAULT, name.as_ptr()) };
  if sym.is_null() {
    return None;
  }
  // SAFETY: a resolved symbol is the function described by `name`, and every `T`
  // used here is a pointer-sized `extern "C"` function type, so the pointer bits
  // are a valid value of `T`.
  Some(unsafe { *(&raw const sym).cast::<T>() })
}

/// Returns the batched-call symbols, resolving them on first use.
///
/// A debug build honours `HIO_MAC_UDP_NO_MSG_X` so the integration tests can drive the
/// per-message fallback; the variable is read once per loop thread together with
/// the symbols, so no batch entry pays for it. Release builds always probe.
#[inline]
pub fn msg_x() -> MsgXFn {
  MSG_X.with(|cell| {
    if let Some(resolved) = cell.get() {
      return resolved;
    }
    #[cfg(debug_assertions)]
    let disabled = env::var_os(ENV_NO_MSG_X).is_some();
    #[cfg(not(debug_assertions))]
    let disabled = false;
    let resolved = if disabled {
      MsgXFn {
        recv: None,
        send: None,
      }
    } else {
      MsgXFn {
        recv: probe_fn::<RecvX>(c"recvmsg_x"),
        send: probe_fn::<SendX>(c"sendmsg_x"),
      }
    };
    cell.set(Some(resolved));
    resolved
  })
}

/// Whether a batched call is absent from this kernel instead of failing.
#[inline]
pub fn msg_x_unavailable(err: &IoError) -> bool {
  matches!(err.raw_os_error(), Some(ENOSYS | ENOTSUP | EOPNOTSUPP))
}

impl UdpBatchHost for MacDriver {
  fn recv_batch(fd: RawFd, hdr_li: &mut [MsghdrX]) -> Option<IoResult<usize>> {
    let cnt = hdr_li.len();
    if let Some(recv) = msg_x().recv {
      match retry_eintr_size(|| {
        // SAFETY: `hdr_li` holds `cnt` initialized headers, each naming one
        // live vector entry, address buffer and control buffer in the
        // caller's frame, and `fd` is a live socket.
        unsafe { recv(fd, hdr_li.as_mut_ptr(), cnt as c_uint, MSG_DONTWAIT) }
      }) {
        Ok(n) => return Some(Ok(n)),
        Err(err) if would_block(&err) => return None,
        Err(err) if msg_x_unavailable(&err) => {}
        Err(err) => return Some(Err(err)),
      }
    }
    recv_msg_loop(fd, hdr_li)
  }

  fn send_batch(fd: RawFd, hdr_li: &mut [MsghdrX]) -> Option<IoResult<usize>> {
    let cnt = hdr_li.len();
    if let Some(send) = msg_x().send {
      match retry_eintr_size(|| {
        // SAFETY: `hdr_li` holds `cnt` initialized headers, each naming one
        // live vector entry and one live destination address in the caller's
        // frame, and `fd` is a live socket.
        unsafe { send(fd, hdr_li.as_ptr(), cnt as c_uint, MSG_DONTWAIT) }
      }) {
        Ok(n) => return Some(Ok(n)),
        Err(err) if would_block(&err) => return None,
        Err(err) if msg_x_unavailable(&err) => {}
        Err(err) => return Some(Err(err)),
      }
    }
    send_msg_loop::<Self>(fd, hdr_li)
  }
}

hio_reactor::udp_driver_impl!(MacDriver, MacSock);
