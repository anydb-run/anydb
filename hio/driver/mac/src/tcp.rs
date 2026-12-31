#![cfg(all(target_os = "macos", feature = "tcp"))]

//! macOS TCP primitives on top of the shared readiness engine.
//!
//! The shared engine owns the retry policy, the managed receive and every
//! forwarded operation. Darwin adds two offloads on top: `connectx` folds the
//! first payload into the SYN, and `sendfile` moves a file range without
//! copying it through user space. A refused `connectx` reports the kernel's
//! error instead of retrying through a plain connect. A scatter/gather send
//! uses `writev`, because the signal policy already lives on the descriptor
//! here.

use std::{
  future::Future,
  mem::{align_of, offset_of, size_of},
  net::SocketAddr,
  os::fd::RawFd,
  ptr,
};

use hio_posix::{
  err::{interrupted, last_os_err},
  net::{SockAddrBuf, connect_in_progress},
};
#[cfg(feature = "fs")]
use hio_reactor::send_file::{SendFileHost, send_file_range};
use hio_reactor::{
  Sock as ReactorSock,
  net::{finish_pending_connect, sock_target},
  tcp::{StreamVecHost, tcp_connect, tcp_send},
};
#[cfg(feature = "fs")]
use hio_trait::IoResult;
use hio_trait::{BufResult, IoBuf, IoSliceRaw};
use libc::{
  CONNECT_DATA_IDEMPOTENT, SAE_ASSOCID_ANY, c_int, connectx, iovec, sa_endpoints_t, writev,
};
#[cfg(feature = "fs")]
use libc::{off_t, sendfile};

use crate::{
  kqueue::MacDriver,
  net::{MacSock, UnboundSock},
};

const _: () = assert!(size_of::<IoSliceRaw>() == size_of::<iovec>());
const _: () = assert!(align_of::<IoSliceRaw>() == align_of::<iovec>());
const _: () = assert!(offset_of!(IoSliceRaw, ptr) == offset_of!(iovec, iov_base));
const _: () = assert!(offset_of!(IoSliceRaw, len) == offset_of!(iovec, iov_len));

/// Connects `sock` and carries `buf` on the handshake.
///
/// `connectx` folds the payload into the SYN. A refusal is the kernel's answer
/// about this request, so it is reported as-is rather than retried through a
/// plain connect that would hide the original error.
fn tcp_connectx_with<'a, B: IoBuf>(
  driver: &'a MacDriver,
  sock: &'a ReactorSock<MacDriver>,
  addr: SocketAddr,
  buf: B,
) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
  let target = sock_target(driver, sock);
  async move {
    let fd = match target {
      Ok(fd) => fd,
      Err(err) => return (Err(err), buf),
    };
    if buf.buf_len() == 0 {
      return match tcp_connect(driver, sock, addr).await {
        Ok(()) => (Ok(0), buf),
        Err(err) => (Err(err), buf),
      };
    }
    let ep = SockAddrBuf::from_addr(addr);
    let sa_ep = sa_endpoints_t {
      sae_srcif: 0,
      sae_srcaddr: ptr::null(),
      sae_srcaddrlen: 0,
      sae_dstaddr: ep.as_ptr(),
      sae_dstaddrlen: ep.addr_len(),
    };
    // `buf` keeps its storage alive for the whole call, so the pointer stays
    // valid across the non-blocking syscall and every later await.
    let iov = iovec {
      iov_base: buf.buf_ptr().cast_mut().cast(),
      iov_len: buf.buf_len(),
    };
    let mut sent = 0usize;
    loop {
      // SAFETY: `fd` is a live socket, `sa_ep` names the destination address
      // owned by `ep`, `iov` describes the live payload owned by `buf`, and
      // `sent` receives the byte count the kernel queued.
      let rc = unsafe {
        connectx(
          fd,
          &raw const sa_ep,
          SAE_ASSOCID_ANY,
          CONNECT_DATA_IDEMPOTENT,
          &raw const iov,
          1,
          &raw mut sent,
          ptr::null_mut(),
        )
      };
      if rc == 0 {
        if sent > 0 {
          return (Ok(sent), buf);
        }
        return tcp_send(driver, sock, buf).await;
      }
      let err = last_os_err();
      if interrupted(&err) {
        // Defensive: XNU copies `bytes_written` out even when a signal
        // interrupts `connectx`, so a positive count proves the handshake
        // already started with those bytes queued. Retrying would answer
        // `EALREADY` and zero the count, losing the queued prefix.
        if sent == 0 {
          continue;
        }
        return match finish_pending_connect(sock, fd).await {
          Ok(()) => (Ok(sent), buf),
          Err(err) => (Err(err), buf),
        };
      }
      if connect_in_progress(&err) {
        if let Err(err) = finish_pending_connect(sock, fd).await {
          return (Err(err), buf);
        }
        if sent > 0 {
          return (Ok(sent), buf);
        }
        return tcp_send(driver, sock, buf).await;
      }
      return (Err(err), buf);
    }
  }
}

hio_reactor::tcp_driver_impl!(MacDriver, MacSock, UnboundSock, tcp_connectx_with);

impl StreamVecHost for MacDriver {
  fn send_vec(fd: RawFd, iov: &[IoSliceRaw]) -> isize {
    // SAFETY: `iov` names as many entries as its length, each pointing at
    // readable storage the caller keeps alive for the whole call, and `fd` is a
    // live connected socket.
    unsafe { writev(fd, iov.as_ptr().cast::<iovec>(), iov.len() as c_int) as isize }
  }
}

#[cfg(all(feature = "fs", feature = "tcp"))]
impl SendFileHost for MacDriver {
  /// Darwin `sendfile` already stops at what the socket accepts during one call,
  /// so the whole remaining range may be handed to it at once.
  const TRANSFER_MAX: u64 = u64::MAX;

  fn send_file_step(file_fd: RawFd, sock_fd: RawFd, off: u64, len: u64) -> (isize, u64) {
    let mut byte_cnt = len as off_t;
    // SAFETY: `file_fd` is a live file descriptor the caller owns, `sock_fd` is
    // a live socket this loop owns, `off` is inside `off_t::MAX`, and `byte_cnt`
    // is a writable slot that receives the byte count.
    let rc = unsafe {
      sendfile(
        file_fd,
        sock_fd,
        off as off_t,
        &raw mut byte_cnt,
        ptr::null_mut(),
        0,
      )
    };
    // Darwin writes the bytes it moved into `byte_cnt` even when the call ends
    // in `EAGAIN` or `EINTR`, so the progress is reported next to the raw result.
    (rc as isize, byte_cnt.max(0) as u64)
  }
}

#[cfg(all(feature = "fs", feature = "tcp"))]
impl MacDriver {
  /// Transfers `len` bytes of the file at `file_fd` from `off` to `sock`.
  ///
  /// Darwin `sendfile` reports the byte count it moved even when the call ends
  /// in an error, so the shared skeleton advances the offset by that amount and
  /// only retries what is left. A zero `len` is rejected before the kernel call,
  /// because `sendfile` treats it as "send to end of file" instead of "send
  /// nothing".
  pub async fn send_file_fd(
    &self,
    file_fd: RawFd,
    sock: &MacSock,
    off: u64,
    len: u64,
  ) -> IoResult<u64> {
    send_file_range(self, file_fd, &sock.0, off, len).await
  }
}
