//! `SCM_RIGHTS` descriptor passing over the shared readiness handle.
//!
//! A send checks the message bounds locally; an invalid handle reaches the
//! kernel and comes back as `EBADF` from the single `sendmsg`. A receive carries
//! the loop's receive flag, and a truncated or failed control message closes
//! every partially extracted descriptor instead of leaking it.

use std::{future::Future, mem::zeroed, os::fd::RawFd, ptr::null_mut};

use hio_posix::uds_pass::{
  CmsgPassBuf, extract_pass_fd_into, fill_pass_cmsg, validate_recv_pass, validate_send_pass,
};
use hio_trait::{BufResult, IoBuf, IoBufMut};
use libc::{MSG_DONTWAIT, c_void, iovec, msghdr, recvmsg, sendmsg};

use crate::{
  host::ReactorHost,
  net::{Sock, sock_target},
  op::{Attempt, Side, ready_op},
};

/// Sends `buf` together with all handles in `handle_li` within one message.
pub fn uds_send_with_handle<'a, 'b, H: ReactorHost, B: IoBuf>(
  driver: &'a H,
  sock: &'a Sock<H>,
  buf: B,
  handle_li: &'b [RawFd],
) -> impl Future<Output = BufResult<usize, B>> + use<'a, 'b, H, B> {
  let target = sock_target(driver, sock);
  async move {
    let fd = match target {
      Ok(fd) => fd,
      Err(err) => return (Err(err), buf),
    };
    if let Err(err) = validate_send_pass(buf.buf_len(), handle_li) {
      return (Err(err), buf);
    }
    let mut iov = iovec {
      iov_base: buf.buf_ptr().cast_mut().cast::<c_void>(),
      iov_len: buf.buf_len(),
    };
    let mut cbuf = CmsgPassBuf::new();
    // SAFETY: `msghdr` is a plain C structure that is valid when zeroed, and
    // every field the kernel reads is assigned below.
    let mut msg: msghdr = unsafe { zeroed() };
    msg.msg_name = null_mut();
    msg.msg_namelen = 0;
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1 as _;
    // SAFETY: `validate_send_pass` above bounded `handle_li` by `MAX_PASS_FD`.
    unsafe { fill_pass_cmsg(&mut msg, &mut cbuf, handle_li) };

    // A fresh socket assumes write readiness, so the first message reaches
    // the kernel directly; only a `WouldBlock` clears the bit and parks.
    let res = ready_op(sock, Side::Write, || {
      // SAFETY: `msg`, `iov` and `cbuf` stay live across `sendmsg`.
      let rc = unsafe { sendmsg(fd, &raw const msg, MSG_DONTWAIT | H::SEND_FLAG) };
      Attempt::raw(rc)
    })
    .await;
    (res, buf)
  }
}

/// Receives payload bytes into `buf` and appends transferred handles.
pub fn uds_recv_with_handle<'a, 'b, H: ReactorHost, B: IoBufMut>(
  driver: &'a H,
  sock: &'a Sock<H>,
  mut buf: B,
  out_handle_li: &'b mut Vec<RawFd>,
) -> impl Future<Output = BufResult<usize, B>> + use<'a, 'b, H, B> {
  let target = sock_target(driver, sock);
  async move {
    let fd = match target {
      Ok(fd) => fd,
      Err(err) => return (Err(err), buf),
    };
    let cap = buf.buf_cap();
    if let Err(err) = validate_recv_pass(cap) {
      return (Err(err), buf);
    }

    let mut cbuf = CmsgPassBuf::new();
    let mut iov = iovec {
      iov_base: buf.buf_mut_ptr().cast::<c_void>(),
      iov_len: cap,
    };
    // SAFETY: `msghdr` is a plain C structure that is valid when zeroed, and
    // every field the kernel reads is assigned below.
    let mut msg: msghdr = unsafe { zeroed() };
    msg.msg_name = null_mut();
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1 as _;
    msg.msg_control = cbuf.as_mut_ptr();

    // The optimistic adoption bit lets the first receive skip a wait; a
    // `WouldBlock` clears it and parks on the handle.
    //
    // The awaited future drops at the end of this statement, so the closure
    // borrow of `msg` ends before the success path reads the control message.
    let res = ready_op(sock, Side::Read, || {
      // Both fields are inputs the kernel overwrites, so a retry restores them
      // while the control buffer stays reusable: a failed call copied nothing.
      msg.msg_namelen = 0;
      msg.msg_controllen = CmsgPassBuf::capacity() as _;
      // SAFETY: `msg`, `iov` and `cbuf` stay live for `recvmsg`, which also
      // marks every installed descriptor close-on-exec where the loop's
      // receive flag requests it.
      let rc = unsafe { recvmsg(fd, &raw mut msg, MSG_DONTWAIT | H::RECV_FLAG) };
      Attempt::raw(rc)
    })
    .await;
    match res {
      Ok(n) => {
        H::note_stream_read(sock.ready(), n, cap);
        // The descriptors append straight to the caller's list instead of a
        // temporary vector.
        // SAFETY: `msg` names the live `cbuf` control buffer, which stays in
        // scope for the whole call.
        let extracted =
          unsafe { extract_pass_fd_into(&msg, CmsgPassBuf::capacity(), out_handle_li) };
        if let Err(err) = extracted {
          return (Err(err), buf);
        }
        // SAFETY: the kernel initialized `n` payload bytes within capacity.
        unsafe { buf.set_len(n) };
        (Ok(n), buf)
      }
      Err(err) => (Err(err), buf),
    }
  }
}

/// Implements [`hio_trait::UdsHandlePassDriver`] for one readiness-backend
/// driver.
///
/// Both readiness backends name only their public socket wrapper differently,
/// so one declarative expansion keeps the forwarded contract aligned.
#[macro_export]
macro_rules! uds_pass_driver_impl {
  ($driver:ty) => {
    impl ::hio_trait::UdsHandlePassDriver for $driver {
      type RawHandle = ::core::ffi::c_int;

      fn uds_send_with_handle<'a, 'b, B: ::hio_trait::IoBuf>(
        &'a self,
        sock: &'a Self::Sock,
        buf: B,
        handle_li: &'b [Self::RawHandle],
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, 'b, B>
      {
        $crate::uds_pass::uds_send_with_handle(self, &sock.0, buf, handle_li)
      }

      fn uds_recv_with_handle<'a, 'b, B: ::hio_trait::IoBufMut>(
        &'a self,
        sock: &'a Self::Sock,
        buf: B,
        out_handle_li: &'b mut ::std::vec::Vec<Self::RawHandle>,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, 'b, B>
      {
        $crate::uds_pass::uds_recv_with_handle(self, &sock.0, buf, out_handle_li)
      }
    }
  };
}
