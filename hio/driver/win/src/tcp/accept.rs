//! `AcceptEx` / `ConnectEx` submission and the handshake payload.

use std::{
  ffi::c_void,
  net::SocketAddr,
  os::windows::io::{FromRawSocket, OwnedSocket, RawSocket},
  ptr,
};

use hio_trait::{BufResult, IoBuf, IoResult, SockType};
use windows_sys::Win32::Networking::WinSock::{INVALID_SOCKET, SOCK_STREAM, SOCKADDR, SOCKET};

use super::*;
use crate::{
  net::{
    ADDR_PER_SIDE, ConnectParam, SockAddrBuf, UnboundSock, WinSock, accept_overlapped, bind_addr,
    connect_overlapped_addr, family_of, open_raw_socket, sock_target, wsa_last_error,
  },
  raw_guard::{IoBufOwner, guard_new, guard_restore},
};

/// Binds a wildcard local address when the socket has none yet.
///
/// `ConnectEx` refuses a socket that was never bound, so the connect path binds
/// `0.0.0.0:0` or `[::]:0` first and remembers that through the handle.
fn bind_any(sock: &WinSock) -> IoResult<SOCKET> {
  let raw = sock.raw_socket();
  if sock.is_bound() {
    return Ok(raw);
  }
  let sa = SockAddrBuf::from_addr(SockAddrBuf::unspecified(sock.domain()));
  bind_addr(raw, sa.as_ptr(), sa.len())?;
  sock.mark_bound();
  Ok(raw)
}

impl WinDriver {
  /// Connects `sock` to `addr`, optionally carrying `payload` on the handshake.
  ///
  /// `payload` is the value the kernel must keep alive: the caller passes the
  /// decomposed buffer of a first payload, or `()` for a bare connect. The
  /// value comes back beside the outcome, whether the connect finished or the
  /// future was cancelled.
  pub(super) async fn connect_overlapped<P: 'static>(
    &self,
    sock: &WinSock,
    addr: SocketAddr,
    send_ptr: *const u8,
    len: u32,
    payload: P,
  ) -> (IoResult<usize>, P) {
    let raw = match sock_target(self, sock) {
      Ok(raw) => raw,
      Err(err) => return (Err(err), payload),
    };
    let domain = sock.domain();
    let socket = match bind_any(sock) {
      Ok(socket) => socket,
      Err(err) => return (Err(err), payload),
    };
    let connect_fn = match self.inner().borrow_mut().wsa_ext.connect_ex(raw, domain) {
      Ok(connect_fn) => connect_fn,
      Err(err) => return (Err(err), payload),
    };
    connect_overlapped_addr(
      self,
      sock,
      socket,
      connect_fn,
      ConnectParam {
        addr: SockAddrBuf::from_addr(addr),
        send_ptr,
        len,
      },
      payload,
    )
    .await
  }

  /// Accepts one connection and reports the peer address.
  pub(super) async fn accept_ex(&self, listener: &WinSock) -> IoResult<(UnboundSock, SocketAddr)> {
    let raw = sock_target(self, listener)?;
    let domain = listener.domain();
    let (accept, get_addr_fn) = self.inner().borrow_mut().wsa_ext.accept_pair(raw, domain)?;
    // The accepted socket is opened outside the completion port on purpose,
    // so it can move to another core before that core adopts it.
    let accept_raw = open_raw_socket(family_of(domain), SOCK_STREAM, 0);
    if accept_raw == INVALID_SOCKET {
      return Err(wsa_last_error());
    }
    // SAFETY: `accept_raw` is fresh and this value is its only owner; it is
    // closed on every error path below.
    let accept_sock = unsafe { OwnedSocket::from_raw_socket(accept_raw as RawSocket) };
    let (cell, accept_sock) = accept_overlapped(self, raw, listener, accept, accept_sock).await?;
    let mut local: *mut SOCKADDR = ptr::null_mut();
    let mut local_len = 0i32;
    let mut remote: *mut SOCKADDR = ptr::null_mut();
    let mut remote_len = 0i32;
    // SAFETY: the buffer is the one `AcceptEx` filled and the two lengths are
    // the values that call was given, so both reported ranges stay inside it.
    unsafe {
      get_addr_fn(
        cell.get().buf.as_ptr().cast::<c_void>(),
        0,
        ADDR_PER_SIDE as u32,
        ADDR_PER_SIDE as u32,
        &raw mut local,
        &raw mut local_len,
        &raw mut remote,
        &raw mut remote_len,
      )
    };
    let peer = SockAddrBuf::decode_raw(remote, remote_len)?;
    Ok((
      UnboundSock::from_raw(accept_sock, domain, SockType::Stream),
      peer,
    ))
  }

  /// Connects while carrying `buf` on the handshake.
  pub(super) async fn connect_with<'a, B: IoBuf>(
    &'a self,
    sock: &'a WinSock,
    addr: SocketAddr,
    buf: B,
  ) -> BufResult<usize, B> {
    if buf.buf_len() == 0 {
      let (res, ()) = self
        .connect_overlapped(sock, addr, ptr::null(), 0, ())
        .await;
      return (res.map(|_| 0), buf);
    }
    let (raw, ptr, len) = buf.into_raw();
    let guard = guard_new::<IoBufOwner<B>>(raw);
    let submitted = len.min(u32::MAX as usize) as u32;
    let (res, guard) = self
      .connect_overlapped(sock, addr, ptr, submitted, guard)
      .await;
    let buf = guard_restore::<IoBufOwner<B>>(guard);
    match res {
      // The kernel queued nothing, so the payload follows the handshake.
      Ok(0) => self.tcp_send(sock, buf).await,
      Ok(sent) => (Ok(sent), buf),
      Err(err) => (Err(err), buf),
    }
  }
}
