#![cfg(all(target_os = "windows", feature = "tcp"))]

//! Windows TCP primitives on top of overlapped Winsock and a completion port.
//!
//! Every operation submits one `OVERLAPPED` that the loop's slot table owns and
//! then either completes inline or parks until the port reports it. The skip
//! mode an adopted socket negotiated decides which happens: an IFS handle with
//! `FILE_SKIP_COMPLETION_PORT_ON_SUCCESS` never enqueues a record for an inline
//! success, so the overlapped future frees its slot right there, while a handle
//! without the flag still posts a record that the loop harvests.
//!
//! The managed receive path pins nothing while it waits. A zero-byte `WSARecv`
//! with a null buffer asks the kernel to wake the loop on readability without
//! locking one page of non-paged pool; once it fires, `FIONREAD` announces the
//! queued byte count, one pool block of the matching size class is borrowed,
//! and a non-blocking `recv` drains it. An idle connection therefore owns no
//! receive buffer at all.
//!
//! Cancellation is the other half of the design: dropping a future hands its
//! slot to the orphan table together with the payload the kernel still refers
//! to, and only the completion that follows `CancelIoEx` releases both.
//!
//! The single-buffer stream steps themselves live in [`crate::net`], because a
//! local stream performs exactly the same ones; this module keeps the remote
//! stream specifics, the vector paths and the file transfer.

use std::{future::Future, net::SocketAddr, ptr};

use hio_trait::{BufResult, IoBuf, IoBufMut, IoResult, IoVecBuf, IoVecBufMut, Shutdown, TcpDriver};
use windows_sys::Win32::Networking::WinSock::{IPPROTO_TCP, TCP_NODELAY, getpeername, getsockname};

use crate::{
  iocp::WinDriver,
  net::{
    SockAddrBuf, UnboundSock, WinBufPool, WinManagedBuf, WinSock, bind_addr, set_sock_opt_int,
    sock_name, sock_target, stream_listen, stream_recv, stream_send, stream_shutdown,
  },
};

mod accept;
#[cfg(feature = "fs")]
mod file;
mod vec;

impl TcpDriver for WinDriver {
  fn tcp_bind(&self, sock: &WinSock, addr: SocketAddr) -> IoResult<()> {
    let raw = sock_target(self, sock)?;
    let sa = SockAddrBuf::from_addr(addr);
    bind_addr(raw, sa.as_ptr(), sa.len())?;
    sock.mark_bound();
    Ok(())
  }

  fn tcp_listen(&self, sock: &WinSock, backlog: i32) -> IoResult<()> {
    stream_listen(self, sock, backlog)
  }

  fn tcp_local_addr(&self, sock: &WinSock) -> IoResult<SocketAddr> {
    let raw = sock_target(self, sock)?;
    sock_name(raw, getsockname)
  }

  fn tcp_peer_addr(&self, sock: &WinSock) -> IoResult<SocketAddr> {
    let raw = sock_target(self, sock)?;
    sock_name(raw, getpeername)
  }

  fn tcp_set_nodelay(&self, sock: &WinSock, nodelay: bool) -> IoResult<()> {
    let raw = sock_target(self, sock)?;
    set_sock_opt_int(raw, IPPROTO_TCP, TCP_NODELAY, i32::from(nodelay))
  }

  async fn tcp_accept_unbound<'a>(
    &'a self,
    listener: &'a WinSock,
  ) -> IoResult<(UnboundSock, SocketAddr)> {
    self.accept_ex(listener).await
  }

  async fn tcp_connect<'a>(&'a self, sock: &'a WinSock, addr: SocketAddr) -> IoResult<()> {
    let (res, ()) = self
      .connect_overlapped(sock, addr, ptr::null(), 0, ())
      .await;
    res.map(|_| ())
  }

  async fn tcp_connect_with<'a, B: IoBuf>(
    &'a self,
    sock: &'a WinSock,
    addr: SocketAddr,
    buf: B,
  ) -> BufResult<usize, B> {
    self.connect_with(sock, addr, buf).await
  }

  fn tcp_recv<'a, B: IoBufMut>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    stream_recv(self, sock, buf)
  }

  async fn tcp_recv_managed<'a>(
    &'a self,
    sock: &'a WinSock,
    pool: &'a WinBufPool,
  ) -> IoResult<WinManagedBuf> {
    self.recv_managed(sock, pool).await
  }

  fn tcp_recv_vec<'a, B: IoVecBufMut>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.recv_vec(sock, buf)
  }

  fn tcp_send<'a, B: IoBuf>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    stream_send(self, sock, buf)
  }

  fn tcp_send_zc<'a, B: IoBuf>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    // Winsock has no stream zero-copy entry: the overlapped send already hands
    // the caller buffer to the kernel without an intermediate copy.
    self.tcp_send(sock, buf)
  }

  fn tcp_send_vec<'a, B: IoVecBuf>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.send_vec(sock, buf)
  }

  fn tcp_shutdown<'a>(
    &'a self,
    sock: &'a WinSock,
    how: Shutdown,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    let result = stream_shutdown(self, sock, how);
    async move { result }
  }

  async fn tcp_readable<'a>(&'a self, sock: &'a WinSock) -> IoResult<()> {
    self.wait_readable(sock).await
  }
}
