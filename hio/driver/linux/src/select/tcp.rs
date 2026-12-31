//! Stream-socket driver over the two Linux backends.

use std::{future::Future, net::SocketAddr};

#[cfg(feature = "fs")]
use hio_trait::SendFileDriver;
use hio_trait::{BufResult, IoBuf, IoBufMut, IoResult, IoVecBuf, IoVecBufMut, Shutdown, TcpDriver};
#[cfg(all(feature = "uring", feature = "poll"))]
use hio_trait::{TXT_FOREIGN_HANDLE, foreign_handle};

use super::LinuxDriver;
#[cfg(all(feature = "fs", any(feature = "uring", feature = "poll")))]
use super::LinuxFile;
#[cfg(any(feature = "uring", feature = "poll"))]
use super::{LinuxBufPool, LinuxManagedBuf, LinuxSock, UnboundSock};

impl TcpDriver for LinuxDriver {
  fn tcp_bind(&self, sock: &Self::Sock, addr: SocketAddr) -> IoResult<()> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = addr;
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .tcp_bind(sock, addr))
  }

  fn tcp_listen(&self, sock: &Self::Sock, backlog: i32) -> IoResult<()> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = backlog;
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .tcp_listen(sock, backlog))
  }

  fn tcp_local_addr(&self, sock: &Self::Sock) -> IoResult<SocketAddr> {
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .tcp_local_addr(sock))
  }

  fn tcp_peer_addr(&self, sock: &Self::Sock) -> IoResult<SocketAddr> {
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .tcp_peer_addr(sock))
  }

  fn tcp_set_nodelay(&self, sock: &Self::Sock, nodelay: bool) -> IoResult<()> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = nodelay;
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .tcp_set_nodelay(sock, nodelay))
  }

  fn tcp_accept_unbound<'a>(
    &'a self,
    listener: &'a Self::Sock,
  ) -> impl Future<Output = IoResult<(Self::UnboundSock, SocketAddr)>> + use<'a> {
    forward_async_pair_map!(
      self,
      listener,
      LinuxSock,
      |driver, sock| driver.tcp_accept_unbound(sock),
      |res| res.map(|(unbound, addr)| (UnboundSock::Uring(unbound), addr)),
      |res| res.map(|(unbound, addr)| (UnboundSock::Poll(unbound), addr)),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }

  fn tcp_connect<'a>(
    &'a self,
    sock: &'a Self::Sock,
    addr: SocketAddr,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = addr;
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.tcp_connect(sock, addr),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }

  fn tcp_connect_with<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    addr: SocketAddr,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (addr, &buf);
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.tcp_connect_with(sock, addr, buf),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn tcp_recv<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &buf;
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.tcp_recv(sock, buf),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn tcp_recv_managed<'a>(
    &'a self,
    sock: &'a Self::Sock,
    pool: &'a Self::BufPool,
  ) -> impl Future<Output = IoResult<Self::ManagedBuf>> + use<'a> {
    forward_async_triple_map!(
      self,
      sock,
      LinuxSock,
      pool,
      LinuxBufPool,
      |driver, sock, pool| driver.tcp_recv_managed(sock, pool),
      |res| res.map(LinuxManagedBuf::Uring),
      |res| res.map(LinuxManagedBuf::Poll),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }

  fn tcp_recv_vec<'a, B: IoVecBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &buf;
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.tcp_recv_vec(sock, buf),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn tcp_send<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &buf;
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.tcp_send(sock, buf),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn tcp_send_zc<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &buf;
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.tcp_send_zc(sock, buf),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn tcp_send_vec<'a, B: IoVecBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &buf;
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.tcp_send_vec(sock, buf),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn tcp_shutdown<'a>(
    &'a self,
    sock: &'a Self::Sock,
    how: Shutdown,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = how;
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.tcp_shutdown(sock, how),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }

  fn tcp_readable<'a>(
    &'a self,
    sock: &'a Self::Sock,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.tcp_readable(sock),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }
}

#[cfg(feature = "fs")]
impl SendFileDriver for LinuxDriver {
  fn send_file_raw<'a>(
    &'a self,
    file: &'a Self::File,
    sock: &'a Self::Sock,
    off: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<u64>> + use<'a> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (off, len);
    forward_async_triple!(
      self,
      file,
      LinuxFile,
      sock,
      LinuxSock,
      |driver, file, sock| driver.send_file_raw(file, sock, off, len),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }
}
