//! Unix-domain-socket driver over the two Linux backends.

use std::{future::Future, os::fd::RawFd};

use hio_trait::{
  BufResult, IoBuf, IoBufMut, IoResult, PathView, Shutdown, UdsDriver, UdsHandlePassDriver,
};
#[cfg(all(feature = "uring", feature = "poll"))]
use hio_trait::{TXT_FOREIGN_HANDLE, foreign_handle};

use super::LinuxDriver;
#[cfg(any(feature = "uring", feature = "poll"))]
use super::{LinuxSock, UnboundSock};

impl UdsHandlePassDriver for LinuxDriver {
  type RawHandle = RawFd;

  fn uds_send_with_handle<'a, 'b, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    handle_li: &'b [Self::RawHandle],
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, 'b, B> {
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.uds_send_with_handle(sock, buf, handle_li),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn uds_recv_with_handle<'a, 'b, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    out_handle_li: &'b mut Vec<Self::RawHandle>,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, 'b, B> {
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.uds_recv_with_handle(sock, buf, out_handle_li),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }
}

impl UdsDriver for LinuxDriver {
  fn uds_bind(&self, path: PathView<'_>) -> IoResult<Self::Sock> {
    forward_map!(self, LinuxSock, |driver| driver.uds_bind(path))
  }

  fn uds_listen(&self, sock: &Self::Sock, backlog: i32) -> IoResult<()> {
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .uds_listen(sock, backlog))
  }

  fn uds_accept_unbound<'a>(
    &'a self,
    listener: &'a Self::Sock,
  ) -> impl Future<Output = IoResult<Self::UnboundSock>> + use<'a> {
    forward_async_pair_map!(
      self,
      listener,
      LinuxSock,
      |driver, sock| driver.uds_accept_unbound(sock),
      |res| res.map(UnboundSock::Uring),
      |res| res.map(UnboundSock::Poll),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }

  fn uds_connect<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<Self::Sock>> + use<'a, 'b> {
    forward_async_map!(
      self,
      |driver| driver.uds_connect(path),
      |res| res.map(LinuxSock::Uring),
      |res| res.map(LinuxSock::Poll)
    )
  }

  fn uds_recv<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.uds_recv(sock, buf),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn uds_send<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.uds_send(sock, buf),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn uds_shutdown<'a>(
    &'a self,
    sock: &'a Self::Sock,
    how: Shutdown,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.uds_shutdown(sock, how),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }

  fn uds_readable<'a>(
    &'a self,
    sock: &'a Self::Sock,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.uds_readable(sock),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }
}
