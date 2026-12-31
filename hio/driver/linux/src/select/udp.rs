//! Datagram-socket driver over the two Linux backends.

use std::{future::Future, net::SocketAddr};

use hio_trait::{
  BufResult, IoBuf, IoBufMut, IoResult, UdpBatch, UdpBatchMut, UdpDriver, UdpPktMeta,
};
#[cfg(all(feature = "uring", feature = "poll"))]
use hio_trait::{TXT_FOREIGN_HANDLE, foreign_handle};

use super::LinuxDriver;
#[cfg(any(feature = "uring", feature = "poll"))]
use super::{LinuxBufPool, LinuxManagedBuf, LinuxSock};

impl UdpDriver for LinuxDriver {
  fn udp_bind(&self, sock: &Self::Sock, addr: SocketAddr) -> IoResult<()> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = addr;
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .udp_bind(sock, addr))
  }

  fn udp_connect(&self, sock: &Self::Sock, addr: SocketAddr) -> IoResult<()> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = addr;
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .udp_connect(sock, addr))
  }

  fn udp_local_addr(&self, sock: &Self::Sock) -> IoResult<SocketAddr> {
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .udp_local_addr(sock))
  }

  fn set_gro(&self, sock: &Self::Sock, enabled: bool) -> IoResult<()> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = enabled;
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .set_gro(sock, enabled))
  }

  /// A handle of the other backend answers the neutral default `1`: it names
  /// no segmentation support, which is the only answer a caller can act on
  /// without knowing the loop that owns the socket.
  fn gso_max_seg(&self, sock: &Self::Sock) -> u16 {
    forward_pair_or!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.gso_max_seg(sock),
      1
    )
  }

  fn set_tos_ecn(&self, sock: &Self::Sock, tos: u8) -> IoResult<()> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = tos;
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .set_tos_ecn(sock, tos))
  }

  fn set_ttl(&self, sock: &Self::Sock, ttl: u32) -> IoResult<()> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = ttl;
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .set_ttl(sock, ttl))
  }

  /// A handle of the other backend answers the conservative default `false`,
  /// so a caller never assumes datagram semantics the owning loop cannot
  /// confirm.
  fn dont_frag_ok(&self, sock: &Self::Sock) -> bool {
    forward_pair_or!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.dont_frag_ok(sock),
      false
    )
  }

  fn udp_recv_from<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<(usize, SocketAddr), B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &buf;
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.udp_recv_from(sock, buf),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn udp_recv_connected<'a, B: IoBufMut>(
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
      |driver, sock| driver.udp_recv_connected(sock, buf),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn udp_recv_meta_from<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<UdpPktMeta, B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &buf;
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.udp_recv_meta_from(sock, buf),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  /// Forwards to the owning loop, which reaches the multishot `recvmsg` entry
  /// of the completion backend and the single-shot receive of the readiness one.
  fn udp_recv_managed_from<'a>(
    &'a self,
    sock: &'a Self::Sock,
    pool: &'a Self::BufPool,
  ) -> impl Future<Output = IoResult<(UdpPktMeta, Self::ManagedBuf)>> + use<'a>
  where
    Self::ManagedBuf: IoBufMut,
  {
    forward_async_triple_map!(
      self,
      sock,
      LinuxSock,
      pool,
      LinuxBufPool,
      |driver, sock, pool| driver.udp_recv_managed_from(sock, pool),
      |res| res.map(|(meta, buf)| (meta, LinuxManagedBuf::Uring(buf))),
      |res| res.map(|(meta, buf)| (meta, LinuxManagedBuf::Poll(buf))),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }

  fn udp_send_to<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    addr: SocketAddr,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (&buf, addr);
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.udp_send_to(sock, buf, addr),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn udp_send_connected<'a, B: IoBuf>(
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
      |driver, sock| driver.udp_send_connected(sock, buf),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn udp_recv_batch<'a, B: UdpBatchMut>(
    &'a self,
    sock: &'a Self::Sock,
    batch: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &batch;
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.udp_recv_batch(sock, batch),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), batch)
    )
  }

  fn udp_send_batch<'a, B: UdpBatch>(
    &'a self,
    sock: &'a Self::Sock,
    batch: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &batch;
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.udp_send_batch(sock, batch),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), batch)
    )
  }

  fn udp_send_gso<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    addr: SocketAddr,
    seg_size: u16,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (&buf, addr, seg_size);
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.udp_send_gso(sock, buf, addr, seg_size),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn try_recv_from(
    &self,
    sock: &Self::Sock,
    buf: &mut [u8],
  ) -> Option<IoResult<(usize, SocketAddr)>> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = buf;
    forward_pair_or!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.try_recv_from(sock, buf),
      Some(Err(foreign_handle(TXT_FOREIGN_HANDLE)))
    )
  }

  fn try_recv_connected(&self, sock: &Self::Sock, buf: &mut [u8]) -> Option<IoResult<usize>> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = buf;
    forward_pair_or!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.try_recv_connected(sock, buf),
      Some(Err(foreign_handle(TXT_FOREIGN_HANDLE)))
    )
  }

  fn try_send_to(
    &self,
    sock: &Self::Sock,
    buf: &[u8],
    addr: SocketAddr,
  ) -> Option<IoResult<usize>> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (buf, addr);
    forward_pair_or!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.try_send_to(sock, buf, addr),
      Some(Err(foreign_handle(TXT_FOREIGN_HANDLE)))
    )
  }

  fn try_recv_batch(
    &self,
    sock: &Self::Sock,
    buf_li: &mut [&mut [u8]],
    meta_li: &mut [UdpPktMeta],
  ) -> Option<IoResult<usize>> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (buf_li, meta_li);
    forward_pair_or!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.try_recv_batch(sock, buf_li, meta_li),
      Some(Err(foreign_handle(TXT_FOREIGN_HANDLE)))
    )
  }

  fn try_send_batch(
    &self,
    sock: &Self::Sock,
    pkt_li: &[&[u8]],
    addr_li: &[SocketAddr],
  ) -> Option<IoResult<usize>> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (pkt_li, addr_li);
    forward_pair_or!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.try_send_batch(sock, pkt_li, addr_li),
      Some(Err(foreign_handle(TXT_FOREIGN_HANDLE)))
    )
  }

  fn try_send_gso(
    &self,
    sock: &Self::Sock,
    seg_li: &[&[u8]],
    addr: SocketAddr,
    seg_size: u16,
  ) -> Option<IoResult<usize>> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (seg_li, addr, seg_size);
    forward_pair_or!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.try_send_gso(sock, seg_li, addr, seg_size),
      Some(Err(foreign_handle(TXT_FOREIGN_HANDLE)))
    )
  }
}
