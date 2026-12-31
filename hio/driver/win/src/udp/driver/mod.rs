//! `UdpDriver` implementation for the completion-port driver.
//!
//! The bodies live in sibling modules by responsibility: [`caps`] holds the
//! provider probes and per-socket options, [`recv`] and [`send`] the single and
//! batch datagram paths, and [`gso`] the segmentation-offload path with its
//! fallback. One trait implementation may not be split across modules, so this
//! file keeps `impl UdpDriver for WinDriver` and forwards each method to the
//! inherent method of the matching module.

use std::{future::Future, net::SocketAddr};

use hio_trait::{
  BufResult, IoBuf, IoBufMut, IoResult, UdpBatch, UdpBatchMut, UdpDriver, UdpPktMeta,
};

use crate::{iocp::WinDriver, net::WinSock};

mod caps;
mod gso;
mod recv;
mod send;

impl UdpDriver for WinDriver {
  fn udp_bind(&self, sock: &WinSock, addr: SocketAddr) -> IoResult<()> {
    self.bind_dgram(sock, addr)
  }

  fn udp_connect(&self, sock: &WinSock, addr: SocketAddr) -> IoResult<()> {
    self.connect_dgram(sock, addr)
  }

  fn udp_local_addr(&self, sock: &WinSock) -> IoResult<SocketAddr> {
    self.dgram_local_addr(sock)
  }

  fn set_gro(&self, sock: &WinSock, enabled: bool) -> IoResult<()> {
    self.set_gro_opt(sock, enabled)
  }

  fn gso_max_seg(&self, sock: &WinSock) -> u16 {
    self.seg_payload_max(sock)
  }

  fn set_tos_ecn(&self, sock: &WinSock, tos: u8) -> IoResult<()> {
    self.set_tos_ecn_opt(sock, tos)
  }

  fn set_ttl(&self, sock: &WinSock, ttl: u32) -> IoResult<()> {
    self.set_ttl_opt(sock, ttl)
  }

  fn dont_frag_ok(&self, sock: &WinSock) -> bool {
    self.dont_frag(sock)
  }

  fn udp_recv_from<'a, B: IoBufMut>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
  ) -> impl Future<Output = BufResult<(usize, SocketAddr), B>> + use<'a, B> {
    self.recv_dgram_from(sock, buf)
  }

  fn udp_recv_connected<'a, B: IoBufMut>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.recv_dgram_connected(sock, buf)
  }

  fn udp_recv_meta_from<'a, B: IoBufMut>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
  ) -> impl Future<Output = BufResult<UdpPktMeta, B>> + use<'a, B> {
    self.recv_dgram_meta(sock, buf)
  }

  fn udp_send_to<'a, B: IoBuf>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
    addr: SocketAddr,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.send_dgram_to(sock, buf, addr)
  }

  fn udp_send_connected<'a, B: IoBuf>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.send_dgram_connected(sock, buf)
  }

  fn try_send_connected(&self, sock: &WinSock, buf: &[u8]) -> Option<IoResult<usize>> {
    self.try_send_dgram_connected(sock, buf)
  }

  fn udp_recv_batch<'a, B: UdpBatchMut>(
    &'a self,
    sock: &'a WinSock,
    batch: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.recv_dgram_batch(sock, batch)
  }

  fn udp_send_batch<'a, B: UdpBatch>(
    &'a self,
    sock: &'a WinSock,
    batch: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.send_dgram_batch(sock, batch)
  }

  fn udp_send_gso<'a, B: IoBuf>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
    addr: SocketAddr,
    seg_size: u16,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.send_dgram_gso(sock, buf, addr, seg_size)
  }

  fn try_recv_from(&self, sock: &WinSock, buf: &mut [u8]) -> Option<IoResult<(usize, SocketAddr)>> {
    self.try_recv_dgram_from(sock, buf)
  }

  fn try_recv_connected(&self, sock: &WinSock, buf: &mut [u8]) -> Option<IoResult<usize>> {
    self.try_recv_dgram_connected(sock, buf)
  }

  fn try_send_to(&self, sock: &WinSock, buf: &[u8], addr: SocketAddr) -> Option<IoResult<usize>> {
    self.try_send_dgram_to(sock, buf, addr)
  }

  fn try_recv_batch(
    &self,
    sock: &WinSock,
    buf_li: &mut [&mut [u8]],
    meta_li: &mut [UdpPktMeta],
  ) -> Option<IoResult<usize>> {
    self.try_recv_dgram_batch(sock, buf_li, meta_li)
  }

  fn try_send_batch(
    &self,
    sock: &WinSock,
    pkt_li: &[&[u8]],
    addr_li: &[SocketAddr],
  ) -> Option<IoResult<usize>> {
    self.try_send_dgram_batch(sock, pkt_li, addr_li)
  }

  fn try_send_gso(
    &self,
    sock: &WinSock,
    seg_li: &[&[u8]],
    addr: SocketAddr,
    seg_size: u16,
  ) -> Option<IoResult<usize>> {
    self.try_send_dgram_gso(sock, seg_li, addr, seg_size)
  }
}
