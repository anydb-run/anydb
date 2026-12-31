//! UDP operations of the mock driver.

use std::{future::Future, net::SocketAddr};

use hio_trait::{
  BufResult, IoBuf, IoBufMut, IoResult, NetDriver, UdpBatch, UdpBatchMut, UdpDriver, UdpPktMeta,
  check_gso_seg_cnt, check_udp_batch_cap, check_udp_cap, udp_empty_cap_err,
};

use super::*;

impl UdpDriver for MockDriver {
  fn udp_bind(&self, sock: &Self::Sock, addr: SocketAddr) -> IoResult<()> {
    self
      .inner
      .borrow_mut()
      .net
      .udp_bind(sock.id_for(self)?, addr)
  }

  fn udp_connect(&self, sock: &Self::Sock, addr: SocketAddr) -> IoResult<()> {
    self
      .inner
      .borrow_mut()
      .net
      .udp_connect(sock.id_for(self)?, addr)
  }

  fn udp_local_addr(&self, sock: &Self::Sock) -> IoResult<SocketAddr> {
    self.inner.borrow().net.udp_local_addr(sock.id_for(self)?)
  }

  fn set_gro(&self, sock: &Self::Sock, enabled: bool) -> IoResult<()> {
    self
      .inner
      .borrow_mut()
      .net
      .set_gro(sock.id_for(self)?, enabled)
  }

  fn gso_max_seg(&self, sock: &Self::Sock) -> u16 {
    sock
      .id_for(self)
      .map_or(1, |id| self.inner.borrow().net.gso_max_seg(id))
  }

  fn dont_frag_ok(&self, sock: &Self::Sock) -> bool {
    sock
      .id_for(self)
      .is_ok_and(|id| self.inner.borrow().net.dont_frag_ok(id))
  }

  fn set_tos_ecn(&self, sock: &Self::Sock, tos: u8) -> IoResult<()> {
    self
      .inner
      .borrow_mut()
      .net
      .set_tos_ecn(sock.id_for(self)?, tos)
  }

  fn set_ttl(&self, sock: &Self::Sock, ttl: u32) -> IoResult<()> {
    self.inner.borrow_mut().net.set_ttl(sock.id_for(self)?, ttl)
  }

  fn udp_recv_from<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<(usize, SocketAddr), B>> + use<'a, B> {
    sock.with_async_buf(self, buf, move |ep_id, buf| {
      async move {
        // A zero-length receive would consume a datagram the caller never reads.
        if buf.buf_cap() == 0 {
          return (Err(udp_empty_cap_err()), buf);
        }
        let (res, buf) = self.future_recv_from(OpData::UdpRecv { ep_id }, buf).await;
        (res.map(|meta| (meta.len, meta.addr)), buf)
      }
    })
  }

  fn udp_recv_connected<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    sock.with_async_buf(self, buf, move |ep_id, buf| {
      async move {
        // A zero-length receive would consume a datagram the caller never reads.
        if buf.buf_cap() == 0 {
          return (Err(udp_empty_cap_err()), buf);
        }
        let (res, buf) = self
          .future_recv_from(OpData::UdpRecvConnected { ep_id }, buf)
          .await;
        (res.map(|meta| meta.len), buf)
      }
    })
  }

  /// Receives one datagram with the same metadata the batch path reports.
  ///
  /// The full single-shot metadata is kept internally, so `truncated` reflects a
  /// datagram trimmed to the caller buffer instead of the default `false`.
  fn udp_recv_meta_from<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<UdpPktMeta, B>> + use<'a, B> {
    sock.with_async_buf(self, buf, move |ep_id, buf| {
      async move {
        // A zero-length receive would consume a datagram the caller never reads.
        if buf.buf_cap() == 0 {
          return (Err(udp_empty_cap_err()), buf);
        }
        self.future_recv_from(OpData::UdpRecv { ep_id }, buf).await
      }
    })
  }

  async fn udp_recv_managed_from(
    &self,
    sock: &Self::Sock,
    pool: &Self::BufPool,
  ) -> IoResult<(UdpPktMeta, Self::ManagedBuf)> {
    // A foreign receive must not consume a pool block or an injected fault.
    let ep_id = sock.id_for(self)?;
    let buf = self.buf_acquire(pool)?;
    let (res, buf) = self.future_recv_from(OpData::UdpRecv { ep_id }, buf).await;
    res.map(|meta| (meta, buf))
  }

  fn udp_send_to<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    addr: SocketAddr,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    sock.with_buf(self, buf, move |ep_id, buf| {
      self.future_write(OpData::UdpSend { ep_id, addr }, buf)
    })
  }

  fn udp_send_connected<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    sock.with_async_buf(self, buf, move |ep_id, buf| {
      let peer = self.inner.borrow().net.udp_peer(ep_id);
      async move {
        let addr = match peer {
          Ok(addr) => addr,
          Err(err) => return (Err(err), buf),
        };
        self
          .future_write(OpData::UdpSend { ep_id, addr }, buf)
          .await
      }
    })
  }

  fn udp_recv_batch<'a, B: UdpBatchMut>(
    &'a self,
    sock: &'a Self::Sock,
    batch: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    sock.with_async_buf(self, batch, move |ep_id, batch| {
      self.future_batch_read(ep_id, batch)
    })
  }

  fn udp_send_batch<'a, B: UdpBatch>(
    &'a self,
    sock: &'a Self::Sock,
    batch: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    sock.with_buf(self, batch, move |ep_id, batch| {
      self.future_batch_write(ep_id, batch)
    })
  }

  fn udp_send_gso<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    addr: SocketAddr,
    seg_size: u16,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    sock.with_buf(self, buf, move |ep_id, buf| {
      self.future_write(
        OpData::UdpSendGso {
          ep_id,
          addr,
          seg_size,
        },
        buf,
      )
    })
  }

  fn try_recv_from(
    &self,
    sock: &Self::Sock,
    buf: &mut [u8],
  ) -> Option<IoResult<(usize, SocketAddr)>> {
    sock.try_io(self, |ep_id| {
      // A zero-length receive would consume a datagram the caller never reads.
      if let Err(err) = check_udp_cap(buf.len()) {
        return Some(Err(err));
      }
      if !self.inner.borrow().net.udp_recv_ready(ep_id) {
        return None;
      }
      let res = self.inner.borrow_mut().net.udp_recv(ep_id, buf);
      Some(res.map(|meta| (meta.len, meta.addr)))
    })
  }

  fn try_recv_connected(&self, sock: &Self::Sock, buf: &mut [u8]) -> Option<IoResult<usize>> {
    sock.try_io(self, |ep_id| {
      // A zero-length receive would consume a datagram the caller never reads.
      if let Err(err) = check_udp_cap(buf.len()) {
        return Some(Err(err));
      }
      if !self.inner.borrow().net.udp_recv_connected_ready(ep_id) {
        return None;
      }
      let res = self.inner.borrow_mut().net.udp_recv_connected(ep_id, buf);
      Some(res.map(|meta| meta.len))
    })
  }

  fn try_send_to(
    &self,
    sock: &Self::Sock,
    buf: &[u8],
    addr: SocketAddr,
  ) -> Option<IoResult<usize>> {
    sock.try_io(self, |ep_id| {
      let res = self.inner.borrow_mut().net.udp_send(ep_id, buf, addr, 0);
      Some(res)
    })
  }

  fn try_send_connected(&self, sock: &Self::Sock, buf: &[u8]) -> Option<IoResult<usize>> {
    sock.try_io(self, |ep_id| {
      let peer = match self.inner.borrow().net.udp_peer(ep_id) {
        Ok(addr) => addr,
        Err(err) => return Some(Err(err)),
      };
      let res = self.inner.borrow_mut().net.udp_send(ep_id, buf, peer, 0);
      Some(res)
    })
  }

  fn try_recv_batch(
    &self,
    sock: &Self::Sock,
    buf_li: &mut [&mut [u8]],
    meta_li: &mut [UdpPktMeta],
  ) -> Option<IoResult<usize>> {
    sock.try_io(self, |ep_id| {
      let limit = buf_li.len().min(meta_li.len());
      // One empty slot would consume a datagram without delivering it, so the
      // whole batch is refused before the queue is touched.
      if let Err(err) = check_udp_batch_cap(buf_li.iter().take(limit).map(|buf| buf.len())) {
        return Some(Err(err));
      }
      if !self.inner.borrow().net.udp_recv_ready(ep_id) {
        return None;
      }
      let mut inner = self.inner.borrow_mut();
      let res = inner.net.udp_recv_batch(ep_id, &mut buf_li[..limit]);
      Some(res.map(|read_li| {
        let cnt = read_li.len();
        meta_li[..cnt].copy_from_slice(&read_li);
        cnt
      }))
    })
  }

  fn try_send_batch(
    &self,
    sock: &Self::Sock,
    pkt_li: &[&[u8]],
    addr_li: &[SocketAddr],
  ) -> Option<IoResult<usize>> {
    sock.try_io(self, |ep_id| {
      let res = self
        .inner
        .borrow_mut()
        .net
        .udp_send_batch(ep_id, pkt_li, addr_li);
      Some(res)
    })
  }

  fn try_send_gso(
    &self,
    sock: &Self::Sock,
    seg_li: &[&[u8]],
    addr: SocketAddr,
    seg_size: u16,
  ) -> Option<IoResult<usize>> {
    sock.try_io(self, |ep_id| {
      // The mock honours the same contract as a real backend: a table wider than
      // one call accepts is refused before any datagram leaves the queue.
      if let Err(err) = check_gso_seg_cnt(seg_li.len()) {
        return Some(Err(err));
      }
      let mut inner = self.inner.borrow_mut();
      let mut total = 0;
      for seg in seg_li {
        match inner.net.udp_send(ep_id, seg, addr, seg_size) {
          Ok(len) => total += len,
          Err(err) => return Some(Err(err)),
        }
      }
      Some(Ok(total))
    })
  }
}
