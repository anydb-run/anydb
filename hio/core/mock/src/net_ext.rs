//! Extended socket options, `FIONREAD`/`MSG_PEEK` and vector UDP simulation ([`NetExtDriver`]).

use std::{
  future::Future,
  net::{Ipv4Addr, SocketAddr},
  time::Duration,
};

use hio_trait::{
  BufResult, IoBufMut, IoResult, IoVecBuf, IoVecBufMut, NetExtDriver, SockKeepAlive,
  udp_empty_cap_err,
};

use crate::driver::{MockDriver, OpData};

impl NetExtDriver for MockDriver {
  fn sock_keepalive(&self, sock: &Self::Sock) -> IoResult<SockKeepAlive> {
    Ok(
      self
        .inner()
        .borrow()
        .net
        .ext_opt(sock.id_for(self)?)?
        .keepalive,
    )
  }

  fn set_keepalive(&self, sock: &Self::Sock, cfg: SockKeepAlive) -> IoResult<()> {
    self
      .inner()
      .borrow_mut()
      .net
      .ext_opt_mut(sock.id_for(self)?)?
      .keepalive = cfg;
    Ok(())
  }

  fn sock_linger(&self, sock: &Self::Sock) -> IoResult<Option<Duration>> {
    Ok(
      self
        .inner()
        .borrow()
        .net
        .ext_opt(sock.id_for(self)?)?
        .linger,
    )
  }

  fn set_linger(&self, sock: &Self::Sock, dur: Option<Duration>) -> IoResult<()> {
    self
      .inner()
      .borrow_mut()
      .net
      .ext_opt_mut(sock.id_for(self)?)?
      .linger = dur;
    Ok(())
  }

  fn sock_broadcast(&self, sock: &Self::Sock) -> IoResult<bool> {
    Ok(
      self
        .inner()
        .borrow()
        .net
        .ext_opt(sock.id_for(self)?)?
        .broadcast,
    )
  }

  fn set_broadcast(&self, sock: &Self::Sock, enabled: bool) -> IoResult<()> {
    self
      .inner()
      .borrow_mut()
      .net
      .ext_opt_mut(sock.id_for(self)?)?
      .broadcast = enabled;
    Ok(())
  }

  fn sock_ip_ttl(&self, sock: &Self::Sock) -> IoResult<u32> {
    Ok(
      self
        .inner()
        .borrow()
        .net
        .ext_opt(sock.id_for(self)?)?
        .ip_ttl,
    )
  }

  fn set_ip_ttl(&self, sock: &Self::Sock, ttl: u32) -> IoResult<()> {
    self
      .inner()
      .borrow_mut()
      .net
      .set_ttl(sock.id_for(self)?, ttl)
  }

  fn sock_join_multicast_v4(
    &self,
    sock: &Self::Sock,
    group: Ipv4Addr,
    iface: Ipv4Addr,
  ) -> IoResult<()> {
    self
      .inner()
      .borrow_mut()
      .net
      .ext_opt_mut(sock.id_for(self)?)?
      .multicast_v4
      .insert((group, iface));
    Ok(())
  }

  fn sock_leave_multicast_v4(
    &self,
    sock: &Self::Sock,
    group: Ipv4Addr,
    iface: Ipv4Addr,
  ) -> IoResult<()> {
    self
      .inner()
      .borrow_mut()
      .net
      .ext_opt_mut(sock.id_for(self)?)?
      .multicast_v4
      .remove(&(group, iface));
    Ok(())
  }

  fn sock_fionread(&self, sock: &Self::Sock) -> IoResult<usize> {
    self.inner().borrow().net.fionread(sock.id_for(self)?)
  }

  fn sock_recv_peek<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    sock.with_buf(self, buf, move |ep_id, buf| {
      self.future_read(OpData::RecvPeek { ep_id }, buf)
    })
  }

  fn udp_recv_vec_from<'a, B: IoVecBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<(usize, SocketAddr), B>> + use<'a, B> {
    sock.with_async_buf(self, buf, move |ep_id, buf| {
      async move {
        // A table without writable bytes still consumes one datagram, so the
        // impossible request is refused before it reaches the operation queue.
        if buf.vec_len() == 0 || buf.total_cap() == 0 {
          return (Err(udp_empty_cap_err()), buf);
        }
        self
          .future_vec_recv_from(buf, move |slice_li| OpData::UdpRecvVec { ep_id, slice_li })
          .await
      }
    })
  }

  fn udp_send_vec_to<'a, B: IoVecBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    addr: SocketAddr,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    sock.with_buf(self, buf, move |ep_id, buf| {
      self.future_vec_write_with(buf, move |slice_li| OpData::UdpSendVec {
        ep_id,
        addr,
        slice_li,
      })
    })
  }
}
