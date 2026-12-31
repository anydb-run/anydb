//! TCP operations of the mock driver.

use std::{
  future::{Future, poll_fn},
  net::SocketAddr,
  task::Poll,
};

use hio_trait::{
  BufResult, IoBuf, IoBufMut, IoError, IoResult, IoVecBuf, IoVecBufMut, Shutdown, TcpDriver,
};

use super::*;

impl TcpDriver for MockDriver {
  fn tcp_bind(&self, sock: &Self::Sock, addr: SocketAddr) -> IoResult<()> {
    self
      .inner
      .borrow_mut()
      .net
      .bind_tcp(sock.id_for(self)?, addr)
  }

  fn tcp_listen(&self, sock: &Self::Sock, backlog: i32) -> IoResult<()> {
    self
      .inner
      .borrow_mut()
      .net
      .listen(sock.id_for(self)?, backlog)
  }

  fn tcp_local_addr(&self, sock: &Self::Sock) -> IoResult<SocketAddr> {
    self.inner.borrow().net.local_addr(sock.id_for(self)?)
  }

  fn tcp_peer_addr(&self, sock: &Self::Sock) -> IoResult<SocketAddr> {
    self.inner.borrow().net.peer_addr(sock.id_for(self)?)
  }

  fn tcp_set_nodelay(&self, sock: &Self::Sock, nodelay: bool) -> IoResult<()> {
    self
      .inner
      .borrow_mut()
      .net
      .set_nodelay(sock.id_for(self)?, nodelay)
  }

  fn tcp_accept_unbound<'a>(
    &'a self,
    listener: &'a Self::Sock,
  ) -> impl Future<Output = IoResult<(Self::UnboundSock, SocketAddr)>> + use<'a> {
    let fut = listener
      .id_for(self)
      .map(|ep_id| self.future_plain(OpData::Accept { ep_id }));
    async move {
      let (ep_id, addr) = fut?.await?.into_accept()?;
      let inner = self.inner.borrow();
      let (domain, ty, cfg) = inner.net.ep_spec(ep_id)?;
      let unbound = MockUnboundSock::accepted(
        inner.driver_id,
        ep_id,
        domain,
        ty,
        cfg,
        inner.unadopted.clone(),
      );
      Ok((unbound, addr))
    }
  }

  fn tcp_connect<'a>(
    &'a self,
    sock: &'a Self::Sock,
    addr: SocketAddr,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    let fut = sock
      .id_for(self)
      .map(|ep_id| self.future_plain(OpData::ConnectTcp { ep_id, addr }));
    async move { fut?.await?.into_unit() }
  }

  fn tcp_connect_with<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    addr: SocketAddr,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    sock.with_async_buf(self, buf, move |ep_id, buf| {
      let connect = self.future_plain(OpData::ConnectTcp { ep_id, addr });
      async move {
        if let Err(err) = connect.await.and_then(|done| done.into_unit()) {
          return (Err(err), buf);
        }
        self.future_write(OpData::Send { ep_id }, buf).await
      }
    })
  }

  fn tcp_recv<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    sock.with_buf(self, buf, move |ep_id, buf| {
      self.future_read(OpData::Recv { ep_id }, buf)
    })
  }

  async fn tcp_recv_managed(
    &self,
    sock: &Self::Sock,
    pool: &Self::BufPool,
  ) -> IoResult<Self::ManagedBuf> {
    // Roll the exhaustion fault lazily inside the async block: a future
    // dropped before its first poll must not advance the RNG or bump the
    // fault counters, matching the vector faults in `fs_ext`.
    let ep_id = sock.id_for(self)?;
    let buf = self.alloc_managed(pool)?;
    self.future_managed(OpData::Recv { ep_id }, buf).await
  }

  fn tcp_recv_vec<'a, B: IoVecBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    sock.with_buf(self, buf, move |ep_id, buf| {
      self.future_vec_read(ep_id, buf)
    })
  }

  fn tcp_send<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    sock.with_buf(self, buf, move |ep_id, buf| {
      self.future_write(OpData::Send { ep_id }, buf)
    })
  }

  fn tcp_send_zc<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    sock.with_buf(self, buf, move |ep_id, buf| {
      self.future_write(OpData::SendZc { ep_id }, buf)
    })
  }

  fn tcp_send_vec<'a, B: IoVecBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    sock.with_buf(self, buf, move |ep_id, buf| {
      self.future_vec_write(ep_id, buf)
    })
  }

  fn tcp_shutdown<'a>(
    &'a self,
    sock: &'a Self::Sock,
    how: Shutdown,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    let fut = sock
      .id_for(self)
      .map(|ep_id| self.future_plain(OpData::Shutdown { ep_id, how }));
    async move { fut?.await?.into_unit() }
  }

  fn tcp_readable<'a>(
    &'a self,
    sock: &'a Self::Sock,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    let ep_id = sock.id_for(self);
    async move {
      let ep_id = ep_id?;
      poll_fn(|cx| {
        let mut inner = self.inner.borrow_mut();
        if inner.net.idle_state(ep_id).is_none() {
          return Poll::Ready(Err(IoError::closed()));
        }
        if inner.net.read_ready(ep_id) {
          Poll::Ready(Ok(()))
        } else {
          inner.park_read_waker(cx.waker());
          Poll::Pending
        }
      })
      .await
    }
  }
}
