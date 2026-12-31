//! Socket and address-family plumbing of the mock driver.

use std::{
  future::{Future, ready},
  io,
  net::{TcpStream, UdpSocket},
  rc::Rc,
};

use hio_trait::{
  Domain, IoResult, NetDriver, NetStdDriver, SockCfg, SockType, TXT_FOREIGN_UNBOUND,
};

use super::*;
use crate::{
  error::err,
  net::{MockBufPool, MockManagedBuf, MockSock, MockUnboundSock},
};

impl NetDriver for MockDriver {
  type UnboundSock = MockUnboundSock;
  type Sock = MockSock;
  type BufPool = MockBufPool;
  type ManagedBuf = MockManagedBuf;

  fn sock_open(&self, domain: Domain, ty: SockType, cfg: &SockCfg) -> IoResult<Self::UnboundSock> {
    let inner = self.inner.borrow();
    Ok(MockUnboundSock::local(
      inner.driver_id,
      domain,
      ty,
      *cfg,
      inner.unadopted.clone(),
    ))
  }

  fn sock_adopt(&self, mut unbound: Self::UnboundSock) -> IoResult<Self::Sock> {
    // A locally created handle owns no endpoint yet, so it may be adopted on any
    // thread or driver: the endpoint is built in the adopting fabric. An
    // accepted handle carries an endpoint and its pipe in the creating fabric,
    // so it stays bound to that driver.
    if let Some(ep_id) = unbound.ep_id {
      let inner = self.inner.borrow();
      if unbound.driver_id != inner.driver_id || unbound.owner_tid != inner.owner_thread.id() {
        return Err(err(io::ErrorKind::Unsupported, TXT_FOREIGN_UNBOUND));
      }
      unbound.adopted = true;
      return Ok(MockSock::new(ep_id, Rc::clone(&self.inner)));
    }
    unbound.adopted = true;
    let ep_id = self
      .inner
      .borrow_mut()
      .net
      .open_ep(unbound.domain, unbound.ty, unbound.cfg);
    Ok(MockSock::new(ep_id, Rc::clone(&self.inner)))
  }

  fn buf_pool_new(&self, buf_cap: u16, buf_len: u32) -> IoResult<Self::BufPool> {
    MockBufPool::new(buf_cap, buf_len)
  }

  #[inline]
  fn buf_acquire(&self, pool: &MockBufPool) -> IoResult<MockManagedBuf> {
    // The default `udp_recv_managed_from` reaches the pool through this method,
    // so it must share the injected exhaustion fault of the managed paths.
    self.alloc_managed(pool)
  }

  fn sock_close<'a>(&'a self, sock: Self::Sock) -> impl Future<Output = IoResult<()>> + use<'a> {
    // MockSock drops synchronously through its real owner, even on mismatch.
    ready(sock.id_for(self).map(drop))
  }
}

impl NetStdDriver for MockDriver {
  fn sock_from_std_tcp(&self, _sock: TcpStream) -> IoResult<Self::Sock> {
    Err(err(
      io::ErrorKind::Unsupported,
      "std TCP adoption is unsupported in the mock backend",
    ))
  }

  fn sock_from_std_udp(&self, _sock: UdpSocket) -> IoResult<Self::Sock> {
    Err(err(
      io::ErrorKind::Unsupported,
      "std UDP adoption is unsupported in the mock backend",
    ))
  }
}
