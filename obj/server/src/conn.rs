//! Single-flight reconnectable RPC connection wrapper for [`crate::PeerObjClient`].

use core::{future::Future, mem, pin::Pin};
use std::{
  cell::RefCell,
  future::poll_fn,
  net::SocketAddr,
  rc::Rc,
  task::{Poll, Waker},
};

use anydb_spi_obj::{ObjErr, ObjResult};
use hio_quic_plain::PlainEndpoint;
use hio_rpc::{RpcClient, RpcErr};
use hio_trait::UdpDriver;

struct PeerConnState<D: UdpDriver> {
  gen_id: u64,
  connect_seq: u64,
  client: Option<RpcClient<D>>,
  connecting: bool,
  last_err: Option<Box<str>>,
  next_waiter_id: u64,
  waiters: Vec<(u64, Waker)>,
}

/// Shared single-flight reconnectable RPC connection to one remote object peer.
pub struct ObjPeerConn<D: UdpDriver> {
  endpoint: Rc<PlainEndpoint<D>>,
  addr: SocketAddr,
  inner: RefCell<PeerConnState<D>>,
}

struct ConnectFlightGuard<'a, D: UdpDriver> {
  conn: &'a ObjPeerConn<D>,
  active: bool,
}

impl<D: UdpDriver> Drop for ConnectFlightGuard<'_, D> {
  fn drop(&mut self) {
    if !self.active {
      return;
    }
    let wakers = {
      let mut st = self.conn.inner.borrow_mut();
      st.connecting = false;
      st.last_err = None;
      mem::take(&mut st.waiters)
    };
    for (_, w) in wakers {
      w.wake();
    }
  }
}

struct ConnectWaiterGuard<'a, D: UdpDriver> {
  conn: &'a ObjPeerConn<D>,
  waiter_id: Option<u64>,
}

impl<D: UdpDriver> Drop for ConnectWaiterGuard<'_, D> {
  fn drop(&mut self) {
    let Some(id) = self.waiter_id.take() else {
      return;
    };
    self
      .conn
      .inner
      .borrow_mut()
      .waiters
      .retain(|(wid, _)| *wid != id);
  }
}

impl<D: UdpDriver + 'static> ObjPeerConn<D> {
  /// Wraps an active `RpcClient` together with its owning `PlainEndpoint` and target `SocketAddr`.
  #[must_use]
  pub fn new(endpoint: Rc<PlainEndpoint<D>>, addr: SocketAddr, client: RpcClient<D>) -> Self {
    Self {
      endpoint,
      addr,
      inner: RefCell::new(PeerConnState {
        gen_id: 1,
        connect_seq: 0,
        client: Some(client),
        connecting: false,
        last_err: None,
        next_waiter_id: 0,
        waiters: Vec::new(),
      }),
    }
  }

  /// Creates an initially disconnected handle that connects lazily on first use.
  #[must_use]
  pub fn disconnected(endpoint: Rc<PlainEndpoint<D>>, addr: SocketAddr) -> Self {
    Self {
      endpoint,
      addr,
      inner: RefCell::new(PeerConnState {
        gen_id: 0,
        connect_seq: 0,
        client: None,
        connecting: false,
        last_err: None,
        next_waiter_id: 0,
        waiters: Vec::new(),
      }),
    }
  }

  /// Returns the target peer socket address.
  #[must_use]
  pub const fn addr(&self) -> SocketAddr {
    self.addr
  }

  /// Returns `true` if no healthy open connection is currently cached.
  #[must_use]
  pub fn needs_reconnect(&self) -> bool {
    let st = self.inner.borrow();
    st.client
      .as_ref()
      .is_none_or(|c| c.is_closed() || c.is_peer_draining())
  }

  pub(crate) fn invalidate_if_gen(&self, gen_id: u64) {
    let mut st = self.inner.borrow_mut();
    if st.gen_id == gen_id {
      st.client = None;
    }
  }

  pub(crate) fn try_cached(&self) -> Option<(u64, RpcClient<D>)> {
    let st = self.inner.borrow();
    st.client
      .as_ref()
      .filter(|c| !c.is_closed() && !c.is_peer_draining())
      .map(|c| (st.gen_id, c.clone()))
  }

  pub(crate) async fn connect_or_wait(&self) -> ObjResult<(u64, RpcClient<D>)> {
    loop {
      let wait_seq = {
        let mut st = self.inner.borrow_mut();
        if let Some(client) = &st.client
          && !client.is_closed()
          && !client.is_peer_draining()
        {
          return Ok((st.gen_id, client.clone()));
        }
        if !st.connecting {
          st.client = None;
          st.connecting = true;
          st.last_err = None;
          st.connect_seq = st.connect_seq.wrapping_add(1).max(1);
          None
        } else {
          Some(st.connect_seq)
        }
      };

      let Some(observed_seq) = wait_seq else {
        let mut guard = ConnectFlightGuard {
          conn: self,
          active: true,
        };
        let res = self.endpoint.connect(self.addr).await;
        let (out, wakers) = {
          let mut st = self.inner.borrow_mut();
          st.connecting = false;
          let wakers = mem::take(&mut st.waiters);
          let out = match res {
            Ok(plain_conn) => {
              let rpc = RpcClient::new(plain_conn);
              st.gen_id = st.gen_id.wrapping_add(1).max(1);
              st.client = Some(rpc.clone());
              st.last_err = None;
              Ok((st.gen_id, rpc))
            }
            Err(err) => {
              let msg: Box<str> =
                format!("obj peer `{}` reconnect failed: {err}", self.addr).into();
              st.last_err = Some(msg.clone());
              Err(ObjErr::Backend(msg))
            }
          };
          (out, wakers)
        };
        guard.active = false;
        for (_, w) in wakers {
          w.wake();
        }
        return out;
      };

      let mut wait_guard = ConnectWaiterGuard {
        conn: self,
        waiter_id: None,
      };
      poll_fn(|cx| {
        let mut st = self.inner.borrow_mut();
        if !st.connecting {
          return Poll::Ready(());
        }
        if let Some(id) = wait_guard.waiter_id {
          if let Some((_, w)) = st.waiters.iter_mut().find(|(wid, _)| *wid == id)
            && !w.will_wake(cx.waker())
          {
            w.clone_from(cx.waker());
          }
        } else {
          let id = st.next_waiter_id;
          st.next_waiter_id = id.wrapping_add(1);
          wait_guard.waiter_id = Some(id);
          st.waiters.push((id, cx.waker().clone()));
        }
        Poll::Pending
      })
      .await;
      drop(wait_guard);

      let st = self.inner.borrow();
      if let Some(client) = &st.client
        && !client.is_closed()
        && !client.is_peer_draining()
      {
        return Ok((st.gen_id, client.clone()));
      }
      if st.connect_seq == observed_seq
        && let Some(err) = &st.last_err
      {
        return Err(ObjErr::Backend(err.clone()));
      }
    }
  }
}

pub(crate) type ReconnectFut<'a, D> =
  Pin<Box<dyn Future<Output = ObjResult<(u64, RpcClient<D>)>> + 'a>>;

pub(crate) enum RemoteEndpoint<D: UdpDriver> {
  Static(RpcClient<D>),
  Reconnect(Rc<ObjPeerConn<D>>),
}

impl<D: UdpDriver + 'static> RemoteEndpoint<D> {
  pub(crate) const fn can_reconnect(&self) -> bool {
    matches!(self, Self::Reconnect(_))
  }

  pub(crate) fn try_cached(&self) -> Option<(u64, RpcClient<D>)> {
    match self {
      Self::Static(client) => Some((0, client.clone())),
      Self::Reconnect(conn) => conn.try_cached(),
    }
  }

  pub(crate) fn reconnect(&self) -> ReconnectFut<'_, D> {
    match self {
      Self::Static(client) => {
        let c = client.clone();
        Box::pin(async move { Ok((0, c)) })
      }
      Self::Reconnect(conn) => Box::pin(conn.connect_or_wait()),
    }
  }

  pub(crate) fn invalidate(&self, gen_id: u64) {
    if let Self::Reconnect(conn) = self {
      conn.invalidate_if_gen(gen_id);
    }
  }
}

pub(crate) const fn is_reconnectable_err(err: &RpcErr) -> bool {
  matches!(
    err,
    RpcErr::Closed | RpcErr::Timeout | RpcErr::Draining | RpcErr::Transport(_)
  )
}
