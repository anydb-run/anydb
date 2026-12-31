//! Multi-socket plaintext QUIC listener bound to explicit local IPv4/IPv6 addresses.

use std::{
  io::{Error as StdIoError, ErrorKind},
  net::SocketAddr,
  rc::Rc,
};

use hio_exec::{JoinHandle, spawn_local};
use hio_net::NetCore;
pub use hio_quic_core::fan_in::DEFAULT_ACCEPT_QUEUE_CAP;
use hio_quic_core::{
  error::{Error, Result},
  fan_in::AcceptFanIn,
};
use hio_trait::UdpDriver;

use crate::{
  conn_handle::PlainConn,
  endpoint::{PlainCfg, PlainEndpoint},
};

/// Multi-homed plaintext QUIC listener binding one socket per explicit local address.
///
/// Each bound socket replies strictly from the local IP that received the client
/// datagram, preventing asymmetric routing and Linux `rp_filter` drops.
pub struct PlainEndpointSet<D: UdpDriver> {
  endpoints: Vec<Rc<PlainEndpoint<D>>>,
  inner: Rc<AcceptFanIn<PlainConn<D>>>,
  tasks: Vec<JoinHandle<()>>,
}

impl<D: UdpDriver> Drop for PlainEndpointSet<D> {
  fn drop(&mut self) {
    self.inner.close_now();
    for task in self.tasks.drain(..) {
      task.abort();
    }
    for ep in &self.endpoints {
      ep.begin_drain();
    }
  }
}

impl<D: UdpDriver + 'static> PlainEndpointSet<D> {
  /// Binds one [`PlainEndpoint`] per explicit local socket address in `addrs`
  /// using [`DEFAULT_ACCEPT_QUEUE_CAP`].
  pub fn bind_all(core: NetCore<D>, addrs: &[SocketAddr], cfg: PlainCfg) -> Result<Self> {
    Self::bind_all_with_cap(core, addrs, cfg, DEFAULT_ACCEPT_QUEUE_CAP)
  }

  /// Binds one [`PlainEndpoint`] per explicit local socket address in `addrs`
  /// with a bounded accept queue capacity of at least 1.
  pub fn bind_all_with_cap(
    core: NetCore<D>,
    addrs: &[SocketAddr],
    cfg: PlainCfg,
    accept_queue_cap: usize,
  ) -> Result<Self> {
    if addrs.is_empty() {
      return Err(Error::Io(StdIoError::new(
        ErrorKind::InvalidInput,
        "PlainEndpointSet requires at least one local address",
      )));
    }
    let mut endpoints = Vec::with_capacity(addrs.len());
    for &addr in addrs {
      endpoints.push(Rc::new(PlainEndpoint::bind(core.clone(), addr, cfg)?));
    }
    let inner = Rc::new(AcceptFanIn::<PlainConn<D>, Error>::new(
      endpoints.len(),
      accept_queue_cap,
    ));
    let mut tasks = Vec::with_capacity(endpoints.len());
    let peer_ep_li = Rc::new(endpoints.clone());
    for ep in &endpoints {
      let ep_ref = Rc::clone(ep);
      let task_peer_li = Rc::clone(&peer_ep_li);
      let st = Rc::clone(&inner);
      let task = spawn_local(async move {
        loop {
          // Pause accepting from the underlying endpoint while the shared queue
          // is at capacity so incoming connections exert backpressure cleanly.
          st.wait_for_space().await;
          if st.is_closed() {
            break;
          }
          match ep_ref.accept().await {
            Ok(conn) => st.push_conn(conn).await,
            Err(Error::Draining) => break,
            Err(err) => {
              st.record_fatal_err(err);
              st.begin_drain();
              for peer_ep in task_peer_li.iter() {
                peer_ep.begin_drain();
              }
              break;
            }
          }
        }
        st.task_finished();
      });
      tasks.push(task);
    }
    Ok(Self {
      endpoints,
      inner,
      tasks,
    })
  }

  /// Returns all local bound socket addresses in binding order.
  pub fn local_addr_li(&self) -> Result<Vec<SocketAddr>> {
    let mut out = Vec::with_capacity(self.endpoints.len());
    for ep in &self.endpoints {
      out.push(ep.local_addr()?);
    }
    Ok(out)
  }

  /// Returns the number of bound endpoints in this set.
  #[must_use]
  pub fn len(&self) -> usize {
    self.endpoints.len()
  }

  /// Returns `true` if no endpoints are bound.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.endpoints.is_empty()
  }

  /// Returns the number of accepted connections currently buffered in the shared queue.
  #[must_use]
  pub fn pending_accept_len(&self) -> usize {
    self.inner.pending_accept_len()
  }

  /// Signals every endpoint in the set to stop accepting new connections and drain gracefully.
  pub fn begin_drain(&self) {
    self.inner.begin_drain();
    for ep in &self.endpoints {
      ep.begin_drain();
    }
  }

  /// Immediately closes all endpoints, clears queued handshakes, and wakes waiters.
  pub fn close_now(&self) {
    self.inner.close_now();
    for ep in &self.endpoints {
      ep.close_now();
    }
  }

  /// Returns `true` after [`Self::begin_drain`] has been called.
  #[must_use]
  pub fn is_draining(&self) -> bool {
    self.inner.is_draining()
  }

  /// Accepts the next incoming connection from any socket in the set.
  pub async fn accept(&self) -> Result<PlainConn<D>> {
    self.inner.accept().await
  }
}
