//! Multi-socket mTLS QUIC listener bound to explicit local IPv4/IPv6 addresses.

use std::{
  io::{Error as StdIoError, ErrorKind},
  net::SocketAddr,
  rc::Rc,
  time::Instant,
};

use hio_exec::{JoinHandle, spawn_local};
use hio_net::NetCore;
use hio_quic_core::fan_in::AcceptFanIn;
pub use hio_quic_core::fan_in::DEFAULT_ACCEPT_QUEUE_CAP;
use hio_signal::ShutdownFlag;
use hio_trait::UdpDriver;
use hio_udp::UdpSock;

use super::Endpoint;
use crate::{
  config::ServerCfg,
  error::{Error, Result},
  handle::QuicConn,
};

/// Multi-homed TLS/mTLS QUIC listener binding one socket per explicit local address.
///
/// Each bound socket replies strictly from the local IP that received the client
/// datagram, preventing asymmetric routing and Linux `rp_filter` drops.
pub struct QuicEndpointSet<D: UdpDriver> {
  endpoints: Vec<Rc<Endpoint<D>>>,
  shutdown: ShutdownFlag,
  inner: Rc<AcceptFanIn<QuicConn, Error>>,
  run_tasks: Vec<JoinHandle<()>>,
  accept_tasks: Vec<JoinHandle<()>>,
}

impl<D: UdpDriver> Drop for QuicEndpointSet<D> {
  fn drop(&mut self) {
    self.inner.close_now();
    self.shutdown.set();
    let now = Instant::now();
    for ep in &self.endpoints {
      ep.inner.borrow_mut().start_drain(now);
    }
    for task in self.accept_tasks.drain(..) {
      task.abort();
    }
    for task in self.run_tasks.drain(..) {
      task.abort();
    }
  }
}

impl<D: UdpDriver + 'static> QuicEndpointSet<D> {
  /// Binds one [`Endpoint`] per explicit local socket address in `addrs`
  /// using [`DEFAULT_ACCEPT_QUEUE_CAP`].
  pub fn bind_all(core: NetCore<D>, addrs: &[SocketAddr], cfg: ServerCfg) -> Result<Self> {
    Self::bind_all_with_cap(core, addrs, cfg, DEFAULT_ACCEPT_QUEUE_CAP)
  }

  /// Binds one [`Endpoint`] per explicit local socket address in `addrs`
  /// with a bounded accept queue capacity of at least 1.
  pub fn bind_all_with_cap(
    core: NetCore<D>,
    addrs: &[SocketAddr],
    cfg: ServerCfg,
    accept_queue_cap: usize,
  ) -> Result<Self> {
    if addrs.is_empty() {
      return Err(Error::Io(StdIoError::new(
        ErrorKind::InvalidInput,
        "QuicEndpointSet requires at least one local address",
      )));
    }
    let mut socks = Vec::with_capacity(addrs.len());
    for &addr in addrs {
      socks.push(UdpSock::bind(core.clone(), addr)?);
    }
    Self::from_socks(socks, cfg, accept_queue_cap)
  }

  /// Wraps pre-bound datagram sockets into a multi-address QUIC server set.
  pub fn from_socks(
    socks: Vec<UdpSock<D>>,
    cfg: ServerCfg,
    accept_queue_cap: usize,
  ) -> Result<Self> {
    if socks.is_empty() {
      return Err(Error::Io(StdIoError::new(
        ErrorKind::InvalidInput,
        "QuicEndpointSet requires at least one bound socket",
      )));
    }
    let mut endpoints = Vec::with_capacity(socks.len());
    for sock in socks {
      endpoints.push(Rc::new(Endpoint::server(sock, cfg.clone())?));
    }
    let shutdown = ShutdownFlag::new();
    let inner = Rc::new(AcceptFanIn::<QuicConn, Error>::new(
      endpoints.len(),
      accept_queue_cap,
    ));
    let mut run_tasks = Vec::with_capacity(endpoints.len());
    let mut accept_tasks = Vec::with_capacity(endpoints.len());
    let peer_ep_li = Rc::new(endpoints.clone());
    for ep in &endpoints {
      let run_ep = Rc::clone(ep);
      let run_peer_li = Rc::clone(&peer_ep_li);
      let run_flag = shutdown.clone();
      let run_st = Rc::clone(&inner);
      let run_task = spawn_local(async move {
        if let Err(err) = run_ep.run(&run_flag).await {
          run_st.record_fatal_err(err);
          run_st.begin_drain();
          run_flag.set();
          let now = Instant::now();
          for peer_ep in run_peer_li.iter() {
            peer_ep.inner.borrow_mut().start_drain(now);
          }
        }
      });
      run_tasks.push(run_task);

      let ep_ref = Rc::clone(ep);
      let accept_peer_li = Rc::clone(&peer_ep_li);
      let accept_flag = shutdown.clone();
      let st = Rc::clone(&inner);
      let accept_task = spawn_local(async move {
        loop {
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
              accept_flag.set();
              let now = Instant::now();
              for peer_ep in accept_peer_li.iter() {
                peer_ep.inner.borrow_mut().start_drain(now);
              }
              break;
            }
          }
        }
        st.task_finished();
      });
      accept_tasks.push(accept_task);
    }
    Ok(Self {
      endpoints,
      shutdown,
      inner,
      run_tasks,
      accept_tasks,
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
    self.shutdown.set();
    let now = Instant::now();
    for ep in &self.endpoints {
      ep.inner.borrow_mut().start_drain(now);
    }
  }

  /// Immediately closes all endpoints, clears queued handshakes, and wakes waiters.
  pub fn close_now(&self) {
    self.inner.close_now();
    self.shutdown.set();
    let now = Instant::now();
    for ep in &self.endpoints {
      let mut inner = ep.inner.borrow_mut();
      inner.start_drain(now);
      let closed: Vec<u64> = inner.conn.keys().copied().collect();
      inner.gc(&closed);
    }
  }

  /// Returns `true` after [`Self::begin_drain`] has been called.
  #[must_use]
  pub fn is_draining(&self) -> bool {
    self.inner.is_draining()
  }

  /// Accepts the next incoming connection from any socket in the set.
  pub async fn accept(&self) -> Result<QuicConn> {
    self.inner.accept().await
  }
}
