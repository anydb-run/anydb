//! Mutual-TLS QUIC RPC server adapters over `hio_quic::Endpoint` and `QuicEndpointSet`.

use std::{cell::RefCell, net::SocketAddr, rc::Rc};

use hio_exec::{JoinHandle, spawn_local};
use hio_quic::{Endpoint, Error as QuicErr, QuicConn, QuicEndpointSet, QuicResetWatch, QuicStream};
use hio_signal::ShutdownFlag;
use hio_trait::UdpDriver;

use super::{
  dispatch::{ResetWatcher, RpcAcceptConn, RpcServerCore, RpcServerStream, StreamRpcHandler},
  limits::{ServerLimits, ServerMetrics},
};
use crate::{
  error::{RpcErr, RpcResult},
  frame::map_hio_quic_err,
};

/// RAII drop guard aborting unfinished `QuicStream` halves on early handler cancellation.
pub struct QuicStreamGuard(pub(crate) QuicStream);

impl Drop for QuicStreamGuard {
  fn drop(&mut self) {
    self.0.abort_unfinished();
  }
}

impl ResetWatcher for QuicResetWatch {
  async fn wait(&self) {
    QuicResetWatch::wait(self).await;
  }
}

impl RpcServerStream for QuicStream {
  type ResetWatch = QuicResetWatch;
  type DropGuard = QuicStreamGuard;

  #[inline]
  fn reset_watcher(&self) -> Self::ResetWatch {
    QuicStream::reset_watch(self)
  }

  #[inline]
  fn drop_guard(&self) -> Self::DropGuard {
    QuicStreamGuard(self.clone())
  }
}

impl RpcAcceptConn for QuicConn {
  type Stream = QuicStream;

  async fn accept_bidi(&self) -> RpcResult<Self::Stream> {
    QuicConn::accept_bidi(self).await.map_err(map_hio_quic_err)
  }
}

/// Single-socket per-core `!Send` RPC server backed by an mTLS [`Endpoint`].
pub struct MtlsRpcServer<D: UdpDriver> {
  endpoint: Rc<Endpoint<D>>,
  shutdown: ShutdownFlag,
  fatal_err: Rc<RefCell<Option<QuicErr>>>,
  run_task: RefCell<Option<JoinHandle<()>>>,
  core: RpcServerCore,
}

impl<D: UdpDriver> Drop for MtlsRpcServer<D> {
  fn drop(&mut self) {
    self.shutdown.set();
    self.endpoint.begin_drain();
    if let Some(task) = self.run_task.borrow_mut().take() {
      task.abort();
    }
  }
}

impl<D: UdpDriver + 'static> MtlsRpcServer<D> {
  /// Wraps a bound [`Endpoint`] with default [`ServerLimits`] and drives its event loop.
  pub fn new(endpoint: Endpoint<D>) -> Self {
    Self::with_limits(endpoint, ServerLimits::default())
  }

  /// Wraps a bound [`Endpoint`] with explicit [`ServerLimits`] and drives its event loop.
  pub fn with_limits(endpoint: Endpoint<D>, limits: ServerLimits) -> Self {
    let endpoint = Rc::new(endpoint);
    let shutdown = ShutdownFlag::new();
    let fatal_err = Rc::new(RefCell::new(None));
    let ep_run = Rc::clone(&endpoint);
    let flag_run = shutdown.clone();
    let err_slot = Rc::clone(&fatal_err);
    let run_task = spawn_local(async move {
      if let Err(err) = ep_run.run(&flag_run).await {
        let mut slot = err_slot.borrow_mut();
        if slot.is_none() {
          *slot = Some(err);
        }
      }
      ep_run.begin_drain();
    });
    Self {
      endpoint,
      shutdown,
      fatal_err,
      run_task: RefCell::new(Some(run_task)),
      core: RpcServerCore::new(limits),
    }
  }

  /// Returns the local UDP socket address bound by this server.
  pub fn local_addr(&self) -> RpcResult<SocketAddr> {
    self
      .endpoint
      .local_addr()
      .map_err(|e| RpcErr::Transport(e.to_string().into()))
  }

  /// Signals graceful draining for new connections.
  pub fn begin_drain(&self) {
    self.shutdown.set();
    self.endpoint.begin_drain();
  }

  /// Returns `true` after [`Self::begin_drain`] has been called.
  #[must_use]
  pub fn is_draining(&self) -> bool {
    self.shutdown.hit()
  }

  /// Signals shutdown, aborts active connection tasks, and waits for them to exit.
  pub async fn shutdown(&self) {
    self.shutdown.set();
    self.endpoint.close_now();
    self.core.shutdown().await;
    if let Some(task) = self.run_task.borrow_mut().take() {
      task.abort();
    }
  }

  /// Returns live admission, cancellation, and connection task counters.
  #[must_use]
  pub fn metrics(&self) -> ServerMetrics {
    self.core.metrics()
  }

  fn fatal_err_snapshot(&self) -> Option<RpcErr> {
    self
      .fatal_err
      .borrow()
      .as_ref()
      .map(|err| RpcErr::Transport(err.to_string().into()))
  }

  /// Runs the accept loop until draining or endpoint closure.
  pub async fn serve<H>(&self, handler: H) -> RpcResult<()>
  where
    H: StreamRpcHandler<QuicStream> + Clone + 'static,
  {
    loop {
      if let Some(err) = self.fatal_err_snapshot() {
        return Err(err);
      }
      let conn = match self.endpoint.accept().await {
        Ok(c) => c,
        Err(QuicErr::Draining) => {
          return self.fatal_err_snapshot().map_or(Ok(()), Err);
        }
        Err(e) => {
          return Err(
            self
              .fatal_err_snapshot()
              .unwrap_or_else(|| RpcErr::Transport(e.to_string().into())),
          );
        }
      };
      self.core.spawn_conn(conn, handler.clone());
    }
  }
}

/// Multi-socket per-core `!Send` RPC server backed by an mTLS [`QuicEndpointSet`].
pub struct MtlsRpcSetServer<D: UdpDriver> {
  set: QuicEndpointSet<D>,
  core: RpcServerCore,
}

impl<D: UdpDriver + 'static> MtlsRpcSetServer<D> {
  /// Wraps a multi-socket [`QuicEndpointSet`] with default [`ServerLimits`].
  #[must_use]
  pub fn new(set: QuicEndpointSet<D>) -> Self {
    Self::with_limits(set, ServerLimits::default())
  }

  /// Wraps a multi-socket [`QuicEndpointSet`] with explicit [`ServerLimits`].
  #[must_use]
  pub fn with_limits(set: QuicEndpointSet<D>, limits: ServerLimits) -> Self {
    Self {
      set,
      core: RpcServerCore::new(limits),
    }
  }

  /// Returns all local socket addresses bound by the underlying endpoint set.
  pub fn local_addr_li(&self) -> RpcResult<Vec<SocketAddr>> {
    self
      .set
      .local_addr_li()
      .map_err(|e| RpcErr::Transport(e.to_string().into()))
  }

  /// Signals graceful draining across all sockets in the set.
  pub fn begin_drain(&self) {
    self.set.begin_drain();
  }

  /// Returns `true` when the set is draining.
  #[must_use]
  pub fn is_draining(&self) -> bool {
    self.set.is_draining()
  }

  /// Immediately closes the underlying set and waits for active connection tasks to exit.
  pub async fn shutdown(&self) {
    self.set.close_now();
    self.core.shutdown().await;
  }

  /// Returns live admission, cancellation, and connection task counters.
  #[must_use]
  pub fn metrics(&self) -> ServerMetrics {
    self.core.metrics()
  }

  /// Runs the accept loop across all sockets until draining or closure.
  pub async fn serve<H>(&self, handler: H) -> RpcResult<()>
  where
    H: StreamRpcHandler<QuicStream> + Clone + 'static,
  {
    loop {
      let conn = match self.set.accept().await {
        Ok(c) => c,
        Err(QuicErr::Draining) => return Ok(()),
        Err(e) => {
          self.begin_drain();
          return Err(RpcErr::Transport(e.to_string().into()));
        }
      };
      self.core.spawn_conn(conn, handler.clone());
    }
  }
}
