//! Generic per-core server driver backed by `hio_conn::CoreServer`.

use core::{convert::Infallible, future::Future, marker::PhantomData, time::Duration};
use std::rc::Rc;

use anydb_spi_net::{
  HandshakeOutcome, IdleParkReq as SpiIdleParkReq, IdleTls as SpiIdleTls, InlineOutcome, NetErr,
  ProtocolServerSpi as SpiProtocolServer, RawConn as SpiRawConn,
  ResumedConn as SpiResumedConnGeneric, RunOutcome as SpiRunOutcome, SpiResumedConn,
};
use anydb_spi_type::{DeadlineMs, TenantId};
use hio_conn::{
  CoreCfg, CoreHook as HioCoreHook, CoreServer as HioCoreServer, CoreStat, Error as HioError,
  HandshakeOutcome as HioHandshakeOutcome, IdleSweepWaker, IdleTls as HioIdleTls,
  InlineOutcome as HioInlineOutcome, ProtocolServer as HioProtocolServer, RawConn as HioRawConn,
  Result as HioResult, ResumedConn as HioResumedConn, RunOutcome as HioRunOutcome, Shutdown,
};
use hio_exec::{Either, JoinHandle, SchedGroup, select, timeout, try_spawn_local_in};
use hio_sync::AbortToken;
use hio_tls::TlsState;
use hio_trait::IoError;

use crate::{
  Error, PlatDriver, TcpStream, UnixStream,
  cancel::CancelPort,
  idle::{IdleSlotHandle, from_hio_resumed, table::IdleSessionBridge},
  listener::NetListener,
  stream::{from_hio_tls, into_hio_tls},
};

const BACKGROUND_GROUP: SchedGroup = match SchedGroup::from_raw(1) {
  Some(group) => group,
  None => SchedGroup::DEFAULT,
};

/// Accepted raw transport before any protocol negotiation or TLS upgrade.
pub type RawConn = HioRawConn<PlatDriver>;

/// Request to park one dehydrated connection into the shared idle pool.
pub type IdleParkReq<S> = SpiIdleParkReq<TcpStream, S, Box<TlsState>>;

/// Unparked and rehydrated connection returned from the shared idle pool.
pub type ResumedConn<S> = SpiResumedConnGeneric<TcpStream, S, Box<TlsState>>;

/// Internal adapter converting between SPI userspace TLS state and `hio_conn::IdleTls`.
/// Converts between protocol-specific idle TLS payloads and `hio_conn::IdleTls`.
pub trait SpiTlsConv: Sized {
  /// Encodes a protocol handler's idle TLS payload into `hio_conn::IdleTls`.
  fn into_hio_tls(tls: SpiIdleTls<Self>) -> HioIdleTls;
  /// Decodes `hio_conn::IdleTls` into a protocol handler's idle TLS payload, rejecting mismatched userspace TLS state.
  fn from_hio_tls(tls: HioIdleTls) -> HioResult<SpiIdleTls<Self>>;
}

impl SpiTlsConv for Box<TlsState> {
  #[inline]
  fn into_hio_tls(tls: SpiIdleTls<Self>) -> HioIdleTls {
    into_hio_tls(tls)
  }

  #[inline]
  fn from_hio_tls(tls: HioIdleTls) -> HioResult<SpiIdleTls<Self>> {
    Ok(from_hio_tls(tls))
  }
}

impl SpiTlsConv for Infallible {
  #[inline]
  fn into_hio_tls(tls: SpiIdleTls<Self>) -> HioIdleTls {
    match tls {
      SpiIdleTls::Plain => HioIdleTls::Plain,
      SpiIdleTls::Ktls => HioIdleTls::Ktls,
      SpiIdleTls::UserTls(never) => match never {},
    }
  }

  #[inline]
  fn from_hio_tls(tls: HioIdleTls) -> HioResult<SpiIdleTls<Self>> {
    match tls {
      HioIdleTls::Plain => Ok(SpiIdleTls::Plain),
      HioIdleTls::Ktls => Ok(SpiIdleTls::Ktls),
      HioIdleTls::UserTls(_) => Err(HioError::Protocol(
        "unexpected userspace TLS state for non-TLS protocol".into(),
      )),
    }
  }
}

/// Lifecycle callbacks a protocol handler observes beside [`CoreServer`].
pub trait CoreHook<H: SpiProtocolServer>: 'static {
  /// Admits a newly accepted connection before its handshake runs.
  fn conn_accept(&self, _id: u64) -> crate::Result<()> {
    Ok(())
  }

  /// Observes a negotiated connection before it starts running.
  fn conn_started(&self, id: u64, conn: &mut H::Conn);

  /// Observes an unparked connection before it resumes running.
  fn conn_resumed(&self, _id: u64, _conn: &mut H::Conn) {}

  /// Releases the protocol state of a connection the driver closed.
  fn conn_closed(&self, id: u64) -> impl Future<Output = ()>;

  /// Reports that shutdown started, before parked connections are drained.
  fn shutdown_started(&self) {}

  /// Delivers the protocol's shutdown diagnostic to one unparked connection.
  fn shutdown_idle(&self, _conn: ResumedConn<H::Session>) -> impl Future<Output = ()> {
    async {}
  }

  /// Delivers the protocol's idle-timeout diagnostic to one unparked connection and closes it.
  fn idle_timeout(&self, _conn: ResumedConn<H::Session>) -> impl Future<Output = ()> {
    async {}
  }

  /// Aborts sessions that outlived the shutdown grace period.
  fn shutdown_abort(&self) {}
}

fn net_err_to_hio(err: NetErr) -> HioError {
  match err {
    NetErr::Closed => HioError::UnexpectedEof,
    NetErr::Aborted => HioError::Cancelled,
    NetErr::TimedOut => HioError::IdleTimeout,
    NetErr::Io(err) => HioError::Io(IoError::from(err)),
    NetErr::Tls(msg) | NetErr::Protocol(msg) | NetErr::Internal(msg) => HioError::Protocol(msg),
  }
}

struct ProtocolServerBridge<H>(Rc<H>);

impl<H> HioProtocolServer<PlatDriver> for ProtocolServerBridge<H>
where
  H: SpiProtocolServer,
  H::TcpStream: From<TcpStream> + Into<TcpStream>,
  H::UdsStream: From<UnixStream> + Into<UnixStream>,
  H::UserTls: SpiTlsConv,
{
  type Conn = H::Conn;
  type Idle = IdleSessionBridge<H::Session>;

  async fn handshake(
    &self,
    raw: HioRawConn<PlatDriver>,
    abort: AbortToken,
  ) -> HioResult<HioHandshakeOutcome<Self::Conn>> {
    let raw = match raw {
      HioRawConn::Tcp(stream, peer) => SpiRawConn::Tcp(stream.into(), peer),
      HioRawConn::Uds(stream) => SpiRawConn::Uds(stream.into()),
    };
    match self.0.handshake(raw, abort).await.map_err(net_err_to_hio)? {
      HandshakeOutcome::Conn(conn) => Ok(HioHandshakeOutcome::Conn(conn)),
      HandshakeOutcome::Cancel => Ok(HioHandshakeOutcome::Cancel),
    }
  }

  async fn run_active(
    &self,
    conn: Self::Conn,
    abort: AbortToken,
    idle_park_delay: Duration,
  ) -> HioRunOutcome<PlatDriver, Self::Idle> {
    match self.0.run_active(conn, abort, idle_park_delay).await {
      SpiRunOutcome::Closed => HioRunOutcome::Closed,
      SpiRunOutcome::Idle(req) => {
        let req = *req;
        HioRunOutcome::Idle(Box::new(hio_conn::IdleParkReq {
          io: req.io.into(),
          tls: H::UserTls::into_hio_tls(req.tls),
          abort: req.abort,
          session: IdleSessionBridge(req.session),
          idle_timeout_ms: req.idle_timeout_ms,
          deep_delay_ms: req.deep_delay_ms,
          tenant_id: req.tenant_id.map(TenantId::nonzero),
          deadline_ms: req.deadline_ms.map(DeadlineMs::get),
        }))
      }
    }
  }

  async fn resume(
    &self,
    idle: HioResumedConn<PlatDriver, Self::Idle>,
    abort: AbortToken,
  ) -> HioResult<Self::Conn> {
    let spi_idle = SpiResumedConn::<H> {
      id: idle.id,
      io: idle.io.into(),
      tls: H::UserTls::from_hio_tls(idle.tls)?,
      abort: idle.abort,
      rx_prefix: idle.rx_prefix,
      session: idle.session.0,
    };
    self.0.resume(spi_idle, abort).await.map_err(net_err_to_hio)
  }

  #[inline]
  fn try_inline_idle(
    &self,
    slot: &mut Self::Idle,
    rx_buf: &[u8],
    tx_buf: &mut Vec<u8>,
  ) -> HioInlineOutcome {
    match self.0.try_inline_idle(&mut slot.0, rx_buf, tx_buf) {
      InlineOutcome::Handled { consumed } => HioInlineOutcome::Handled { consumed },
      InlineOutcome::Unpark => HioInlineOutcome::Unpark,
      InlineOutcome::Close => HioInlineOutcome::Close,
    }
  }

  #[inline]
  fn handle_cancel(&self, id: u64, secret: &[u8]) -> bool {
    self.0.handle_cancel(id, secret)
  }
}

struct CoreHookBridge<H, K>(K, PhantomData<fn() -> H>);

impl<H, K> HioCoreHook<PlatDriver, ProtocolServerBridge<H>> for CoreHookBridge<H, K>
where
  H: SpiProtocolServer + 'static,
  H::TcpStream: From<TcpStream> + Into<TcpStream>,
  H::UdsStream: From<UnixStream> + Into<UnixStream>,
  H::UserTls: SpiTlsConv,
  K: CoreHook<H>,
{
  type Lease = ();

  #[inline]
  fn conn_accept(&self, id: u64) -> HioResult<Self::Lease> {
    self.0.conn_accept(id)
  }
  #[inline]
  fn conn_started(&self, id: u64, conn: &mut H::Conn) {
    self.0.conn_started(id, conn);
  }
  #[inline]
  fn conn_resumed(&self, id: u64, conn: &mut H::Conn) {
    self.0.conn_resumed(id, conn);
  }
  #[inline]
  fn conn_closed(&self, id: u64) -> impl Future<Output = ()> {
    self.0.conn_closed(id)
  }
  #[inline]
  fn shutdown_started(&self) {
    self.0.shutdown_started();
  }
  #[inline]
  fn shutdown_idle(
    &self,
    conn: HioResumedConn<PlatDriver, IdleSessionBridge<H::Session>>,
  ) -> impl Future<Output = ()> {
    self.0.shutdown_idle(from_hio_resumed(conn))
  }
  #[inline]
  fn idle_timeout(
    &self,
    conn: HioResumedConn<PlatDriver, IdleSessionBridge<H::Session>>,
  ) -> impl Future<Output = ()> {
    self.0.idle_timeout(from_hio_resumed(conn))
  }
  #[inline]
  fn shutdown_abort(&self) {
    self.0.shutdown_abort();
  }
}

struct CancelTaskGuard(Option<JoinHandle<()>>);

impl Drop for CancelTaskGuard {
  fn drop(&mut self) {
    if let Some(task) = self.0.take() {
      task.cancel();
    }
  }
}

type InnerCoreServer<H, K> =
  HioCoreServer<PlatDriver, ProtocolServerBridge<H>, CoreHookBridge<H, K>>;

/// Generic per-core server driver over one [`anydb_spi_net::ProtocolServerSpi`] implementation.
pub struct CoreServer<H, K>
where
  H: SpiProtocolServer + 'static,
  H::TcpStream: From<TcpStream> + Into<TcpStream>,
  H::UdsStream: From<UnixStream> + Into<UnixStream>,
  H::UserTls: SpiTlsConv,
  K: CoreHook<H>,
{
  inner: InnerCoreServer<H, K>,
  handler: Rc<H>,
  stop: Shutdown,
  cancel_port: Option<CancelPort>,
  slots: IdleSlotHandle<H::Session>,
}

impl<H, K> CoreServer<H, K>
where
  H: SpiProtocolServer + 'static,
  H::TcpStream: From<TcpStream> + Into<TcpStream>,
  H::UdsStream: From<UnixStream> + Into<UnixStream>,
  H::UserTls: SpiTlsConv,
  K: CoreHook<H>,
  H::Conn: 'static,
  H::Session: 'static,
{
  /// Builds the driver around one listener, protocol handler and lifecycle hook.
  pub fn build(
    listener: NetListener,
    handler: H,
    hook: K,
    cfg: CoreCfg,
    stop: Shutdown,
  ) -> crate::Result<Self> {
    let handler = Rc::new(handler);
    let inner = HioCoreServer::build(
      listener.into_inner(),
      ProtocolServerBridge(Rc::clone(&handler)),
      CoreHookBridge(hook, PhantomData),
      cfg,
      stop.clone(),
    )?;
    let slots = IdleSlotHandle::from_hio(inner.idle_slot_handle());
    Ok(Self {
      inner,
      handler,
      stop,
      cancel_port: None,
      slots,
    })
  }

  /// Routes one bounded cross-core cancel inbox directly into this server.
  #[must_use]
  pub fn with_cancel(mut self, port: CancelPort) -> Self {
    self.cancel_port = Some(port);
    self
  }

  /// Publishes the live counters into a caller-owned [`CoreStat`].
  #[inline]
  #[must_use]
  pub fn with_stat(mut self, stat: CoreStat) -> Self {
    self.inner = self.inner.with_stat(stat);
    self
  }

  /// Live connection counters of this core.
  #[inline]
  #[must_use]
  pub fn stat(&self) -> CoreStat {
    self.inner.stat()
  }

  /// Returns a callback that schedules an immediate idle-pool sweep on this core.
  #[inline]
  #[must_use]
  pub fn idle_sweep_waker(&self) -> IdleSweepWaker {
    self.inner.idle_sweep_waker()
  }

  /// Returns the shared parked-slot handle of this core's idle pool.
  #[inline]
  #[must_use]
  pub fn idle_slot_handle(&self) -> IdleSlotHandle<H::Session> {
    self.slots.clone()
  }

  /// Serves accepted connections until the stop latch fires.
  pub async fn run(mut self) -> crate::Result<()> {
    let cancel_task = if let Some(mut port) = self.cancel_port.take() {
      let handler = Rc::clone(&self.handler);
      let stop = self.stop.clone();
      let task = try_spawn_local_in(BACKGROUND_GROUP, async move {
        while !stop.hit() {
          match select(stop.wait(), port.recv()).await {
            Either::Left(()) => break,
            Either::Right(Some(req)) => {
              if !handler.handle_cancel(u64::from(req.pid), req.secret_slice()) {
                log::debug!(
                  "anydb_net: cancel request for pid {} was not matched",
                  req.pid
                );
              }
            }
            Either::Right(None) => break,
          }
        }
      })
      .map_err(|_| Error::State("no hio executor on this thread"))?;
      Some(task)
    } else {
      None
    };
    let mut cancel_guard = CancelTaskGuard(cancel_task);
    let run_res = self.inner.run().await;
    if let Some(mut task) = cancel_guard.0.take() {
      if !self.stop.hit() {
        task.cancel();
      }
      let _ = timeout(Duration::from_millis(500), &mut task).await; // reason: best-effort bounded cancel task shutdown
      if !task.is_finished() {
        task.cancel();
      }
    }
    run_res
  }
}
