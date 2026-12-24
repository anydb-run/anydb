//! Generic per-core server driver backed by [`hio_conn::CoreServer`].

use core::{cell::Cell, future::Future, marker::PhantomData, time::Duration};
use std::{io::Error as StdIoError, rc::Rc};

use anydb_spi_net::{
  HandshakeOutcome, IdleSessionSpi, IdleTls as SpiIdleTls, NetErr,
  ProtocolServerSpi as SpiProtocolServer, RawConn as SpiRawConn, RunOutcome as SpiRunOutcome,
  SpiResumedConn,
};
use anydb_spi_type::{DeadlineMs, TenantId};
use hio::{
  Either, IoError, JoinHandle, PlatDriver, rt::tuning::SchedGroup, select, tcp::TcpStream,
  time::timeout, tls::TlsState, try_spawn_local_in, uds::UnixStream,
};
use hio_conn::{
  CoreCfg, CoreHook as HioCoreHook, CoreServer as HioCoreServer, CoreStat, Error as HioError,
  HandshakeOutcome as HioHandshakeOutcome, IdleSweepWaker, IdleTls as HioIdleTls,
  InlineOutcome as HioInlineOutcome, ProtocolServer as HioProtocolServer, RawConn as HioRawConn,
  Result as HioResult, ResumedConn as HioResumedConn, RunOutcome as HioRunOutcome,
};
use hio_sync::AbortToken;

use crate::{
  cancel::CancelPort,
  error::Error,
  identity::SessionIdentityTable,
  idle::{IdleSlotHandle, from_hio_resumed, table::IdleSessionBridge},
  listener::NetListener,
  shutdown::Shutdown,
  stream::IdleTls,
};

/// Background scheduling group aligned with `hio_conn` (`id = 1`, share `250`).
const BACKGROUND_GROUP: SchedGroup = match SchedGroup::from_raw(1) {
  Some(group) => group,
  None => SchedGroup::DEFAULT,
};

/// Accepted raw transport before any protocol negotiation or TLS upgrade.
pub type RawConn = SpiRawConn<TcpStream, UnixStream>;

/// Request to park one dehydrated connection into the shared idle pool.
pub struct IdleParkReq<S> {
  /// Plain TCP transport below TLS.
  pub io: TcpStream,
  /// Parked TLS mode and optional userspace state.
  pub tls: IdleTls,
  /// Abort broadcast observed while parked.
  pub abort: AbortToken,
  /// Protocol session state implementing [`IdleSessionSpi`].
  pub session: S,
  /// Relative idle timeout in milliseconds (`0` = fallback to [`IdleSessionSpi::idle_timeout_ms`]).
  pub idle_timeout_ms: u64,
  /// Relative delay in milliseconds before the overlay moves to Tier 2A (`0` = disabled).
  pub deep_delay_ms: u64,
  /// Optional tenant owning this parked connection.
  pub tenant_id: Option<TenantId>,
  /// Optional precomputed expiry deadline in milliseconds (`hio_exec::try_now_ms()` domain).
  pub deadline_ms: Option<DeadlineMs>,
}

/// Unparked and rehydrated connection returned from the shared idle pool.
pub struct ResumedConn<S> {
  /// Caller-assigned connection identifier.
  pub id: u64,
  /// Plain TCP transport below TLS.
  pub io: TcpStream,
  /// Parked TLS mode and optional userspace state.
  pub tls: IdleTls,
  /// Abort broadcast observed while parked.
  pub abort: AbortToken,
  /// Bytes already drained by an inline attempt that fell back to unpark.
  pub rx_prefix: Vec<u8>,
  /// Rehydrated protocol session state.
  pub session: S,
}

/// Static adapter converting between [`anydb_spi_net::IdleTls`] and [`hio_conn::IdleTls`].
pub trait UserTlsBridge: Sized {
  /// Converts SPI userspace TLS state into `hio_conn`'s parked representation.
  fn into_hio_tls(tls: SpiIdleTls<Self>) -> HioIdleTls;

  /// Converts `hio_conn`'s parked TLS state into the SPI representation.
  fn from_hio_tls(tls: HioIdleTls) -> SpiIdleTls<Self>;
}

impl UserTlsBridge for Box<TlsState> {
  #[inline]
  fn into_hio_tls(tls: SpiIdleTls<Self>) -> HioIdleTls {
    match tls {
      SpiIdleTls::Plain => HioIdleTls::Plain,
      SpiIdleTls::Ktls => HioIdleTls::Ktls,
      SpiIdleTls::UserTls(state) => HioIdleTls::UserTls(state),
    }
  }

  #[inline]
  fn from_hio_tls(tls: HioIdleTls) -> SpiIdleTls<Self> {
    match tls {
      HioIdleTls::Plain => SpiIdleTls::Plain,
      HioIdleTls::Ktls => SpiIdleTls::Ktls,
      HioIdleTls::UserTls(state) => SpiIdleTls::UserTls(state),
    }
  }
}

impl UserTlsBridge for () {
  #[inline]
  fn into_hio_tls(tls: SpiIdleTls<Self>) -> HioIdleTls {
    match tls {
      SpiIdleTls::Plain => HioIdleTls::Plain,
      SpiIdleTls::Ktls => HioIdleTls::Ktls,
      SpiIdleTls::UserTls(()) => HioIdleTls::Plain,
    }
  }

  #[inline]
  fn from_hio_tls(tls: HioIdleTls) -> SpiIdleTls<Self> {
    match tls {
      HioIdleTls::Plain => SpiIdleTls::Plain,
      HioIdleTls::Ktls => SpiIdleTls::Ktls,
      HioIdleTls::UserTls(_) => SpiIdleTls::UserTls(()),
    }
  }
}

/// Lifecycle callbacks a protocol handler observes beside [`CoreServer`].
pub trait CoreHook<H: SpiProtocolServer>: 'static {
  /// Admits a newly accepted connection before its handshake runs.
  ///
  /// # Errors
  ///
  /// Rejects the connection when the hook refuses admission.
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

  /// Delivers the protocol's idle-timeout diagnostic to one unparked
  /// connection and closes it.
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
    NetErr::Io(msg) => HioError::Io(IoError::from(StdIoError::other(msg.into_string()))),
    NetErr::Tls(msg) | NetErr::Protocol(msg) | NetErr::Internal(msg) => HioError::Protocol(msg),
    other => HioError::Protocol(other.to_string().into()),
  }
}

/// Adapts a public [`anydb_spi_net::ProtocolServerSpi`] to [`hio_conn::ProtocolServer`].
struct ProtocolServerBridge<H> {
  /// Inner SPI protocol handler shared with the per-core cancel consumer.
  handler: Rc<H>,
  /// Shared dirty flag set whenever a parked session carries cancel metadata.
  pid_dirty: Rc<Cell<bool>>,
}

impl<H> HioProtocolServer<PlatDriver> for ProtocolServerBridge<H>
where
  H: SpiProtocolServer,
  H::TcpStream: From<TcpStream> + Into<TcpStream>,
  H::UdsStream: From<UnixStream> + Into<UnixStream>,
  H::UserTls: UserTlsBridge,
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
    let outcome = self
      .handler
      .handshake(raw, abort)
      .await
      .map_err(net_err_to_hio)?;
    Ok(match outcome {
      HandshakeOutcome::Conn(conn) => HioHandshakeOutcome::Conn(conn),
      HandshakeOutcome::Cancel => HioHandshakeOutcome::Cancel,
    })
  }

  async fn run_active(
    &self,
    conn: Self::Conn,
    abort: AbortToken,
    idle_park_delay: Duration,
  ) -> HioRunOutcome<PlatDriver, Self::Idle> {
    match self.handler.run_active(conn, abort, idle_park_delay).await {
      SpiRunOutcome::Closed => HioRunOutcome::Closed,
      SpiRunOutcome::Idle(req) => {
        let req = *req;
        if req.session.idle_meta().is_some() {
          self.pid_dirty.set(true);
        }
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
      tls: H::UserTls::from_hio_tls(idle.tls),
      abort: idle.abort,
      rx_prefix: idle.rx_prefix,
      session: idle.session.0,
    };
    self
      .handler
      .resume(spi_idle, abort)
      .await
      .map_err(net_err_to_hio)
  }

  #[inline]
  fn try_inline_idle(
    &self,
    slot: &mut Self::Idle,
    rx_buf: &[u8],
    tx_buf: &mut Vec<u8>,
  ) -> HioInlineOutcome {
    match self.handler.try_inline_idle(&mut slot.0, rx_buf, tx_buf) {
      anydb_spi_net::InlineOutcome::Handled { consumed } => {
        HioInlineOutcome::Handled { consumed }
      }
      anydb_spi_net::InlineOutcome::Unpark => HioInlineOutcome::Unpark,
      anydb_spi_net::InlineOutcome::Close => HioInlineOutcome::Close,
    }
  }

  #[inline]
  fn handle_cancel(&self, id: u64, secret: &[u8]) -> bool {
    self.handler.handle_cancel(id, secret)
  }
}

/// Adapts an AnyDB [`CoreHook`] to [`hio_conn::CoreHook`].
struct CoreHookBridge<H, K> {
  /// Inner AnyDB lifecycle observer.
  hook: K,
  /// Handler type marker.
  _handler: PhantomData<fn() -> H>,
}

impl<H, K> HioCoreHook<PlatDriver, ProtocolServerBridge<H>> for CoreHookBridge<H, K>
where
  H: SpiProtocolServer + 'static,
  H::TcpStream: From<TcpStream> + Into<TcpStream>,
  H::UdsStream: From<UnixStream> + Into<UnixStream>,
  H::UserTls: UserTlsBridge,
  K: CoreHook<H>,
{
  type Lease = ();

  #[inline]
  fn conn_accept(&self, id: u64) -> HioResult<Self::Lease> {
    self.hook.conn_accept(id).map_err(HioError::from)
  }

  #[inline]
  fn conn_started(&self, id: u64, conn: &mut H::Conn) {
    self.hook.conn_started(id, conn);
  }

  #[inline]
  fn conn_resumed(&self, id: u64, conn: &mut H::Conn) {
    self.hook.conn_resumed(id, conn);
  }

  #[inline]
  fn conn_closed(&self, id: u64) -> impl Future<Output = ()> {
    self.hook.conn_closed(id)
  }

  #[inline]
  fn shutdown_started(&self) {
    self.hook.shutdown_started();
  }

  #[inline]
  fn shutdown_idle(
    &self,
    conn: HioResumedConn<PlatDriver, IdleSessionBridge<H::Session>>,
  ) -> impl Future<Output = ()> {
    self.hook.shutdown_idle(from_hio_resumed(conn))
  }

  #[inline]
  fn idle_timeout(
    &self,
    conn: HioResumedConn<PlatDriver, IdleSessionBridge<H::Session>>,
  ) -> impl Future<Output = ()> {
    self.hook.idle_timeout(from_hio_resumed(conn))
  }

  #[inline]
  fn shutdown_abort(&self) {
    self.hook.shutdown_abort();
  }
}

/// Guard ensuring the cancel consumer task stops if [`CoreServer::run`] returns or drops early.
struct CancelTaskGuard(Option<JoinHandle<()>>);

impl Drop for CancelTaskGuard {
  fn drop(&mut self) {
    if let Some(task) = self.0.take() {
      task.cancel();
    }
  }
}

/// Shared per-core driver state independent of hook bridge kind.
struct CoreServerInner<H, B>
where
  H: SpiProtocolServer + 'static,
  H::TcpStream: From<TcpStream> + Into<TcpStream>,
  H::UdsStream: From<UnixStream> + Into<UnixStream>,
  H::UserTls: UserTlsBridge,
  B: HioCoreHook<PlatDriver, ProtocolServerBridge<H>>,
{
  /// Underlying `hio_conn` core server.
  inner: HioCoreServer<PlatDriver, ProtocolServerBridge<H>, B>,
  /// Shared protocol handler also driven directly by the bounded cancel consumer.
  handler: Rc<H>,
  /// Per-core interned authenticated identities shared by every session.
  identity: SessionIdentityTable,
  /// Shutdown latch shared with the bounded cancel consumer task.
  stop: Shutdown,
  /// Optional bounded cross-core cancel receiver consumed directly by this core.
  cancel_port: Option<CancelPort>,
  /// Shared dirty flag indicating parked slots with cancel metadata may need sync.
  pid_dirty: Rc<Cell<bool>>,
}

impl<H, B> CoreServerInner<H, B>
where
  H: SpiProtocolServer + 'static,
  H::TcpStream: From<TcpStream> + Into<TcpStream>,
  H::UdsStream: From<UnixStream> + Into<UnixStream>,
  H::UserTls: UserTlsBridge,
  B: HioCoreHook<PlatDriver, ProtocolServerBridge<H>>,
  H::Conn: 'static,
  H::Session: 'static,
{
  fn build(
    listener: NetListener,
    handler: H,
    hook: B,
    cfg: CoreCfg,
    stop: Shutdown,
  ) -> crate::Result<Self> {
    let pid_dirty = Rc::new(Cell::new(false));
    let handler = Rc::new(handler);
    let bridge_handler = ProtocolServerBridge {
      handler: Rc::clone(&handler),
      pid_dirty: Rc::clone(&pid_dirty),
    };
    let inner = HioCoreServer::build(
      listener.into_inner(),
      bridge_handler,
      hook,
      cfg,
      stop.inner().clone(),
    )?;
    Ok(Self {
      inner,
      handler,
      identity: SessionIdentityTable::new(),
      stop,
      cancel_port: None,
      pid_dirty,
    })
  }

  fn with_cancel(mut self, port: CancelPort) -> Self {
    self.cancel_port = Some(port);
    self
  }

  fn with_stat(mut self, stat: CoreStat) -> Self {
    self.inner = self.inner.with_stat(stat);
    self
  }

  fn stat(&self) -> CoreStat {
    self.inner.stat()
  }

  fn identity_table(&self) -> &SessionIdentityTable {
    &self.identity
  }

  fn idle_sweep_waker(&self) -> IdleSweepWaker {
    self.inner.idle_sweep_waker()
  }

  fn idle_slot_handle(&self) -> IdleSlotHandle<H::Session> {
    IdleSlotHandle::from_hio(self.inner.idle_slot_handle(), Rc::clone(&self.pid_dirty))
  }

  async fn run(mut self) -> crate::Result<()> {
    let cancel_task = if let Some(mut port) = self.cancel_port.take() {
      let handler = Rc::clone(&self.handler);
      let stop = self.stop.clone();
      let task = try_spawn_local_in(BACKGROUND_GROUP, async move {
        loop {
          if stop.hit() {
            break;
          }
          match select(stop.wait(), port.recv()).await {
            Either::Left(()) => break,
            Either::Right(Some(req)) => {
              if !handler.handle_cancel(u64::from(req.pid), req.secret_slice()) {
                log::debug!("anydb_net: cancel request for pid {} was not matched", req.pid);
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
      let _ = timeout(Duration::from_millis(500), &mut task).await;
      if !task.is_finished() {
        task.cancel();
      }
    }
    Ok(run_res?)
  }
}

/// Generic per-core server driver over one [`anydb_spi_net::ProtocolServerSpi`] implementation.
pub struct CoreServer<H, K>
where
  H: SpiProtocolServer + 'static,
  H::TcpStream: From<TcpStream> + Into<TcpStream>,
  H::UdsStream: From<UnixStream> + Into<UnixStream>,
  H::UserTls: UserTlsBridge,
  K: CoreHook<H>,
{
  /// Shared server core.
  core: CoreServerInner<H, CoreHookBridge<H, K>>,
}

impl<H, K> CoreServer<H, K>
where
  H: SpiProtocolServer + 'static,
  H::TcpStream: From<TcpStream> + Into<TcpStream>,
  H::UdsStream: From<UnixStream> + Into<UnixStream>,
  H::UserTls: UserTlsBridge,
  K: CoreHook<H>,
  H::Conn: 'static,
  H::Session: 'static,
{
  /// Builds the driver around one listener, protocol handler and lifecycle hook.
  ///
  /// # Errors
  ///
  /// Returns the idle-pool construction failure.
  pub fn build(
    listener: NetListener,
    handler: H,
    hook: K,
    cfg: CoreCfg,
    stop: Shutdown,
  ) -> crate::Result<Self> {
    let bridge_hook = CoreHookBridge {
      hook,
      _handler: PhantomData,
    };
    Ok(Self {
      core: CoreServerInner::build(listener, handler, bridge_hook, cfg, stop)?,
    })
  }

  /// Routes one bounded cross-core cancel inbox directly into this server.
  #[must_use]
  pub fn with_cancel(mut self, port: CancelPort) -> Self {
    self.core = self.core.with_cancel(port);
    self
  }

  /// Publishes the live counters into a caller-owned [`CoreStat`].
  #[inline]
  #[must_use]
  pub fn with_stat(mut self, stat: CoreStat) -> Self {
    self.core = self.core.with_stat(stat);
    self
  }

  /// Live connection counters of this core.
  #[inline]
  #[must_use]
  pub fn stat(&self) -> CoreStat {
    self.core.stat()
  }

  /// Per-core interned identity table shared by every session.
  #[inline]
  #[must_use]
  pub fn identity_table(&self) -> &SessionIdentityTable {
    self.core.identity_table()
  }

  /// Returns a callback that schedules an immediate idle-pool sweep on this core.
  #[inline]
  #[must_use]
  pub fn idle_sweep_waker(&self) -> IdleSweepWaker {
    self.core.idle_sweep_waker()
  }

  /// Returns the shared parked-slot handle of this core's idle pool.
  #[inline]
  #[must_use]
  pub fn idle_slot_handle(&self) -> IdleSlotHandle<H::Session> {
    self.core.idle_slot_handle()
  }

  /// Serves accepted connections until the stop latch fires.
  ///
  /// # Errors
  ///
  /// Returns a listener ownership or cancel consumer spawn error; per-connection
  /// failures close that connection and leave the core running.
  pub async fn run(self) -> crate::Result<()> {
    self.core.run().await
  }
}
