//! Generic per-core server driver backed by [`hio_conn::CoreServer`].

use core::{cell::Cell, future::Future, marker::PhantomData, time::Duration};
use std::rc::Rc;

use anydb_base::Error as BaseError;
use anydb_spi_net::{
  CoreHook as SpiCoreHook, HandshakeOutcome, IdleSessionSpi, InlineOutcome, RawConn as SpiRawConn,
};
use hio::{
  Either, JoinHandle, PlatDriver,
  mesh::{InboxTx, inbox_channel},
  select, spawn_local, tcp::TcpStream, uds::UnixStream,
};
use hio_conn::{
  CancelMsg, CoreCfg, CoreHook as HioCoreHook, CoreServer as HioCoreServer, CoreStat,
  Error as HioError, HandshakeOutcome as HioHandshakeOutcome, IdleSweepWaker,
  InlineOutcome as HioInlineOutcome, ProtocolServer as HioProtocolServer, RawConn as HioRawConn,
  Result as HioResult, ResumedConn as HioResumedConn, RunOutcome as HioRunOutcome,
};
use hio_sync::AbortToken;

use crate::{
  cancel::CancelPort,
  error::Error,
  identity::SessionIdentityTable,
  idle::{IdleSlotHandle, from_hio_resumed, table::IdleSessionBridge, to_hio_park_req},
  listener::NetListener,
  shutdown::Shutdown,
  stream::IdleTls,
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
  /// Relative delay in milliseconds before the overlay moves to Tier 2A (`0` = disabled).
  pub deep_delay_ms: u64,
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

/// Result of one active session run.
pub enum RunOutcome<I> {
  /// The session reached a clean boundary; the driver parks the connection.
  Idle(Box<IdleParkReq<I>>),
  /// The session closed; the driver releases its connection identifier.
  Closed,
}

/// Static-dispatch server contract implemented once per wire protocol.
pub trait ProtocolServerSpi {
  /// Negotiated, protocol-typed connection of one active session.
  type Conn;
  /// Protocol session state kept while the socket rests in the idle pool.
  type Idle: IdleSessionSpi;

  /// Negotiates one accepted transport into a session or a cancel frame.
  fn handshake(
    &self,
    raw: RawConn,
    abort: AbortToken,
  ) -> impl Future<Output = Result<HandshakeOutcome<Self::Conn>, BaseError>>;

  /// Runs one active session until it parks or closes.
  fn run_active(
    &self,
    conn: Self::Conn,
    abort: AbortToken,
    idle_park_delay: Duration,
  ) -> impl Future<Output = RunOutcome<Self::Idle>>;

  /// Reattaches a rehydrated idle session to a runnable protocol connection.
  fn resume(
    &self,
    idle: ResumedConn<Self::Idle>,
    abort: AbortToken,
  ) -> impl Future<Output = Result<Self::Conn, BaseError>>;

  /// Serves one short request directly on a parked connection.
  fn try_inline_idle(
    &self,
    _slot: &mut Self::Idle,
    _rx_buf: &[u8],
    _tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    InlineOutcome::Unpark
  }

  /// Forwards one cross-core cancel request consumed from the core inbox.
  fn handle_cancel(&self, _id: u64, _secret: &[u8]) -> bool {
    false
  }
}

/// Lifecycle callbacks a protocol handler observes beside [`CoreServer`].
pub trait CoreHook<H: ProtocolServerSpi>: 'static {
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
  fn shutdown_idle(&self, _conn: ResumedConn<H::Idle>) -> impl Future<Output = ()> {
    async {}
  }

  /// Delivers the protocol's idle-timeout diagnostic to one unparked
  /// connection and closes it.
  fn idle_timeout(&self, _conn: ResumedConn<H::Idle>) -> impl Future<Output = ()> {
    async {}
  }

  /// Aborts sessions that outlived the shutdown grace period.
  fn shutdown_abort(&self) {}
}

/// Adapts an AnyDB [`ProtocolServerSpi`] to [`hio_conn::ProtocolServer`].
struct ProtocolServerBridge<H> {
  /// Inner AnyDB protocol handler.
  handler: H,
  /// Shared dirty flag set whenever a parked session carries cancel metadata.
  pid_dirty: Rc<Cell<bool>>,
}

impl<H: ProtocolServerSpi> HioProtocolServer<PlatDriver> for ProtocolServerBridge<H> {
  type Conn = H::Conn;
  type Idle = IdleSessionBridge<H::Idle>;

  async fn handshake(
    &self,
    raw: HioRawConn<PlatDriver>,
    abort: AbortToken,
  ) -> HioResult<HioHandshakeOutcome<Self::Conn>> {
    let raw = match raw {
      HioRawConn::Tcp(stream, peer) => RawConn::Tcp(stream, peer),
      HioRawConn::Uds(stream) => RawConn::Uds(stream),
    };
    let outcome = self
      .handler
      .handshake(raw, abort)
      .await
      .map_err(Error::from_base)?;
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
      RunOutcome::Closed => HioRunOutcome::Closed,
      RunOutcome::Idle(req) => {
        if req.session.idle_meta().is_some() {
          self.pid_dirty.set(true);
        }
        HioRunOutcome::Idle(Box::new(to_hio_park_req(*req)))
      }
    }
  }

  async fn resume(
    &self,
    idle: HioResumedConn<PlatDriver, Self::Idle>,
    abort: AbortToken,
  ) -> HioResult<Self::Conn> {
    self
      .handler
      .resume(from_hio_resumed(idle), abort)
      .await
      .map_err(|err| Error::from_base(err).into())
  }

  #[inline]
  fn try_inline_idle(
    &self,
    slot: &mut Self::Idle,
    rx_buf: &[u8],
    tx_buf: &mut Vec<u8>,
  ) -> HioInlineOutcome {
    match self.handler.try_inline_idle(&mut slot.0, rx_buf, tx_buf) {
      InlineOutcome::Handled { consumed } => HioInlineOutcome::Handled { consumed },
      InlineOutcome::Unpark => HioInlineOutcome::Unpark,
      InlineOutcome::Close => HioInlineOutcome::Close,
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

impl<H: ProtocolServerSpi + 'static, K: CoreHook<H>>
  HioCoreHook<PlatDriver, ProtocolServerBridge<H>> for CoreHookBridge<H, K>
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
    conn: HioResumedConn<PlatDriver, IdleSessionBridge<H::Idle>>,
  ) -> impl Future<Output = ()> {
    self.hook.shutdown_idle(from_hio_resumed(conn))
  }

  #[inline]
  fn idle_timeout(
    &self,
    conn: HioResumedConn<PlatDriver, IdleSessionBridge<H::Idle>>,
  ) -> impl Future<Output = ()> {
    self.hook.idle_timeout(from_hio_resumed(conn))
  }

  #[inline]
  fn shutdown_abort(&self) {
    self.hook.shutdown_abort();
  }
}

/// Adapts an [`anydb_spi_net::CoreHook`] directly to [`hio_conn::CoreHook`] with RAII lease ownership.
struct SpiHookBridge<H, K> {
  /// Inner SPI lifecycle observer.
  hook: K,
  /// Bound core shard identifier.
  core_id: usize,
  /// Handler type marker.
  _handler: PhantomData<fn() -> H>,
}

impl<H: ProtocolServerSpi + 'static, K: SpiCoreHook + 'static>
  HioCoreHook<PlatDriver, ProtocolServerBridge<H>> for SpiHookBridge<H, K>
{
  type Lease = K::Lease;

  #[inline]
  fn conn_accept(&self, id: u64) -> HioResult<Self::Lease> {
    self
      .hook
      .on_conn_accept(self.core_id, id)
      .map_err(|err| HioError::Protocol(err.to_string().into()))
  }

  #[inline]
  fn conn_started(&self, _id: u64, _conn: &mut H::Conn) {}

  #[inline]
  fn conn_resumed(&self, id: u64, _conn: &mut H::Conn) {
    self.hook.on_conn_resume(self.core_id, id);
  }

  #[inline]
  fn conn_closed(&self, id: u64) -> impl Future<Output = ()> {
    self.hook.on_conn_close(self.core_id, id);
    async {}
  }

  #[inline]
  fn shutdown_started(&self) {
    self.hook.on_drain_start(self.core_id);
  }
}

/// Guard ensuring the cancel relay task stops if [`CoreServer::run`] returns or drops early.
struct CancelTaskGuard(Option<JoinHandle<()>>);

impl Drop for CancelTaskGuard {
  fn drop(&mut self) {
    if let Some(task) = self.0.take() {
      task.cancel();
    }
  }
}

/// Shared per-core driver state independent of hook bridge kind.
struct CoreServerInner<H: ProtocolServerSpi + 'static, B: HioCoreHook<PlatDriver, ProtocolServerBridge<H>>>
{
  /// Underlying `hio_conn` core server.
  inner: HioCoreServer<PlatDriver, ProtocolServerBridge<H>, B>,
  /// Per-core interned authenticated identities shared by every session.
  identity: SessionIdentityTable,
  /// Shutdown latch shared with the cancel relay task.
  stop: Shutdown,
  /// Optional cross-core cancel port relayed into `inner`'s inbox on run.
  cancel_relay: Option<(CancelPort, InboxTx<CancelMsg>)>,
  /// Shared dirty flag indicating parked slots with cancel metadata may need sync.
  pid_dirty: Rc<Cell<bool>>,
}

impl<H, B> CoreServerInner<H, B>
where
  H: ProtocolServerSpi + 'static,
  B: HioCoreHook<PlatDriver, ProtocolServerBridge<H>>,
  H::Conn: 'static,
  H::Idle: 'static,
{
  fn build(
    listener: NetListener,
    handler: H,
    hook: B,
    cfg: CoreCfg,
    stop: Shutdown,
  ) -> crate::Result<Self> {
    let pid_dirty = Rc::new(Cell::new(false));
    let bridge_handler = ProtocolServerBridge {
      handler,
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
      identity: SessionIdentityTable::new(),
      stop,
      cancel_relay: None,
      pid_dirty,
    })
  }

  fn with_cancel(mut self, port: CancelPort) -> Self {
    let (tx, rx) = inbox_channel();
    self.inner = self.inner.with_cancel(rx);
    self.cancel_relay = Some((port, tx));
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

  fn idle_slot_handle(&self) -> IdleSlotHandle<H::Idle> {
    IdleSlotHandle::from_hio(self.inner.idle_slot_handle(), Rc::clone(&self.pid_dirty))
  }

  async fn run(mut self) -> crate::Result<()> {
    let _cancel_guard = CancelTaskGuard(self.cancel_relay.take().map(|(mut port, tx)| {
      let stop = self.stop.clone();
      spawn_local(async move {
        loop {
          if stop.hit() {
            break;
          }
          match select(stop.wait(), port.recv()).await {
            Either::Left(()) => break,
            Either::Right(Some(req)) => {
              let msg = CancelMsg {
                id: u64::from(req.pid),
                secret: Box::from(req.secret_slice()),
              };
              if tx.send(msg).is_err() {
                break;
              }
            }
            Either::Right(None) => break,
          }
        }
      })
    }));
    Ok(self.inner.run().await?)
  }
}

/// Generic per-core server driver over one protocol implementation.
pub struct CoreServer<H: ProtocolServerSpi + 'static, K: CoreHook<H>> {
  /// Shared server core.
  core: CoreServerInner<H, CoreHookBridge<H, K>>,
}

impl<H: ProtocolServerSpi + 'static, K: CoreHook<H>> CoreServer<H, K>
where
  H::Conn: 'static,
  H::Idle: 'static,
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

  /// Routes one cross-core cancel inbox into this server.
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
  pub fn idle_slot_handle(&self) -> IdleSlotHandle<H::Idle> {
    self.core.idle_slot_handle()
  }

  /// Serves accepted connections until the stop latch fires.
  ///
  /// # Errors
  ///
  /// Returns only a listener ownership error; per-connection failures close
  /// that connection and leave the core running.
  pub async fn run(self) -> crate::Result<()> {
    self.core.run().await
  }
}

/// Generic per-core server driver backed directly by an [`anydb_spi_net::CoreHook`].
pub struct SpiCoreServer<H: ProtocolServerSpi + 'static, K: SpiCoreHook + 'static> {
  /// Shared server core.
  core: CoreServerInner<H, SpiHookBridge<H, K>>,
}

impl<H: ProtocolServerSpi + 'static, K: SpiCoreHook + 'static> SpiCoreServer<H, K>
where
  H::Conn: 'static,
  H::Idle: 'static,
{
  /// Builds the driver around one core id, listener, protocol handler, and SPI lifecycle hook.
  ///
  /// # Errors
  ///
  /// Returns the idle-pool construction failure.
  pub fn build(
    core_id: usize,
    listener: NetListener,
    handler: H,
    hook: K,
    cfg: CoreCfg,
    stop: Shutdown,
  ) -> crate::Result<Self> {
    hook.on_core_enter(core_id);
    let bridge_hook = SpiHookBridge {
      hook,
      core_id,
      _handler: PhantomData,
    };
    Ok(Self {
      core: CoreServerInner::build(listener, handler, bridge_hook, cfg, stop)?,
    })
  }

  /// Routes one cross-core cancel inbox into this server.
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

  /// Returns a callback that schedules an immediate idle-pool sweep on this core.
  #[inline]
  #[must_use]
  pub fn idle_sweep_waker(&self) -> IdleSweepWaker {
    self.core.idle_sweep_waker()
  }

  /// Serves accepted connections until the stop latch fires.
  ///
  /// # Errors
  ///
  /// Returns only a listener ownership error; per-connection failures close
  /// that connection and leave the core running.
  pub async fn run(self) -> crate::Result<()> {
    self.core.run().await
  }
}
