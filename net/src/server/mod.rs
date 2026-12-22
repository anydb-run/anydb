//! Generic per-core server driver backed by [`hio_conn::CoreServer`].

use core::{cell::Cell, future::Future, marker::PhantomData, time::Duration};
use std::rc::Rc;

use anydb_engine_spi::{
  HandshakeOutcome, IdleSessionSpi, InlineOutcome, ProtocolServerSpi, RawConn, ResumedConn,
  RunOutcome,
};
use hio::{
  Either, JoinHandle, PlatDriver,
  mesh::{InboxTx, inbox_channel},
  select, spawn_local,
};
use hio_conn::{
  CancelMsg, CoreCfg, CoreHook as HioCoreHook, CoreServer as HioCoreServer, CoreStat,
  HandshakeOutcome as HioHandshakeOutcome, IdleSweepWaker, InlineOutcome as HioInlineOutcome,
  ProtocolServer as HioProtocolServer, RawConn as HioRawConn, Result as HioResult,
  ResumedConn as HioResumedConn, RunOutcome as HioRunOutcome,
};
use hio_sync::AbortToken;

use crate::{
  cancel::CancelPort,
  error::Error,
  identity::SessionIdentityTable,
  idle::{IdleSlotHandle, from_hio_resumed, table::IdleSessionBridge, to_hio_park_req},
  listener::NetListener,
  shutdown::Shutdown,
};

/// Lifecycle callbacks a protocol handler observes beside [`CoreServer`].
pub trait CoreHook<H: ProtocolServerSpi>: 'static {
  /// Observes a negotiated connection before it starts running.
  fn conn_started(&self, id: u64, conn: &mut H::Conn);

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
  #[inline]
  fn conn_started(&self, id: u64, conn: &mut H::Conn) {
    self.hook.conn_started(id, conn);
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

/// Guard ensuring the cancel relay task stops if [`CoreServer::run`] returns or drops early.
struct CancelTaskGuard(Option<JoinHandle<()>>);

impl Drop for CancelTaskGuard {
  fn drop(&mut self) {
    if let Some(task) = self.0.take() {
      task.cancel();
    }
  }
}

type ServerDriver<H, K> = HioCoreServer<PlatDriver, ProtocolServerBridge<H>, CoreHookBridge<H, K>>;

/// Generic per-core server driver over one protocol implementation.
pub struct CoreServer<H: ProtocolServerSpi + 'static, K: CoreHook<H>> {
  /// Underlying `hio_conn` core server.
  inner: ServerDriver<H, K>,
  /// Per-core interned authenticated identities shared by every session.
  identity: SessionIdentityTable,
  /// Shutdown latch shared with the cancel relay task.
  stop: Shutdown,
  /// Optional cross-core cancel port relayed into `inner`'s inbox on [`Self::run`].
  cancel_relay: Option<(CancelPort, InboxTx<CancelMsg>)>,
  /// Shared dirty flag indicating parked slots with cancel metadata may need sync.
  pid_dirty: Rc<Cell<bool>>,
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
    let pid_dirty = Rc::new(Cell::new(false));
    let bridge_handler = ProtocolServerBridge {
      handler,
      pid_dirty: Rc::clone(&pid_dirty),
    };
    let bridge_hook = CoreHookBridge {
      hook,
      _handler: PhantomData,
    };
    let inner = HioCoreServer::build(
      listener.into_inner(),
      bridge_handler,
      bridge_hook,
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

  /// Routes one cross-core cancel inbox into this server.
  #[must_use]
  pub fn with_cancel(mut self, port: CancelPort) -> Self {
    let (tx, rx) = inbox_channel();
    self.inner = self.inner.with_cancel(rx);
    self.cancel_relay = Some((port, tx));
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

  /// Per-core interned identity table shared by every session.
  #[inline]
  #[must_use]
  pub fn identity_table(&self) -> &SessionIdentityTable {
    &self.identity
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
  pub fn idle_slot_handle(&self) -> IdleSlotHandle<H::Idle> {
    IdleSlotHandle::from_hio(self.inner.idle_slot_handle(), Rc::clone(&self.pid_dirty))
  }

  /// Serves accepted connections until the stop latch fires.
  ///
  /// # Errors
  ///
  /// Returns only a listener ownership error; per-connection failures close
  /// that connection and leave the core running.
  pub async fn run(mut self) -> crate::Result<()> {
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
