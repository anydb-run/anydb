//! Generic per-core protocol-server driver.
//!
//! [`CoreServer`] owns one [`NetListener`], the shared [`IdleConnPool`], the
//! cancellation inbox and the shutdown gate. A wire protocol implements
//! [`ProtocolServerSpi`] only; acceptance, idle dehydration, inline serving,
//! 1 Hz sweeps, 1 Hz page reclamation and graceful drain stay here.
//!
//! Every accepted or resumed session runs as its own spawned task, so a hot
//! grace period or a slow query never delays another connection on the same
//! core. Accepts and completions travel through one bounded inbox, and the main
//! loop parks, reaps or aborts each connection.
//!
//! A protocol may additionally implement [`CoreHook`] to observe connection
//! lifecycle events and to deliver a protocol diagnostic when the driver
//! closes parked connections during shutdown.

mod drain;
mod spawn;
mod task;

use core::{cell::Cell, future::Future, mem::take, time::Duration};
use std::{io::ErrorKind, rc::Rc};

use anydb_engine_spi::{
  IdleSessionSpi, IdleTlsMode, InlineOutcome, ProtocolServerSpi, ResumedConn,
};
use hio::{
  Either, JoinHandle,
  idle::IdleKey,
  select, spawn_local,
  sync::{
    AbortSource, Gate, Semaphore, TryRecvError,
    mpsc::{self, Receiver, Sender},
  },
  time::sleep,
};

pub use self::task::CoreStat;
use self::task::{
  CoreEvent, HandshakePermit, SessionCtx, SessionEnd, park_to_resumed, run_conn, run_raw,
};
use crate::{
  CancelPort, Error, IdleConnPool, IdleResume, IdleTake, IdleWake, NetListener, Shutdown,
  stream::ktls_close_raw,
};

/// Upper bound on the shutdown drain, so a stalled session cannot pin the core.
pub(super) const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
/// Completion bursts served before the idle readiness future gets priority.
const IDLE_FAIR_TURN: u32 = 8;
/// Bounded accept/completion inbox of one core.
///
/// A session task awaits a free slot instead of dropping its completion, and the
/// main loop drains the inbox every turn, so the ceiling only bounds a burst
/// that arrived while the driver was reaping or draining.
const EVENT_INBOX_CAP: usize = 4096;

/// Tunables of one generic core server.
#[derive(Debug, Clone, Copy)]
pub struct CoreCfg {
  /// Hot-connection grace period served in place before dehydration.
  pub idle_park_delay: Duration,
  /// Idle time after which the overlay moves to a cold page arena.
  pub deep_idle: Duration,
  /// Coarse idle sweep interval, normally one second.
  pub idle_sweep: Duration,
  /// Connections harvested from one idle readiness wait.
  pub idle_batch: usize,
  /// How long active sessions may finish after shutdown starts before they are
  /// aborted. Zero aborts them as soon as the latch hits.
  pub shutdown_grace: Duration,
}

impl CoreCfg {
  /// Concurrent unauthenticated handshakes one core admits.
  ///
  /// A startup handshake can be held open by a slowloris, so the driver bounds
  /// the tasks that are still negotiating; authenticated sessions do not count
  /// against this ceiling.
  pub const MAX_HANDSHAKE_CNT: usize = 512;
}

impl Default for CoreCfg {
  #[inline]
  fn default() -> Self {
    Self {
      idle_park_delay: Duration::from_millis(100),
      deep_idle: Duration::from_secs(60),
      idle_sweep: Duration::from_secs(1),
      idle_batch: 16,
      shutdown_grace: Duration::ZERO,
    }
  }
}

/// Lifecycle callbacks a protocol handler may observe beside [`CoreServer`].
///
/// The driver calls these from the core loop, never from a lock or a second
/// thread. Defaults do nothing, so a protocol that needs no lifecycle hook
/// plugs in [`NoHook`] and keeps the generic acceptance and idle behavior.
pub trait CoreHook<H: ProtocolServerSpi>: 'static {
  /// Observes a negotiated connection before it starts running.
  fn conn_started(&self, _id: u64, _conn: &mut H::Conn) {}

  /// Releases the protocol state of a connection the driver closed.
  fn conn_closed(&self, _id: u64) -> impl Future<Output = ()> {
    async {}
  }

  /// Reports that shutdown started, before parked connections are drained.
  fn shutdown_started(&self) {}

  /// Delivers the protocol's shutdown diagnostic to one unparked connection.
  fn shutdown_idle(&self, _conn: ResumedConn<H::Idle>) -> impl Future<Output = ()> {
    async {}
  }

  /// Delivers the protocol's idle-timeout diagnostic to one unparked
  /// connection and closes it.
  ///
  /// The executor session is never reopened: the driver calls this exactly
  /// when the parked `idle_session_timeout` deadline elapsed, so the protocol
  /// only has to report the fatal condition on the already-rehydrated session.
  fn idle_timeout(&self, _conn: ResumedConn<H::Idle>) -> impl Future<Output = ()> {
    async {}
  }

  /// Aborts sessions that outlived the shutdown grace period.
  fn shutdown_abort(&self) {}
}

/// Protocol lifecycle hook that ignores every event.
pub struct NoHook;

impl<H: ProtocolServerSpi> CoreHook<H> for NoHook {}

/// How one inline attempt ended.
enum InlineStep {
  /// The request was served and the connection stays parked.
  Parked,
  /// The connection needs the full unpark path; `Vec` carries drained bytes.
  Unpark(Vec<u8>),
  /// The protocol asked to close the parked connection.
  Closed,
}

/// Generic per-core server driver over one protocol implementation.
pub struct CoreServer<H: ProtocolServerSpi + 'static, K: CoreHook<H> = NoHook> {
  /// Protocol implementation shared with every session task.
  handler: Rc<H>,
  /// Lifecycle observer called by the core loop.
  hook: Rc<K>,
  /// Tunables.
  cfg: CoreCfg,
  /// Listener taken by [`Self::run`].
  listener: Option<NetListener>,
  /// Shared three-tier idle pool.
  idle: IdleConnPool<H::Idle>,
  /// In-flight work gate used by graceful shutdown.
  gate: Rc<Gate>,
  /// Cross-core cancel inbox, when the daemon routed one to this core.
  cancel: Option<CancelPort>,
  /// Stop latch.
  stop: Shutdown,
  /// Accepted connections and finished sessions waiting for the main loop.
  event_rx: Receiver<CoreEvent<H::Idle>>,
  /// Producer half kept open for the lifetime of the server, so an empty inbox
  /// never looks closed while accept and session tasks are still spawning.
  event_tx: Sender<CoreEvent<H::Idle>>,
  /// Reclaim-tick wake signal shared with the idle pool.
  wake: Receiver<()>,
  /// Producer half cloned into idle-sweep wakers for immediate abort eviction.
  wake_tx: Sender<()>,
  /// Latched when an external caller requests an immediate idle-pool sweep.
  sweep_requested: Rc<Cell<bool>>,
  /// Abort broadcast every unauthenticated handshake observes at drain entry.
  handshake_abort: AbortSource,
  /// Abort broadcast every live session observes after the grace period.
  shutdown_abort: AbortSource,
  /// Accept task, awaited and reclaimed during shutdown.
  accept_task: Option<JoinHandle<()>>,
  /// Cancel pump task, awaited and reclaimed during shutdown.
  cancel_task: Option<JoinHandle<()>>,
  /// Handshake permits capped at [`CoreCfg::MAX_HANDSHAKE_CNT`].
  handshake: Rc<Semaphore>,
  /// Live connection counters.
  stat: CoreStat,
  /// Next connection identifier.
  next_id: u64,
  /// Reusable inline receive buffer.
  rx_buf: Vec<u8>,
  /// Reusable inline transmit buffer.
  tx_buf: Vec<u8>,
}

impl<H: ProtocolServerSpi + 'static> CoreServer<H> {
  /// Creates a server on the calling core with the default lifecycle hook.
  ///
  /// # Errors
  ///
  /// Returns the idle-pool construction failure.
  pub fn new(
    listener: NetListener,
    handler: H,
    cfg: CoreCfg,
    stop: Shutdown,
  ) -> crate::Result<Self> {
    CoreServer::build(listener, handler, NoHook, cfg, stop)
  }
}

impl<H: ProtocolServerSpi + 'static, K: CoreHook<H>> CoreServer<H, K>
where
  H::Conn: 'static,
  H::Idle: 'static,
{
  /// Creates a server on the calling core with a lifecycle hook.
  ///
  /// # Errors
  ///
  /// Returns the idle-pool construction failure.
  pub fn with_hook(
    listener: NetListener,
    handler: H,
    hook: K,
    cfg: CoreCfg,
    stop: Shutdown,
  ) -> crate::Result<Self> {
    Self::build(listener, handler, hook, cfg, stop)
  }

  /// Builds the driver around one listener and protocol handler.
  fn build(
    listener: NetListener,
    handler: H,
    hook: K,
    cfg: CoreCfg,
    stop: Shutdown,
  ) -> crate::Result<Self> {
    let stat = CoreStat::new();
    let (event_tx, event_rx) = mpsc::channel(EVENT_INBOX_CAP);
    let (wake_tx, wake) = mpsc::channel(1);
    let idle = IdleConnPool::new_with_wake(
      cfg.idle_sweep,
      cfg.idle_batch,
      wake_tx.clone(),
      stat.clone(),
    )?;
    Ok(Self {
      handler: Rc::new(handler),
      hook: Rc::new(hook),
      cfg,
      listener: Some(listener),
      idle,
      gate: Rc::new(Gate::new()),
      cancel: None,
      stop,
      event_rx,
      event_tx,
      wake,
      wake_tx,
      sweep_requested: Rc::new(Cell::new(false)),
      handshake_abort: AbortSource::new(),
      shutdown_abort: AbortSource::new(),
      accept_task: None,
      cancel_task: None,
      handshake: Rc::new(Semaphore::new(CoreCfg::MAX_HANDSHAKE_CNT)),
      stat,
      next_id: 1,
      rx_buf: vec![0_u8; 4096],
      tx_buf: Vec::new(),
    })
  }

  /// Routes one cross-core cancel inbox into this server.
  #[must_use]
  pub fn with_cancel(mut self, port: CancelPort) -> Self {
    self.cancel = Some(port);
    self
  }

  /// Publishes the live counters into a caller-owned [`CoreStat`].
  ///
  /// A launcher that hands the same cells to a metrics reader before the server
  /// starts observes every later update through its earlier clone.
  #[must_use]
  pub fn with_stat(mut self, stat: CoreStat) -> Self {
    self.idle.set_stat(stat.clone());
    self.stat = stat;
    self
  }

  /// Live connection counters of this core.
  #[inline]
  pub fn stat(&self) -> CoreStat {
    self.stat.clone()
  }

  /// Returns a callback that schedules an immediate idle-pool sweep on this core.
  #[must_use]
  pub fn idle_sweep_waker(&self) -> Rc<dyn Fn()> {
    let flag = Rc::clone(&self.sweep_requested);
    let tx = self.wake_tx.clone();
    Rc::new(move || {
      flag.set(true);
      let _ = tx.try_send(());
    })
  }

  /// Serves accepted connections until the stop latch fires.
  ///
  /// # Errors
  ///
  /// Returns only a listener ownership error; per-connection failures close
  /// that connection and leave the core running.
  pub async fn run(&mut self) -> crate::Result<()> {
    let Some(listener) = self.listener.take() else {
      return Err(Error::State("core server is already running"));
    };
    let event_tx = self.event_tx.clone();
    let handshake = Rc::clone(&self.handshake);
    let accept_stop = self.stop.clone();
    self.accept_task = Some(spawn_local(async move {
      loop {
        if accept_stop.hit() {
          break;
        }
        // Bound the unauthenticated handshakes at the accept boundary, so a
        // slowloris stalls the kernel backlog instead of spawning one task per
        // connection. Every path below returns the permit unless a transport
        // was accepted.
        let acquired = select(accept_stop.wait(), handshake.acquire(1)).await;
        let permit = match acquired {
          Either::Left(()) => break,
          Either::Right(Ok(permit)) => permit,
          Either::Right(Err(err)) => {
            log::debug!("anydb_net: handshake admission failed: {err:?}");
            break;
          }
        };
        let outcome = select(accept_stop.wait(), listener.accept_raw()).await;
        match outcome {
          Either::Left(()) => break,
          Either::Right(Ok(raw)) => {
            let permit = HandshakePermit::new(Rc::clone(&handshake), permit);
            let event = CoreEvent::Incoming((raw, permit));
            match select(accept_stop.wait(), event_tx.send(event)).await {
              Either::Left(()) => break,
              Either::Right(Ok(())) => {}
              // The driver dropped its receiver or stopped; both close the
              // accepted transport instead of leaving it queued.
              Either::Right(Err(_)) => break,
            }
          }
          Either::Right(Err(err)) => {
            // A failed accept must return its admission before backing off, so
            // a transient error never pins handshake capacity.
            drop(permit);
            // A bad peer must not take the listener down for the whole core.
            log::debug!("anydb_net: accept failed: {err:?}");
            sleep(Duration::from_millis(10)).await;
          }
        }
      }
      // The accept task owns the listener for its whole life, so closing here
      // releases the port before shutdown drain reports completion.
      let _ = listener.close().await;
    }));
    self.start_cancel_pump();

    let mut idle_turn = 0_u32;
    loop {
      self.reap_event().await;
      if self.stop.hit() {
        break;
      }
      // Publishing after the spawn makes a session that is still handshaking
      // or running visible to the metrics reader before the loop parks.
      self.publish_stat();
      let _ = self.idle.reclaim_tick();
      // An elapsed sweep deadline wins over any accept or completion burst, so
      // the timeout scan keeps its cadence under sustained load.
      if self.idle.take_sweep_due() || self.sweep_requested.replace(false) {
        self.drive_idle(Ok(IdleWake::Sweep)).await;
        idle_turn = 0;
        continue;
      }
      let stop = self.stop.clone();
      if self.idle.is_empty() {
        match select(stop.wait(), select(self.event_rx.recv(), self.wake.recv())).await {
          Either::Left(()) => break,
          Either::Right(Either::Left(Some(event))) => {
            self.handle_event(event).await;
            idle_turn = 0;
          }
          // The server owns one sender, so the inbox cannot close meanwhile.
          Either::Right(Either::Left(None)) | Either::Right(Either::Right(None)) => break,
          Either::Right(Either::Right(Some(()))) => idle_turn = 0,
        }
        continue;
      }
      let idle_fut = self.idle.next_event();
      // A sustained accept/completion stream re-arms the inbox immediately; on
      // every fair turn the idle future is polled first so parked readiness and
      // the sweep timer cannot starve behind it.
      if idle_turn >= IDLE_FAIR_TURN {
        idle_turn = 0;
        match select(
          stop.wait(),
          select(idle_fut, select(self.event_rx.recv(), self.wake.recv())),
        )
        .await
        {
          Either::Left(()) => break,
          Either::Right(Either::Left(wake)) => self.drive_idle(wake).await,
          Either::Right(Either::Right(Either::Left(Some(event)))) => {
            self.handle_event(event).await;
          }
          Either::Right(Either::Right(Either::Left(None)))
          | Either::Right(Either::Right(Either::Right(None))) => break,
          Either::Right(Either::Right(Either::Right(Some(())))) => {}
        }
      } else {
        match select(
          stop.wait(),
          select(self.event_rx.recv(), select(self.wake.recv(), idle_fut)),
        )
        .await
        {
          Either::Left(()) => break,
          Either::Right(Either::Left(Some(event))) => {
            self.handle_event(event).await;
            idle_turn = idle_turn.saturating_add(1);
          }
          Either::Right(Either::Left(None)) | Either::Right(Either::Right(Either::Left(None))) => {
            break;
          }
          Either::Right(Either::Right(Either::Left(Some(())))) => {
            idle_turn = idle_turn.saturating_add(1);
          }
          Either::Right(Either::Right(Either::Right(wake))) => {
            idle_turn = 0;
            self.drive_idle(wake).await;
          }
        }
      }
    }
    self.shutdown_drain().await;
    Ok(())
  }

  /// Applies one idle wait result.
  async fn drive_idle(&mut self, wake: crate::Result<IdleWake>) {
    match wake {
      Ok(wake) => {
        self.handle_wake(wake).await;
        self.publish_stat();
      }
      Err(err) => {
        // A persistent driver failure must not spin the core at 100% CPU.
        log::debug!("anydb_net: idle wait failed: {err:?}");
        sleep(Duration::from_millis(10)).await;
      }
    }
  }

  /// Handles one idle readiness batch or coarse sweep.
  async fn handle_wake(&mut self, wake: IdleWake) {
    match wake {
      IdleWake::Sweep => {
        let outcome = self.idle.sweep();
        for expired in outcome.expired_li {
          self.spawn_idle_timeout(expired).await;
        }
        for resumed in outcome.resumed_li {
          self.spawn_resume(resumed).await;
        }
        for lost_id in outcome.lost_id_li {
          log::debug!("anydb_net: idle slot {lost_id} was lost");
          self.close_id(lost_id).await;
        }
        if let Some(err) = outcome.first_err {
          log::debug!("anydb_net: idle sweep failed: {err:?}");
        }
        let _ = self.idle.reclaim_tick();
      }
      IdleWake::Ready(cnt) => {
        for idx in 0..cnt {
          let Some(mut event) = self.idle.event_slice(cnt).get(idx).copied() else {
            break;
          };
          // Drain the kernel receive buffer even on `event.hup` (EV_EOF /
          // EPOLLRDHUP): closing an fd with unread tail bytes such as PG
          // `Terminate` forces a TCP RST instead of a clean FIN.
          let prefix = match self.try_inline(event.key, event.hup).await {
            InlineStep::Parked | InlineStep::Closed => continue,
            InlineStep::Unpark(prefix) => prefix,
          };
          if !prefix.is_empty() {
            event.hup = false;
          }
          let outcome = self.idle.resume_event(event);
          self.apply_resume(outcome, prefix).await;
        }
      }
    }
  }

  /// Applies every accept or completion event already queued for this core.
  async fn reap_event(&mut self) {
    loop {
      match self.event_rx.try_recv() {
        Ok(event) => self.handle_event(event).await,
        Err(TryRecvError::Empty) => break,
        // The server owns one sender, so this only happens while it is being
        // torn down; the caller observes the stop latch next.
        Err(TryRecvError::Closed) => break,
      }
    }
  }

  /// Applies one accept or completion event.
  async fn handle_event(&mut self, event: CoreEvent<H::Idle>) {
    match event {
      CoreEvent::Incoming((raw, permit)) => {
        let id = self.alloc_id();
        let shutdown = self.shutdown_abort.token();
        let handshake = self.handshake_abort.token();
        self.spawn_raw(raw, permit, id, shutdown, handshake).await;
      }
      CoreEvent::Done(end) => self.handle_done(end).await,
    }
  }

  /// Applies one session completion.
  async fn handle_done(&mut self, end: SessionEnd<H::Idle>) {
    match end {
      SessionEnd::Parked(id, park) => self.park_session(id, *park).await,
      SessionEnd::Closed(id) => self.close_id(id).await,
    }
  }

  /// Serves one short request in place on a parked connection.
  ///
  /// A fallback to unpark carries every byte already drained by the attempt,
  /// so the resumed connection sees the complete request prefix. Both scratch
  /// buffers are taken and restored, so a steady stream of inline requests
  /// performs no heap work.
  async fn try_inline(&mut self, key: IdleKey, hup: bool) -> InlineStep {
    let Some(mode) = self.idle.slot(key).map(|slot| slot.tls.mode()) else {
      return InlineStep::Unpark(Vec::new());
    };
    // Userspace TLS owns the ciphertext window: a raw socket read would consume
    // record bytes that the restored `TlsStream` can never decrypt again.
    if mode == IdleTlsMode::UserTls {
      return InlineStep::Unpark(Vec::new());
    }
    let mut rx = take(&mut self.rx_buf);
    if rx.is_empty() {
      rx.resize(4096, 0);
    }
    let mut tx = take(&mut self.tx_buf);
    tx.clear();
    let handler = Rc::clone(&self.handler);
    let deep_idle = self.cfg.deep_idle;
    let step = match self.idle.try_recv(key, &mut rx) {
      // A spurious readiness must not unpark: re-arm the one-shot watch and
      // leave the connection parked. A failed rearm loses the only readable
      // notification of an EPOLLONESHOT slot, so the connection must close
      // instead of becoming a zombie. On EOF with nothing buffered, close at
      // once so we do not spin rearming a half-closed socket.
      Err(Error::Io(err)) if err.kind() == ErrorKind::WouldBlock => {
        if hup {
          self.close_parked(key).await;
          InlineStep::Closed
        } else {
          match self.idle.rearm(key) {
            Ok(()) => InlineStep::Parked,
            Err(err) => {
              log::debug!("anydb_net: idle rearm failed: {err:?}");
              self.close_parked(key).await;
              InlineStep::Closed
            }
          }
        }
      }
      // A clean end of stream closes the parked connection without rehydration.
      Ok(0) => {
        self.close_parked(key).await;
        InlineStep::Closed
      }
      Err(Error::Io(err)) if ktls_close_raw(err.raw_os_error()) => {
        // kTLS reports `close_notify` through the error queue as EIO.
        self.close_parked(key).await;
        InlineStep::Closed
      }
      Err(_) => InlineStep::Unpark(Vec::new()),
      Ok(cnt) => {
        let outcome = match self.idle.slot_mut(key) {
          Some(slot) => handler.try_inline_idle(&mut slot.session, &rx[..cnt], &mut tx),
          None => InlineOutcome::Unpark,
        };
        match outcome {
          InlineOutcome::Handled { consumed } => {
            let mut off = 0;
            while off < tx.len() {
              match self.idle.try_send(key, &tx[off..]) {
                Ok(0) | Err(_) => break,
                Ok(written) => off += written,
              }
            }
            if off < tx.len() {
              // A partial response cannot be replayed by the resumed session,
              // so close instead of leaving the peer with a truncated frame.
              self.close_parked(key).await;
              InlineStep::Closed
            } else {
              let now_ms = self.idle.now_ms();
              let idle_timeout_ms = self
                .idle
                .slot(key)
                .map_or(0, |slot| slot.session.idle_timeout_ms());
              let deep_delay_ms = if deep_idle.is_zero() {
                0
              } else {
                u64::try_from(deep_idle.as_millis()).unwrap_or(u64::MAX)
              };
              if let Some(slot) = self.idle.slot_mut(key) {
                slot.rearm_deadline(now_ms, idle_timeout_ms, deep_delay_ms);
              }
              if consumed >= cnt {
                match self.idle.rearm(key) {
                  Ok(()) => InlineStep::Parked,
                  Err(err) => {
                    log::debug!("anydb_net: idle rearm failed: {err:?}");
                    self.close_parked(key).await;
                    InlineStep::Closed
                  }
                }
              } else {
                // A pipelined tail needs the full path; no redundant rearm
                // precedes the unpark, which already removes the watch.
                InlineStep::Unpark(rx[consumed..cnt].to_vec())
              }
            }
          }
          InlineOutcome::Unpark => InlineStep::Unpark(rx[..cnt].to_vec()),
          InlineOutcome::Close => {
            self.close_parked(key).await;
            InlineStep::Closed
          }
        }
      }
    };
    self.rx_buf = rx;
    self.tx_buf = tx;
    step
  }

  /// Closes one parked connection and releases its identifier.
  async fn close_parked(&mut self, key: IdleKey) {
    if let Some(id) = self.idle.close_key(key) {
      self.close_id(id).await;
    }
  }

  /// Releases one connection identifier and notifies the protocol hook.
  async fn close_id(&mut self, id: u64) {
    self.hook.conn_closed(id).await;
  }

  /// Applies one unpark result.
  async fn apply_resume(&mut self, outcome: IdleResume<H::Idle>, prefix: Vec<u8>) {
    if let Some(lost_id) = outcome.lost_id {
      log::debug!("anydb_net: idle connection {lost_id} was lost");
      self.close_id(lost_id).await;
    }
    match outcome.take {
      Some(IdleTake::Resumed(mut resumed)) => {
        resumed.rx_prefix = prefix;
        self.spawn_resume(*resumed).await;
      }
      Some(IdleTake::Closed(id)) => {
        log::debug!("anydb_net: idle connection {id} hung up");
        self.close_id(id).await;
      }
      None => {}
    }
    if let Some(err) = outcome.err {
      log::debug!("anydb_net: idle unpark failed: {err:?}");
    }
  }

  /// Spawns the task that consumes cross-core cancel requests until shutdown.
  fn start_cancel_pump(&mut self) {
    let Some(port) = self.cancel.take() else {
      return;
    };
    let handler = Rc::clone(&self.handler);
    let stop = self.stop.clone();
    self.cancel_task = Some(spawn_local(async move {
      loop {
        if stop.hit() {
          break;
        }
        match select(stop.wait(), port.recv()).await {
          Either::Left(()) => break,
          Either::Right(Some(req)) => {
            let _ = handler.handle_cancel(u64::from(req.pid), req.secret_slice());
          }
          Either::Right(None) => break,
        }
      }
    }));
  }

  /// Publishes the live active and parked connection counts.
  fn publish_stat(&self) {
    let active = u64::try_from(self.gate.active_cnt()).unwrap_or(u64::MAX);
    let idle = u64::try_from(self.idle.len()).unwrap_or(u64::MAX);
    self.stat.publish(active, idle);
  }

  /// Allocates one connection identifier.
  fn alloc_id(&mut self) -> u64 {
    let id = self.next_id;
    self.next_id = self.next_id.wrapping_add(1).max(1);
    id
  }
}

impl<H: ProtocolServerSpi + 'static, K: CoreHook<H>> Drop for CoreServer<H, K> {
  fn drop(&mut self) {
    // A server destroyed before `run` finished must not leave its driver tasks
    // detached on the runtime, nor keep live sessions waiting for an abort that
    // will never arrive.
    if let Some(task) = self.accept_task.take() {
      task.cancel();
    }
    if let Some(task) = self.cancel_task.take() {
      task.cancel();
    }
    self.handshake_abort.abort();
    self.shutdown_abort.abort();
  }
}
