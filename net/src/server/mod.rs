//! Generic per-core protocol-server driver.
//!
//! [`CoreServer`] owns one [`NetListener`], the shared [`IdleConnPool`], the
//! cancellation inbox and the shutdown gate. A wire protocol implements
//! [`ProtocolServerSpi`] only; acceptance, idle dehydration, inline serving,
//! wheel-driven idle deadlines, lazily armed page reclamation and graceful
//! drain stay here.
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
mod inline;
mod sched;
mod spawn;
mod task;

use core::{cell::Cell, future::Future, mem::take, time::Duration};
use std::rc::Rc;

use anydb_engine_spi::{ProtocolServerSpi, ResumedConn};
use hio::{
  Either, JoinHandle,
  idle::IdleKey,
  select,
  sync::{
    AbortSource, Gate, Semaphore, TryRecvError,
    mpsc::{self, Receiver, Sender},
  },
  time::sleep,
  try_spawn_local_in,
};
use ihash::HashSet;

use self::{
  inline::InlineStep,
  sched::{BACKGROUND_GROUP, OLTP_GROUP, install_default_share},
  task::{CoreEvent, HandshakePermit, SessionCtx, SessionEnd, pinned, run_conn, run_raw},
};
pub use self::{
  inline::{InlineFlush, classify_flush},
  task::CoreStat,
};
use crate::{
  CancelPort, Error, IdleConnPool, IdleResume, IdleSlotHandle, IdleTake, IdleWake, NetListener,
  SessionIdentityTable, Shutdown,
};

/// Upper bound on the shutdown drain, so a stalled session cannot pin the core.
pub(super) const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
/// Per-connection budget for a shutdown diagnostic.
///
/// Diagnostics are dispatched concurrently, so one peer that never reads its
/// final message delays only its own slot instead of serializing the drain.
pub(super) const SHUTDOWN_IDLE_TIMEOUT: Duration = Duration::from_millis(300);
/// Completion bursts served before the idle readiness future gets priority.
const IDLE_FAIR_TURN: u32 = 8;
/// Bounded pause after a transient accept or idle-wait failure.
///
/// A failed accept or readiness poll must not spin the core at 100% CPU; the
/// pause is long enough to avoid a 100 Hz retry loop and still recovers quickly.
const SERVER_RETRY_BACKOFF: Duration = Duration::from_millis(100);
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

/// Lifecycle callbacks a protocol handler observes beside [`CoreServer`].
///
/// The driver calls these from the core loop, never from a lock or a second
/// thread. Connection bookkeeping is mandatory; shutdown diagnostics are
/// optional, so a protocol without a wire-level diagnostic keeps the no-op
/// default instead of declaring empty hooks.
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

/// Cloneable callback that schedules an immediate idle-pool sweep on one core.
#[derive(Clone)]
pub struct IdleSweepWaker {
  /// Latched when an external caller requests an immediate sweep.
  requested: Rc<Cell<bool>>,
  /// Producer half of the reclaim-tick wake signal.
  wake: Sender<()>,
}

impl IdleSweepWaker {
  /// Latches the request and wakes the core loop.
  pub fn wake(&self) {
    self.requested.set(true);
    let _ = self.wake.try_send(());
  }
}

/// Generic per-core server driver over one protocol implementation.
pub struct CoreServer<H: ProtocolServerSpi + 'static, K: CoreHook<H>> {
  /// Protocol implementation shared with every session task.
  handler: Rc<H>,
  /// Lifecycle observer called by the core loop.
  hook: Rc<K>,
  /// Tunables.
  cfg: CoreCfg,
  /// Listener taken by [`Self::run`].
  listener: Option<NetListener>,
  /// Per-core interned authenticated identities shared by every session.
  identity: SessionIdentityTable,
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
  /// Identifiers whose protocol state was not released yet.
  ///
  /// The set is the last-resort reclamation source at the shutdown hard
  /// deadline, when a stuck session task never published its completion.
  live_id_li: HashSet<u64>,
  /// Next connection identifier.
  next_id: u64,
  /// Reusable inline receive buffer.
  rx_buf: Vec<u8>,
  /// Reusable inline transmit buffer.
  tx_buf: Vec<u8>,
  /// Reusable list of parked keys awaiting a batched rearm.
  rearm_buf: Vec<IdleKey>,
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
    let stat = CoreStat::new();
    let (event_tx, event_rx) = mpsc::channel(EVENT_INBOX_CAP);
    let (wake_tx, wake) = mpsc::channel(1);
    let idle = IdleConnPool::new_with_wake(cfg.idle_sweep, cfg.idle_batch, wake_tx.clone())?;
    Ok(Self {
      handler: Rc::new(handler),
      hook: Rc::new(hook),
      cfg,
      listener: Some(listener),
      identity: SessionIdentityTable::new(),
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
      live_id_li: HashSet::default(),
      next_id: 1,
      rx_buf: vec![0_u8; 4096],
      tx_buf: Vec::new(),
      rearm_buf: Vec::new(),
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
    self.stat = stat;
    self
  }

  /// Live connection counters of this core.
  #[inline]
  pub fn stat(&self) -> CoreStat {
    self.stat.clone()
  }

  /// Per-core interned identity table shared by every session.
  #[inline]
  pub fn identity_table(&self) -> &SessionIdentityTable {
    &self.identity
  }

  /// Returns a callback that schedules an immediate idle-pool sweep on this core.
  #[must_use]
  pub fn idle_sweep_waker(&self) -> IdleSweepWaker {
    IdleSweepWaker {
      requested: Rc::clone(&self.sweep_requested),
      wake: self.wake_tx.clone(),
    }
  }

  /// Returns the shared parked-slot handle of this core's idle pool.
  #[must_use]
  pub fn idle_slot_handle(&self) -> IdleSlotHandle<H::Idle> {
    self.idle.slot_handle()
  }

  /// Serves accepted connections until the stop latch fires.
  ///
  /// Consuming the server makes a second `run` impossible at the type level,
  /// so no runtime re-entry check is needed.
  ///
  /// # Errors
  ///
  /// Returns only a listener ownership error; per-connection failures close
  /// that connection and leave the core running.
  pub async fn run(mut self) -> crate::Result<()> {
    let Some(listener) = self.listener.take() else {
      return Err(Error::State("core server is already running"));
    };
    let _ = install_default_share();
    let event_tx = self.event_tx.clone();
    let handshake = Rc::clone(&self.handshake);
    let accept_stop = self.stop.clone();
    let accept_task = try_spawn_local_in(OLTP_GROUP, async move {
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
            // A stop during the backoff must end the accept task immediately
            // instead of waiting out the full pause.
            if let Either::Left(()) = select(accept_stop.wait(), sleep(SERVER_RETRY_BACKOFF)).await
            {
              break;
            }
          }
        }
      }
      // The accept task owns the listener for its whole life, so closing here
      // releases the port before shutdown drain reports completion.
      if let Err(err) = listener.close().await {
        log::debug!("anydb_net: listener close failed: {err:?}");
      }
    })
    .map_err(|_| Error::State("no hio executor on this thread"))?;
    self.accept_task = Some(accept_task);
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
      self.idle.reclaim_tick();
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
        let _ = select(self.stop.wait(), sleep(SERVER_RETRY_BACKOFF)).await;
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
        self.idle.reclaim_tick();
      }
      IdleWake::Ready(cnt) => {
        let mut rearm_li = take(&mut self.rearm_buf);
        rearm_li.clear();
        for idx in 0..cnt {
          let Some(mut event) = self.idle.event_slice(cnt).get(idx).copied() else {
            break;
          };
          // Drain the kernel receive buffer even on `event.hup` (EV_EOF /
          // EPOLLRDHUP): closing an fd with unread tail bytes such as PG
          // `Terminate` forces a TCP RST instead of a clean FIN.
          let prefix = match self.try_inline(event.key, event.hup).await {
            InlineStep::Parked => {
              rearm_li.push(event.key);
              continue;
            }
            InlineStep::Closed => continue,
            InlineStep::Unpark(prefix) => prefix,
          };
          if !prefix.is_empty() {
            event.hup = false;
          }
          let outcome = self.idle.resume_event(event);
          self.apply_resume(outcome, prefix).await;
        }
        self.rearm_parked(&rearm_li).await;
        self.rearm_buf = rearm_li;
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

  /// Closes one parked connection and releases its identifier.
  async fn close_parked(&mut self, key: IdleKey) {
    if let Some(id) = self.idle.close_key(key) {
      self.close_id(id).await;
    }
  }

  /// Releases one connection identifier and notifies the protocol hook.
  ///
  /// The live set makes the release idempotent, so a completion reaped after
  /// the shutdown hard-deadline sweep cannot invoke `conn_closed` twice.
  async fn close_id(&mut self, id: u64) {
    if self.live_id_li.remove(&id) {
      pinned(|| self.hook.conn_closed(id)).await;
    }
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
    let Some(mut port) = self.cancel.take() else {
      return;
    };
    let handler = Rc::clone(&self.handler);
    let stop = self.stop.clone();
    match try_spawn_local_in(BACKGROUND_GROUP, async move {
      loop {
        if stop.hit() {
          break;
        }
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
    }) {
      Ok(handle) => self.cancel_task = Some(handle),
      Err(err) => log::debug!("anydb_net: failed to spawn cancel pump: {err}"),
    }
  }

  /// Publishes the live active and parked connection counts.
  fn publish_stat(&self) {
    self
      .stat
      .publish(self.gate.active_cnt() as u64, self.idle.len() as u64);
  }

  /// Allocates one connection identifier and marks its protocol state live.
  fn alloc_id(&mut self) -> u64 {
    let id = self.next_id;
    self.next_id = self.next_id.wrapping_add(1).max(1);
    self.live_id_li.insert(id);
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
