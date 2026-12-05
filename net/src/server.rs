//! Generic per-core protocol-server driver.
//!
//! [`CoreServer`] owns one [`NetListener`], the shared [`IdleConnPool`], the
//! cancellation inbox and the shutdown gate. A wire protocol implements
//! [`ProtocolServerSpi`] only; acceptance, idle dehydration, inline serving,
//! 1 Hz sweeps, 1 Hz page reclamation and graceful drain stay here.
//!
//! Every accepted or resumed session runs as its own spawned task, so a hot
//! grace period or a slow query never delays another connection on the same
//! core. A session reports back through a shared completion queue and the main
//! loop parks, reaps or aborts it.
//!
//! A protocol may additionally implement [`CoreHook`] to observe connection
//! lifecycle events and to deliver a protocol diagnostic when the driver
//! closes parked connections during shutdown.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  mem::take,
  time::Duration,
};
use std::{collections::VecDeque, io::ErrorKind, rc::Rc, time::Instant};

use anydb_engine_spi::{
  HandshakeOutcome, IdleParkReq, IdleSessionSpi, IdleTlsMode, InlineOutcome, ProtocolServerSpi,
  RawConn, ResumedConn, RunOutcome,
};
use hio::{
  Either, JoinHandle,
  idle::{IdleEvent, IdleKey},
  select, spawn_local,
  sync::{AbortSource, AbortToken, Gate, Notify},
  time::{sleep, timeout},
};

use crate::{
  CancelPort, Error, IdleConnPool, IdleResume, IdleTake, IdleWake, NetListener, Shutdown,
  stream::ktls_close_raw,
};

/// Upper bound on the shutdown drain, so a stalled session cannot pin the core.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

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

  /// Aborts sessions that outlived the shutdown grace period.
  fn shutdown_abort(&self) {}
}

/// Protocol lifecycle hook that ignores every event.
pub struct NoHook;

impl<H: ProtocolServerSpi> CoreHook<H> for NoHook {}

/// Live connection counts of one core.
///
/// Counters are plain [`Cell`] words mutated by the owning core, so a metrics
/// reader on the same reactor observes them without a lock or an atomic.
#[derive(Debug, Clone, Default)]
pub struct CoreStat {
  /// Sessions currently running.
  active: Rc<Cell<u64>>,
  /// Connections parked in the idle pool.
  idle: Rc<Cell<u64>>,
}

impl CoreStat {
  /// Creates a zeroed counter pair.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Publishes one observation pair.
  fn publish(&self, active: u64, idle: u64) {
    self.active.set(active);
    self.idle.set(idle);
  }

  /// Sessions currently running.
  #[inline]
  pub fn active(&self) -> u64 {
    self.active.get()
  }

  /// Connections parked in the idle pool.
  #[inline]
  pub fn idle(&self) -> u64 {
    self.idle.get()
  }
}

/// How one inline attempt ended.
enum InlineStep {
  /// The request was served and the connection stays parked.
  Parked,
  /// The connection needs the full unpark path; `Vec` carries drained bytes.
  Unpark(Vec<u8>),
  /// The protocol asked to close the parked connection.
  Closed,
}

/// Completion pushed by one spawned session task.
enum SessionEnd<I> {
  /// The session dehydrated; the main loop parks its transport.
  Parked(Box<IdleParkReq<I>>),
  /// The session closed and released its connection identifier.
  Closed(u64),
}

/// Shared completion queue every session task publishes into.
type DoneQueue<I> = Rc<RefCell<VecDeque<SessionEnd<I>>>>;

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
  /// Wake-up for accepted connections and finished sessions.
  notify: Rc<Notify>,
  /// Accepted connections waiting to be negotiated.
  incoming: Rc<RefCell<VecDeque<RawConn>>>,
  /// Sessions that parked or closed and await main-loop bookkeeping.
  done: DoneQueue<H::Idle>,
  /// Single abort broadcast every live session observes during shutdown.
  shutdown_abort: AbortSource,
  /// Accept task, awaited and reclaimed during shutdown.
  accept_task: Option<JoinHandle<()>>,
  /// Cancel pump task, awaited and reclaimed during shutdown.
  cancel_task: Option<JoinHandle<()>>,
  /// Reusable readiness buffer for the idle pool.
  event_li: Vec<IdleEvent>,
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
    let notify = Rc::new(Notify::new());
    let idle = IdleConnPool::new_with_notify(cfg.idle_sweep, cfg.idle_batch, Rc::clone(&notify))?;
    Ok(Self {
      handler: Rc::new(handler),
      hook: Rc::new(hook),
      cfg,
      listener: Some(listener),
      idle,
      gate: Rc::new(Gate::new()),
      cancel: None,
      stop,
      notify,
      incoming: Rc::new(RefCell::new(VecDeque::new())),
      done: Rc::new(RefCell::new(VecDeque::new())),
      shutdown_abort: AbortSource::new(),
      accept_task: None,
      cancel_task: None,
      event_li: vec![
        IdleEvent {
          key: IdleKey::from_u64(0),
          hup: false,
        };
        cfg.idle_batch.max(1)
      ],
      stat: CoreStat::new(),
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
    self.stat = stat;
    self
  }

  /// Live connection counters of this core.
  #[inline]
  pub fn stat(&self) -> CoreStat {
    self.stat.clone()
  }

  /// Number of connections currently parked in the idle pool.
  #[inline]
  pub fn idle_len(&self) -> usize {
    self.idle.len()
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
    let listener_slot = Rc::new(RefCell::new(Some(listener)));
    let accept_slot = Rc::clone(&listener_slot);
    let incoming = Rc::clone(&self.incoming);
    let notify = Rc::clone(&self.notify);
    let accept_stop = self.stop.clone();
    self.accept_task = Some(spawn_local(async move {
      loop {
        if accept_stop.hit() {
          break;
        }
        let Some(listener) = accept_slot.borrow_mut().take() else {
          break;
        };
        let outcome = select(accept_stop.wait(), listener.accept_raw()).await;
        *accept_slot.borrow_mut() = Some(listener);
        match outcome {
          Either::Left(()) => break,
          Either::Right(Ok(raw)) => {
            incoming.borrow_mut().push_back(raw);
            notify.notify_one();
          }
          Either::Right(Err(err)) => {
            // A bad peer must not take the listener down for the whole core.
            log::debug!("anydb_net: accept failed: {err:?}");
            sleep(Duration::from_millis(10)).await;
          }
        }
      }
    }));
    self.start_cancel_pump();

    loop {
      // Refresh the coarse wall clock each turn so idle and handshake paths
      // hit the cached `now_us()` value instead of `SystemTime::now()`.
      anydb_base::update_wall_clock();
      self.reap_done().await;
      self.publish_stat();
      if self.stop.hit() {
        break;
      }
      self.spawn_incoming();
      // Publishing after the spawn makes a session that is still handshaking
      // or running visible to the metrics reader before the loop parks.
      self.publish_stat();
      if self.idle.reclaim_pending() {
        let _ = self.idle.reclaim_tick();
      }
      let notify = Rc::clone(&self.notify);
      let stop = self.stop.clone();
      if self.idle.is_empty() {
        match select(stop.wait(), notify.notified()).await {
          Either::Left(()) => break,
          Either::Right(()) => continue,
        }
      }
      let idle_fut = self.idle.next_event_into(&mut self.event_li);
      match select(stop.wait(), select(notify.notified(), idle_fut)).await {
        Either::Left(()) => break,
        Either::Right(Either::Left(())) => {}
        Either::Right(Either::Right(Ok(wake))) => {
          self.handle_wake(wake).await;
          self.publish_stat();
        }
        Either::Right(Either::Right(Err(err))) => {
          // A persistent driver failure must not spin the core at 100% CPU.
          log::debug!("anydb_net: idle wait failed: {err:?}");
          sleep(Duration::from_millis(10)).await;
        }
      }
    }
    self.shutdown_drain(listener_slot).await;
    Ok(())
  }

  /// Spawns one task per accepted transport waiting in the incoming queue.
  fn spawn_incoming(&mut self) {
    loop {
      let raw = self.incoming.borrow_mut().pop_front();
      let Some(raw) = raw else {
        break;
      };
      let id = self.alloc_id();
      let token = self.shutdown_abort.token();
      self.spawn_raw(raw, id, token);
    }
  }

  /// Spawns the task that negotiates and runs one accepted transport.
  fn spawn_raw(&mut self, raw: RawConn, id: u64, token: AbortToken) {
    let Ok(guard) = self.gate.enter_owned() else {
      self.done.borrow_mut().push_back(SessionEnd::Closed(id));
      self.notify.notify_one();
      return;
    };
    let handler = Rc::clone(&self.handler);
    let hook = Rc::clone(&self.hook);
    let done = Rc::clone(&self.done);
    let notify = Rc::clone(&self.notify);
    let delay = self.cfg.idle_park_delay;
    spawn_local(async move {
      let _guard = guard;
      let end = run_raw(handler.as_ref(), hook.as_ref(), raw, id, token, delay).await;
      done.borrow_mut().push_back(end);
      notify.notify_one();
    });
  }

  /// Spawns the task that reattaches and runs one unparked session.
  fn spawn_resume(&mut self, resumed: ResumedConn<H::Idle>) {
    let id = resumed.id;
    // Never overwrite an abort that already fired while the connection was
    // parked; the resumed session must observe its cancellation through
    // `resume` before the fresh shutdown token takes over.
    let token = if resumed.abort.is_aborted() {
      resumed.abort.clone()
    } else {
      self.shutdown_abort.token()
    };
    let Ok(guard) = self.gate.enter_owned() else {
      self.done.borrow_mut().push_back(SessionEnd::Closed(id));
      self.notify.notify_one();
      return;
    };
    let handler = Rc::clone(&self.handler);
    let hook = Rc::clone(&self.hook);
    let done = Rc::clone(&self.done);
    let notify = Rc::clone(&self.notify);
    let delay = self.cfg.idle_park_delay;
    spawn_local(async move {
      let _guard = guard;
      let end = match handler.resume(resumed).await {
        Ok(mut conn) => {
          hook.conn_started(id, &mut conn);
          run_conn(handler.as_ref(), conn, id, token, delay).await
        }
        Err(err) => {
          log::debug!("anydb_net: idle resume failed: {err:?}");
          SessionEnd::Closed(id)
        }
      };
      done.borrow_mut().push_back(end);
      notify.notify_one();
    });
  }

  /// Applies every completion published by finished session tasks.
  async fn reap_done(&mut self) {
    loop {
      let end = self.done.borrow_mut().pop_front();
      match end {
        Some(SessionEnd::Parked(park)) => self.park_session(*park).await,
        Some(SessionEnd::Closed(id)) => self.close_id(id).await,
        None => break,
      }
    }
  }

  /// Parks one dehydrated transport unless shutdown already began.
  async fn park_session(&mut self, mut park: IdleParkReq<H::Idle>) {
    let id = park.id;
    if park.deep_at_ms == 0 && !self.cfg.deep_idle.is_zero() {
      let delay = u64::try_from(self.cfg.deep_idle.as_millis()).unwrap_or(u64::MAX);
      park.deep_at_ms = crate::unix_now_ms().saturating_add(delay);
    }
    if self.stop.hit() {
      // A session that reached an idle boundary after shutdown started still
      // receives the protocol shutdown diagnostic instead of a silent close.
      let resumed = park_to_resumed(park);
      if timeout(DRAIN_TIMEOUT, self.hook.shutdown_idle(resumed))
        .await
        .is_err()
      {
        log::debug!("anydb_net: shutdown diagnostic for {id} timed out");
      }
      self.close_id(id).await;
      return;
    }
    if let Err(err) = self.idle.park(park) {
      log::debug!("anydb_net: idle park failed: {err:?}");
      self.close_id(id).await;
    }
  }

  /// Handles one idle readiness batch or coarse sweep.
  async fn handle_wake(&mut self, wake: IdleWake) {
    match wake {
      IdleWake::Sweep => {
        let outcome = self.idle.sweep(crate::unix_now_ms());
        for resumed in outcome.resumed_li {
          self.spawn_resume(resumed);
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
        for idx in 0..cnt.min(self.event_li.len()) {
          let event = self.event_li[idx];
          let prefix = if event.hup {
            Vec::new()
          } else {
            match self.try_inline(event.key).await {
              InlineStep::Parked | InlineStep::Closed => continue,
              InlineStep::Unpark(prefix) => prefix,
            }
          };
          let outcome = self.idle.resume_event(event);
          self.apply_resume(outcome, prefix).await;
        }
      }
    }
  }

  /// Serves one short request in place on a parked connection.
  ///
  /// A fallback to unpark carries every byte already drained by the attempt,
  /// so the resumed connection sees the complete request prefix. Both scratch
  /// buffers are taken and restored, so a steady stream of inline requests
  /// performs no heap work.
  async fn try_inline(&mut self, key: IdleKey) -> InlineStep {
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
      // instead of becoming a zombie.
      Err(Error::Io(err)) if err.kind() == ErrorKind::WouldBlock => match self.idle.rearm(key) {
        Ok(()) => InlineStep::Parked,
        Err(err) => {
          log::debug!("anydb_net: idle rearm failed: {err:?}");
          self.close_parked(key).await;
          InlineStep::Closed
        }
      },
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
          Some(slot) => handler.try_inline_idle(&mut slot.session, mode, &rx[..cnt], &mut tx),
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
              let now_ms = crate::unix_now_ms();
              if let Some(slot) = self.idle.slot_mut(key) {
                slot.idle_deadline_ms = slot.session.idle_deadline_ms();
                slot.deep_at_ms = if deep_idle.is_zero() {
                  0
                } else {
                  now_ms.saturating_add(u64::try_from(deep_idle.as_millis()).unwrap_or(u64::MAX))
                };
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
        self.spawn_resume(*resumed);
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

  /// Closes the accept gate, drains idle state and aborts stragglers.
  async fn shutdown_drain(&mut self, listener_slot: Rc<RefCell<Option<NetListener>>>) {
    self.hook.shutdown_started();
    // Closing the gate first stops new sessions from entering while parked
    // connections still receive their shutdown diagnostic.
    drop(self.gate.close());
    if let Some(task) = self.accept_task.take() {
      let _ = task.await;
    }
    if let Some(task) = self.cancel_task.take() {
      let _ = task.await;
    }
    // The accept task returns the listener on exit, so the port is released
    // before the core reports shutdown and a restart cannot hit EADDRINUSE.
    let listener = listener_slot.borrow_mut().take();
    if let Some(listener) = listener {
      let _ = listener.close().await;
    }
    let outcome = self.idle.drain_all();
    let deadline = Instant::now() + DRAIN_TIMEOUT;
    for resumed in outcome.resumed_li {
      let remaining = deadline.saturating_duration_since(Instant::now());
      if timeout(remaining, self.hook.shutdown_idle(resumed))
        .await
        .is_err()
      {
        log::debug!("anydb_net: shutdown diagnostic timed out");
        break;
      }
    }
    for id in outcome.lost_id_li {
      self.close_id(id).await;
    }
    if let Some(err) = outcome.first_err {
      log::debug!("anydb_net: shutdown drain failed: {err:?}");
    }
    if timeout(self.cfg.shutdown_grace, self.gate.close())
      .await
      .is_err()
    {
      self.hook.shutdown_abort();
      self.shutdown_abort.abort();
      if timeout(DRAIN_TIMEOUT, self.gate.close()).await.is_err() {
        log::debug!("anydb_net: shutdown drain exceeded {DRAIN_TIMEOUT:?}");
      }
    }
    // Session tasks that finished during the drain published their completion;
    // reaping releases the protocol slots instead of leaking them with the
    // dropped queue.
    self.reap_done().await;
    self.done.borrow_mut().clear();
    self.incoming.borrow_mut().clear();
    self.publish_stat();
  }
}

/// Negotiates one raw transport and runs its session to completion.
async fn run_raw<H: ProtocolServerSpi, K: CoreHook<H>>(
  handler: &H,
  hook: &K,
  raw: RawConn,
  id: u64,
  token: AbortToken,
  idle_park_delay: Duration,
) -> SessionEnd<H::Idle> {
  match handler.handshake(raw).await {
    Ok(HandshakeOutcome::Conn(mut conn)) => {
      hook.conn_started(id, &mut conn);
      run_conn(handler, conn, id, token, idle_park_delay).await
    }
    Ok(HandshakeOutcome::Cancel) => {
      log::debug!("anydb_net: protocol cancel frame on core");
      SessionEnd::Closed(id)
    }
    Err(err) => {
      log::debug!("anydb_net: handshake failed: {err:?}");
      SessionEnd::Closed(id)
    }
  }
}

/// Runs one negotiated session until it parks or closes.
async fn run_conn<H: ProtocolServerSpi>(
  handler: &H,
  conn: H::Conn,
  id: u64,
  token: AbortToken,
  idle_park_delay: Duration,
) -> SessionEnd<H::Idle> {
  match handler.run_active(conn, token, idle_park_delay).await {
    RunOutcome::Idle(mut park) => {
      park.id = id;
      SessionEnd::Parked(park)
    }
    RunOutcome::Closed => SessionEnd::Closed(id),
  }
}

/// Rebuilds a resumed-connection view over one finished session request.
fn park_to_resumed<S>(park: IdleParkReq<S>) -> ResumedConn<S> {
  ResumedConn {
    id: park.id,
    io: park.io,
    tls: park.tls,
    abort: park.abort,
    rx_prefix: Vec::new(),
    session: park.session,
  }
}
