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

use core::{
  cell::{Cell, RefCell},
  mem::take,
  time::Duration,
};
use std::{collections::VecDeque, io::ErrorKind, rc::Rc};

use anydb_engine_spi::{
  HandshakeOutcome, IdleParkReq, InlineOutcome, ProtocolServerSpi, RawConn, ResumedConn, RunOutcome,
};
use hio::{
  Either,
  idle::IdleKey,
  select, spawn_local,
  sync::{AbortSource, AbortToken, Gate, Notify},
  time::{sleep, timeout},
};
use ihash::HashMap;

use crate::{
  CancelPort, Error, IdleConnPool, IdleResume, IdleTake, IdleWake, NetListener, Shutdown,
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
}

impl Default for CoreCfg {
  #[inline]
  fn default() -> Self {
    Self {
      idle_park_delay: Duration::from_millis(100),
      deep_idle: Duration::from_secs(60),
      idle_sweep: Duration::from_secs(1),
      idle_batch: 16,
    }
  }
}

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
pub struct CoreServer<H: ProtocolServerSpi + 'static> {
  /// Protocol implementation shared with every session task.
  handler: Rc<H>,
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
  /// Abort source of every live session, active or parked.
  abort_li: HashMap<u64, AbortSource>,
  /// Live connection counters.
  stat: CoreStat,
  /// Next connection identifier.
  next_id: u64,
  /// Reusable inline receive buffer.
  rx_buf: Vec<u8>,
}

impl<H: ProtocolServerSpi + 'static> CoreServer<H>
where
  H::Conn: 'static,
  H::Idle: 'static,
{
  /// Creates a server on the calling core.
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
    let idle = IdleConnPool::new(cfg.idle_sweep, cfg.idle_batch)?;
    Ok(Self {
      handler: Rc::new(handler),
      cfg,
      listener: Some(listener),
      idle,
      gate: Rc::new(Gate::new()),
      cancel: None,
      stop,
      notify: Rc::new(Notify::new()),
      incoming: Rc::new(RefCell::new(VecDeque::new())),
      done: Rc::new(RefCell::new(VecDeque::new())),
      abort_li: HashMap::default(),
      stat: CoreStat::new(),
      next_id: 1,
      rx_buf: vec![0_u8; 4096],
    })
  }

  /// Routes one cross-core cancel inbox into this server.
  #[must_use]
  pub fn with_cancel(mut self, port: CancelPort) -> Self {
    self.cancel = Some(port);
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
    let incoming = Rc::clone(&self.incoming);
    let notify = Rc::clone(&self.notify);
    let accept_stop = self.stop.clone();
    spawn_local(async move {
      loop {
        match select(listener.accept_raw(), accept_stop.wait()).await {
          Either::Right(()) => break,
          Either::Left(Ok(raw)) => {
            incoming.borrow_mut().push_back(raw);
            notify.notify_one();
          }
          Either::Left(Err(err)) => {
            // A bad peer must not take the listener down for the whole core.
            log::debug!("anydb_net: accept failed: {err:?}");
            sleep(Duration::from_millis(10)).await;
          }
        }
      }
    });
    self.start_cancel_pump();

    loop {
      self.reap_done();
      self.publish_stat();
      if self.stop.hit() {
        break;
      }
      self.spawn_incoming();
      if self.idle.reclaim_pending() {
        let _ = self.idle.reclaim_tick();
      }
      let notify = Rc::clone(&self.notify);
      let stop = self.stop.clone();
      if self.idle.is_empty() {
        match select(notify.notified(), stop.wait()).await {
          Either::Right(()) => break,
          Either::Left(()) => continue,
        }
      }
      let idle_fut = self.idle.next_event();
      match select(idle_fut, select(notify.notified(), stop.wait())).await {
        Either::Right(Either::Right(())) => break,
        Either::Right(Either::Left(())) => {}
        Either::Left(Ok(wake)) => self.handle_wake(wake),
        Either::Left(Err(err)) => log::debug!("anydb_net: idle wait failed: {err:?}"),
      }
    }
    self.shutdown_drain().await;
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
      let source = AbortSource::new();
      let token = source.token();
      self.abort_li.insert(id, source);
      self.spawn_raw(raw, id, token);
    }
  }

  /// Spawns the task that negotiates and runs one accepted transport.
  fn spawn_raw(&mut self, raw: RawConn, id: u64, token: AbortToken) {
    let Ok(guard) = self.gate.enter_owned() else {
      self.abort_li.remove(&id);
      return;
    };
    let handler = Rc::clone(&self.handler);
    let done = Rc::clone(&self.done);
    let notify = Rc::clone(&self.notify);
    let delay = self.cfg.idle_park_delay;
    spawn_local(async move {
      let _guard = guard;
      let end = run_raw(handler.as_ref(), raw, id, token, delay).await;
      done.borrow_mut().push_back(end);
      notify.notify_one();
    });
  }

  /// Spawns the task that reattaches and runs one unparked session.
  fn spawn_resume(&mut self, resumed: ResumedConn<H::Idle>) {
    let id = resumed.id;
    // A cancel or expiry that fired while parked wins over the wake-up.
    if resumed.abort.is_aborted() {
      self.abort_li.remove(&id);
      return;
    }
    let source = AbortSource::new();
    let token = source.token();
    self.abort_li.insert(id, source);
    let Ok(guard) = self.gate.enter_owned() else {
      self.abort_li.remove(&id);
      return;
    };
    let handler = Rc::clone(&self.handler);
    let done = Rc::clone(&self.done);
    let notify = Rc::clone(&self.notify);
    let delay = self.cfg.idle_park_delay;
    spawn_local(async move {
      let _guard = guard;
      let end = match handler.resume(resumed).await {
        Ok(conn) => run_conn(handler.as_ref(), conn, id, token, delay).await,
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
  fn reap_done(&mut self) {
    loop {
      let end = self.done.borrow_mut().pop_front();
      match end {
        Some(SessionEnd::Parked(park)) => self.park_session(*park),
        Some(SessionEnd::Closed(id)) => {
          self.abort_li.remove(&id);
        }
        None => break,
      }
    }
  }

  /// Parks one dehydrated transport unless shutdown already began.
  fn park_session(&mut self, park: IdleParkReq<H::Idle>) {
    let id = park.id;
    if self.stop.hit() {
      return;
    }
    if let Err(err) = self.idle.park(park) {
      log::debug!("anydb_net: idle park failed: {err:?}");
      self.abort_li.remove(&id);
    }
  }

  /// Handles one idle readiness batch or coarse sweep.
  fn handle_wake(&mut self, wake: IdleWake) {
    match wake {
      IdleWake::Sweep => {
        let outcome = self.idle.sweep(crate::unix_now_ms());
        for resumed in outcome.resumed_li {
          self.spawn_resume(resumed);
        }
        for lost_id in outcome.lost_id_li {
          log::debug!("anydb_net: idle slot {lost_id} was lost");
          self.abort_li.remove(&lost_id);
        }
        if let Some(err) = outcome.first_err {
          log::debug!("anydb_net: idle sweep failed: {err:?}");
        }
        let _ = self.idle.reclaim_tick();
      }
      IdleWake::Ready(event_li) => {
        for event in event_li {
          let prefix = if event.hup {
            Vec::new()
          } else {
            match self.try_inline(event.key) {
              InlineStep::Parked | InlineStep::Closed => continue,
              InlineStep::Unpark(prefix) => prefix,
            }
          };
          let outcome = self.idle.resume_event(event);
          self.apply_resume(outcome, prefix);
        }
      }
    }
  }

  /// Serves one short request in place on a parked connection.
  ///
  /// A fallback to unpark carries every byte already drained by the attempt,
  /// so the resumed connection sees the complete request prefix.
  fn try_inline(&mut self, key: IdleKey) -> InlineStep {
    let mut rx = take(&mut self.rx_buf);
    if rx.is_empty() {
      rx.resize(4096, 0);
    }
    let handler = Rc::clone(&self.handler);
    let step = match self.idle.try_recv(key, &mut rx) {
      // A spurious readiness must not unpark: re-arm the one-shot watch and
      // leave the connection parked.
      Err(Error::Io(err)) if err.kind() == ErrorKind::WouldBlock => {
        let _ = self.idle.rearm(key);
        InlineStep::Parked
      }
      // A clean end of stream closes the parked connection without rehydration.
      Ok(0) => {
        if let Some(id) = self.idle.close_key(key) {
          self.abort_li.remove(&id);
        }
        InlineStep::Closed
      }
      Err(_) => InlineStep::Unpark(Vec::new()),
      Ok(cnt) => {
        let mut tx = Vec::new();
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
              if let Some(id) = self.idle.close_key(key) {
                self.abort_li.remove(&id);
              }
              InlineStep::Closed
            } else {
              let _ = self.idle.rearm(key);
              if consumed >= cnt {
                InlineStep::Parked
              } else {
                InlineStep::Unpark(rx[consumed..cnt].to_vec())
              }
            }
          }
          InlineOutcome::Unpark => InlineStep::Unpark(rx[..cnt].to_vec()),
          InlineOutcome::Close => {
            if let Some(id) = self.idle.close_key(key) {
              self.abort_li.remove(&id);
            }
            InlineStep::Closed
          }
        }
      }
    };
    self.rx_buf = rx;
    step
  }

  /// Applies one unpark result.
  fn apply_resume(&mut self, outcome: IdleResume<H::Idle>, prefix: Vec<u8>) {
    if let Some(lost_id) = outcome.lost_id {
      log::debug!("anydb_net: idle connection {lost_id} was lost");
      self.abort_li.remove(&lost_id);
    }
    match outcome.take {
      Some(IdleTake::Resumed(mut resumed)) => {
        resumed.rx_prefix = prefix;
        self.spawn_resume(*resumed);
      }
      Some(IdleTake::Closed(id)) => {
        log::debug!("anydb_net: idle connection {id} hung up");
        self.abort_li.remove(&id);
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
    spawn_local(async move {
      loop {
        if stop.hit() {
          break;
        }
        match select(port.recv(), stop.wait()).await {
          Either::Right(()) => break,
          Either::Left(Some(req)) => {
            let _ = handler.handle_cancel(req.pid, req.secret_slice());
          }
          Either::Left(None) => break,
        }
      }
    });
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

  /// Interrupts every live session, joins the gate and closes the idle pool.
  async fn shutdown_drain(&mut self) {
    for source in self.abort_li.values() {
      source.abort();
    }
    if timeout(DRAIN_TIMEOUT, self.gate.close()).await.is_err() {
      log::debug!("anydb_net: shutdown drain exceeded {DRAIN_TIMEOUT:?}");
    }
    self.done.borrow_mut().clear();
    self.abort_li.clear();
    let outcome = self.idle.drain_all();
    drop(outcome.resumed_li);
    if let Some(err) = outcome.first_err {
      log::debug!("anydb_net: shutdown drain failed: {err:?}");
    }
    self.publish_stat();
  }
}

/// Negotiates one raw transport and runs its session to completion.
async fn run_raw<H: ProtocolServerSpi>(
  handler: &H,
  raw: RawConn,
  id: u64,
  token: AbortToken,
  idle_park_delay: Duration,
) -> SessionEnd<H::Idle> {
  match handler.handshake(raw).await {
    Ok(HandshakeOutcome::Conn(conn)) => run_conn(handler, conn, id, token, idle_park_delay).await,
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
  match handler
    .run_active(conn, token.clone(), idle_park_delay)
    .await
  {
    RunOutcome::Idle(mut park) => {
      park.id = id;
      park.abort = token;
      SessionEnd::Parked(Box::new(park))
    }
    RunOutcome::Closed(_) => SessionEnd::Closed(id),
  }
}
