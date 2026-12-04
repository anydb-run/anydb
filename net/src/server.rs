//! Generic per-core protocol-server driver.
//!
//! [`CoreServer`] owns one [`NetListener`], the shared [`IdleConnPool`], the
//! cancellation inbox and the shutdown gate. A wire protocol implements
//! [`ProtocolServerSpi`] only; acceptance, idle dehydration, inline serving,
//! 1 Hz sweeps, 1 Hz page reclamation and graceful drain stay here.

use core::{
  cell::{Cell, RefCell},
  mem::take,
  time::Duration,
};
use std::{collections::VecDeque, rc::Rc};

use anydb_engine_spi::{
  HandshakeOutcome, InlineOutcome, ProtocolServerSpi, RawConn, ResumedConn, RunOutcome,
};
use hio::{
  Either,
  idle::IdleKey,
  select, spawn_local,
  sync::{AbortSource, Gate, Notify},
  time::sleep,
};

use crate::{
  CancelPort, Error, IdleConnPool, IdleResume, IdleTake, IdleWake, NetListener, Shutdown,
};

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

/// Generic per-core server driver over one protocol implementation.
pub struct CoreServer<H: ProtocolServerSpi> {
  /// Protocol implementation.
  handler: H,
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
  /// Live connection counters.
  stat: CoreStat,
  /// Next connection identifier.
  next_id: u64,
  /// Reusable inline receive buffer.
  rx_buf: Vec<u8>,
}

impl<H: ProtocolServerSpi> CoreServer<H> {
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
      handler,
      cfg,
      listener: Some(listener),
      idle,
      gate: Rc::new(Gate::new()),
      cancel: None,
      stop,
      notify: Rc::new(Notify::new()),
      incoming: Rc::new(RefCell::new(VecDeque::new())),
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

    loop {
      self.drain_cancel();
      self.publish_stat();
      if self.stop.hit() {
        break;
      }
      let next = self.incoming.borrow_mut().pop_front();
      if let Some(raw) = next {
        self.serve_raw(raw).await;
        continue;
      }
      if self.idle.reclaim_pending() {
        let _ = self.idle.reclaim_tick();
      }
      if self.idle.is_empty() {
        match select(self.notify.notified(), self.stop.wait()).await {
          Either::Right(()) => break,
          Either::Left(()) => continue,
        }
      }
      let idle_fut = self.idle.next_event();
      let notify_fut = self.notify.notified();
      let stop_fut = self.stop.wait();
      match select(idle_fut, select(notify_fut, stop_fut)).await {
        Either::Right(Either::Right(())) => break,
        Either::Right(Either::Left(())) => {}
        Either::Left(Ok(wake)) => self.handle_wake(wake).await,
        Either::Left(Err(err)) => log::debug!("anydb_net: idle wait failed: {err:?}"),
      }
    }
    self.shutdown_drain().await;
    Ok(())
  }

  /// Negotiates and runs one accepted raw transport.
  async fn serve_raw(&mut self, raw: RawConn) {
    match self.handler.handshake(raw).await {
      Ok(HandshakeOutcome::Conn(conn)) => {
        let id = self.alloc_id();
        let source = AbortSource::new();
        let token = source.token();
        let _guard = self.gate.enter_owned();
        match self
          .handler
          .run_active(conn, token, self.cfg.idle_park_delay)
          .await
        {
          RunOutcome::Idle(mut park) => {
            park.id = id;
            park.abort = source.token();
            if let Err(err) = self.idle.park(park) {
              log::debug!("anydb_net: idle park failed: {err:?}");
            }
          }
          RunOutcome::Closed(closed_id) => {
            log::debug!("anydb_net: connection {closed_id} closed");
          }
        }
      }
      Ok(HandshakeOutcome::Cancel) => {
        log::debug!("anydb_net: protocol cancel frame on core");
      }
      Err(err) => log::debug!("anydb_net: handshake failed: {err:?}"),
    }
  }

  /// Handles one idle readiness batch or coarse sweep.
  async fn handle_wake(&mut self, wake: IdleWake) {
    match wake {
      IdleWake::Sweep => {
        let outcome = self.idle.sweep(crate::unix_now_ms());
        for resumed in outcome.resumed_li {
          self.resume_idle(resumed).await;
        }
        for lost_id in outcome.lost_id_li {
          log::debug!("anydb_net: idle slot {lost_id} was lost");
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
          self.apply_resume(outcome, prefix).await;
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
    let step = match self.idle.try_recv(key, &mut rx) {
      Ok(0) | Err(_) => InlineStep::Unpark(Vec::new()),
      Ok(cnt) => {
        let mut tx = Vec::new();
        let outcome = match self.idle.slot_mut(key) {
          Some(slot) => self
            .handler
            .try_inline_idle(&mut slot.session, &rx[..cnt], &mut tx),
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
            let _ = self.idle.rearm(key);
            if consumed >= cnt {
              InlineStep::Parked
            } else {
              InlineStep::Unpark(rx[consumed..cnt].to_vec())
            }
          }
          InlineOutcome::Unpark => InlineStep::Unpark(rx[..cnt].to_vec()),
          InlineOutcome::Close => {
            let _ = self.idle.close_key(key);
            InlineStep::Closed
          }
        }
      }
    };
    self.rx_buf = rx;
    step
  }

  /// Applies one unpark result.
  async fn apply_resume(&mut self, outcome: IdleResume<H::Idle>, prefix: Vec<u8>) {
    if let Some(lost_id) = outcome.lost_id {
      log::debug!("anydb_net: idle connection {lost_id} was lost");
    }
    match outcome.take {
      Some(IdleTake::Resumed(mut resumed)) => {
        resumed.rx_prefix = prefix;
        self.resume_idle(*resumed).await;
      }
      Some(IdleTake::Closed(id)) => log::debug!("anydb_net: idle connection {id} hung up"),
      None => {}
    }
    if let Some(err) = outcome.err {
      log::debug!("anydb_net: idle unpark failed: {err:?}");
    }
  }

  /// Reattaches one rehydrated connection and runs it again.
  async fn resume_idle(&mut self, resumed: ResumedConn<H::Idle>) {
    let id = resumed.id;
    if resumed.abort.is_aborted() {
      return;
    }
    let source = AbortSource::new();
    let token = source.token();
    let _guard = self.gate.enter_owned();
    let conn = match self.handler.resume(resumed).await {
      Ok(conn) => conn,
      Err(err) => {
        log::debug!("anydb_net: idle resume failed: {err:?}");
        return;
      }
    };
    match self
      .handler
      .run_active(conn, token, self.cfg.idle_park_delay)
      .await
    {
      RunOutcome::Idle(mut park) => {
        park.id = id;
        park.abort = source.token();
        if let Err(err) = self.idle.park(park) {
          log::debug!("anydb_net: idle re-park failed: {err:?}");
        }
      }
      RunOutcome::Closed(_) => {}
    }
  }

  /// Drains the cross-core cancel inbox without blocking.
  fn drain_cancel(&mut self) {
    while let Some(req) = self.cancel.as_ref().and_then(CancelPort::try_recv) {
      let _ = self.handler.handle_cancel(req.pid, req.secret_slice());
    }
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

  /// Closes the gate and returns every parked socket.
  async fn shutdown_drain(&mut self) {
    self.gate.close().await;
    let outcome = self.idle.drain_all();
    for resumed in outcome.resumed_li {
      drop(resumed);
    }
    if let Some(err) = outcome.first_err {
      log::debug!("anydb_net: shutdown drain failed: {err:?}");
    }
    self.publish_stat();
  }
}
