//! Per-session tasks spawned by [`CoreServer`](super::CoreServer).
//!
//! Each accepted or resumed session runs as its own task, so a slow handshake
//! or query never delays another connection on the same core. A task reports
//! completion through the shared queue the main loop reaps.

use core::{cell::Cell, time::Duration};
use std::rc::Rc;

pub(super) use anydb_base::cold_pin as pinned;
use anydb_engine_spi::{
  HandshakeOutcome, IdleParkReq, ProtocolServerSpi, RawConn, ResumedConn, RunOutcome,
};
use hio::sync::{AbortToken, Semaphore, SemaphorePermit};

use super::CoreHook;

/// One handshake admission lease reserved at the accept boundary.
///
/// The accept loop acquires it before accepting a transport and the session
/// task returns it as soon as negotiation ends, so authenticated sessions never
/// consume handshake capacity and a slowloris cannot outrun the ceiling.
pub(super) struct HandshakePermit {
  /// Semaphore the permit was taken from.
  sem: Rc<Semaphore>,
}

impl HandshakePermit {
  /// Takes ownership of one acquired handshake permit.
  pub(super) fn new(sem: Rc<Semaphore>, permit: SemaphorePermit<'_>) -> Self {
    permit.forget();
    Self { sem }
  }
}

impl Drop for HandshakePermit {
  fn drop(&mut self) {
    self.sem.add_permit(1);
  }
}

/// One accepted transport with the handshake permit reserving its admission.
pub(super) type IncomingConn = (RawConn, HandshakePermit);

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
  pub(super) fn publish(&self, active: u64, idle: u64) {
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

/// Completion pushed by one spawned session task.
pub(super) enum SessionEnd<I> {
  /// The session dehydrated; the main loop parks its transport.
  Parked(u64, Box<IdleParkReq<I>>),
  /// The session closed and released its connection identifier.
  Closed(u64),
}

/// Event published into one core's bounded driver inbox.
pub(super) enum CoreEvent<I> {
  /// One accepted transport waiting for a session task.
  Incoming(IncomingConn),
  /// One finished session waiting for main-loop bookkeeping.
  Done(SessionEnd<I>),
}

/// Protocol handler and lifecycle hook shared by one spawned session task.
#[derive(Clone, Copy)]
pub(super) struct SessionCtx<'a, H: ProtocolServerSpi, K: CoreHook<H>> {
  /// Wire protocol implementation.
  pub handler: &'a H,
  /// Lifecycle observer called by the task.
  pub hook: &'a K,
  /// Hot-connection grace period served in place.
  pub idle_park_delay: Duration,
}

/// Negotiates one raw transport and runs its session to completion.
///
/// `permit` is the handshake admission lease reserved before the transport was
/// accepted; it is released as soon as negotiation ends so the accept loop can
/// admit the next connection, while `handshake_abort` stops a slow peer from
/// finishing authentication after the core began draining.
pub(super) async fn run_raw<H: ProtocolServerSpi, K: CoreHook<H>>(
  ctx: SessionCtx<'_, H, K>,
  raw: RawConn,
  id: u64,
  token: AbortToken,
  handshake_abort: AbortToken,
  permit: HandshakePermit,
) -> SessionEnd<H::Idle> {
  let negotiated = pinned(|| ctx.handler.handshake(raw, handshake_abort)).await;
  drop(permit);
  match negotiated {
    Ok(HandshakeOutcome::Conn(mut conn)) => {
      ctx.hook.conn_started(id, &mut conn);
      run_conn(ctx, conn, id, token).await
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
pub(super) async fn run_conn<H: ProtocolServerSpi, K: CoreHook<H>>(
  ctx: SessionCtx<'_, H, K>,
  conn: H::Conn,
  id: u64,
  token: AbortToken,
) -> SessionEnd<H::Idle> {
  match pinned(|| ctx.handler.run_active(conn, token, ctx.idle_park_delay)).await {
    RunOutcome::Idle(park) => SessionEnd::Parked(id, park),
    RunOutcome::Closed => SessionEnd::Closed(id),
  }
}

/// Rebuilds a resumed-connection view over one finished session request.
pub(super) fn park_to_resumed<S>(id: u64, park: IdleParkReq<S>) -> ResumedConn<S> {
  ResumedConn {
    id,
    io: park.io,
    tls: park.tls,
    abort: park.abort,
    rx_prefix: Vec::new(),
    session: park.session,
  }
}
