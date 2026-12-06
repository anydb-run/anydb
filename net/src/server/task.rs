//! Per-session tasks spawned by [`CoreServer`](super::CoreServer).
//!
//! Each accepted or resumed session runs as its own task, so a slow handshake
//! or query never delays another connection on the same core. A task reports
//! completion through the shared queue the main loop reaps.

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{collections::VecDeque, rc::Rc};

use anydb_engine_spi::{
  HandshakeOutcome, IdleParkReq, ProtocolServerSpi, RawConn, ResumedConn, RunOutcome,
};
use hio::sync::{AbortToken, Semaphore};

use super::CoreHook;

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

/// Shared completion queue every session task publishes into.
pub(super) type DoneQueue<I> = Rc<RefCell<VecDeque<SessionEnd<I>>>>;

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
/// The handshake permit caps unauthenticated concurrency per core; it is
/// released as soon as negotiation ends, so authenticated sessions never
/// consume handshake capacity.
pub(super) async fn run_raw<H: ProtocolServerSpi, K: CoreHook<H>>(
  ctx: SessionCtx<'_, H, K>,
  raw: RawConn,
  id: u64,
  token: AbortToken,
  handshake: Rc<Semaphore>,
) -> SessionEnd<H::Idle> {
  let permit = handshake.acquire(1).await;
  // The shutdown token reaches the protocol so a slow unauthenticated peer
  // cannot keep negotiating after the core began draining.
  let negotiated = ctx.handler.handshake(raw, token.clone()).await;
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
  match ctx
    .handler
    .run_active(conn, token, ctx.idle_park_delay)
    .await
  {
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
