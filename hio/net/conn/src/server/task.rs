//! Per-session tasks spawned by [`CoreServer`](super::CoreServer).

use core::{
  cell::{Cell, RefCell},
  fmt::{Debug, Formatter, Result as FmtResult},
  future::Future,
  marker::PhantomData,
  pin::Pin,
  time::Duration,
};
use std::rc::Rc;

use hio_sync::{AbortToken, Semaphore, SemaphorePermit};
use hio_trait::TcpDriver;

use super::{CoreHook, HandshakeOutcome, ProtocolServer, RunOutcome};
use crate::{
  driver::ConnDriver,
  error::Error,
  idle::{IdleParkReq, ResumedConn},
  stream::RawConn,
};

/// Builds and boxes one lazily created future outside the caller's async frame.
#[inline(never)]
pub(super) fn pinned<'a, F, Fut>(make: F) -> Pin<Box<Fut>>
where
  F: FnOnce() -> Fut + 'a,
  Fut: Future + 'a,
{
  Box::pin(make())
}

/// One handshake admission lease reserved at the accept boundary.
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
pub(super) type IncomingConn<D> = (RawConn<D>, HandshakePermit);

type ZeroHook = Rc<dyn Fn()>;

#[derive(Default)]
struct ZeroHookList {
  next_id: Cell<u64>,
  entries: RefCell<Vec<(u64, ZeroHook)>>,
}

impl ZeroHookList {
  fn register(self: &Rc<Self>, hook: ZeroHook) -> u64 {
    let id = self.next_id.get().wrapping_add(1);
    self.next_id.set(id);
    self.entries.borrow_mut().push((id, hook));
    id
  }

  fn remove(&self, id: u64) {
    let mut entries = self.entries.borrow_mut();
    entries.retain(|(entry_id, _)| *entry_id != id);
    if entries.is_empty() {
      *entries = Vec::new();
    }
  }

  fn notify(&self) {
    if self.entries.borrow().is_empty() {
      return;
    }
    let hooks: Vec<ZeroHook> = self
      .entries
      .borrow()
      .iter()
      .map(|(_, hook)| Rc::clone(hook))
      .collect();
    for hook in hooks {
      hook();
    }
  }
}

/// RAII guard unregistering a zero-transition callback from [`CoreStat`].
pub struct CoreStatZeroGuard {
  hooks: Rc<ZeroHookList>,
  id: u64,
}

impl Drop for CoreStatZeroGuard {
  fn drop(&mut self) {
    self.hooks.remove(self.id);
  }
}

/// Live connection counts of one core.
#[derive(Clone, Default)]
pub struct CoreStat {
  /// Sessions currently running.
  active: Rc<Cell<u64>>,
  /// Connections parked in the idle pool.
  idle: Rc<Cell<u64>>,
  /// Single-core callbacks invoked when `active` transitions from non-zero to zero.
  zero_hooks: Rc<ZeroHookList>,
}

impl Debug for CoreStat {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("CoreStat")
      .field("active", &self.active.get())
      .field("idle", &self.idle.get())
      .finish()
  }
}

impl CoreStat {
  /// Creates a zeroed counter pair.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Publishes one observation pair and notifies zero-transition observers
  /// whenever `active` drops from non-zero to zero.
  pub(super) fn publish(&self, active: u64, idle: u64) {
    let prev = self.active.replace(active);
    self.idle.set(idle);
    if prev > 0 && active == 0 {
      self.zero_hooks.notify();
    }
  }

  /// Registers a single-core callback fired when `active` transitions from
  /// non-zero to zero. Dropping the returned guard removes the registration.
  #[must_use]
  pub fn on_active_zero(&self, hook: Rc<dyn Fn()>) -> CoreStatZeroGuard {
    let id = self.zero_hooks.register(hook);
    CoreStatZeroGuard {
      hooks: Rc::clone(&self.zero_hooks),
      id,
    }
  }

  /// Sessions currently running.
  #[inline]
  #[must_use]
  pub fn active(&self) -> u64 {
    self.active.get()
  }

  /// Connections parked in the idle pool.
  #[inline]
  #[must_use]
  pub fn idle(&self) -> u64 {
    self.idle.get()
  }
}

/// Completion pushed by one spawned session task.
pub(super) enum SessionEnd<D: TcpDriver, I> {
  /// The session dehydrated; the main loop parks its transport.
  Parked(u64, Box<IdleParkReq<D, I>>),
  /// The session closed and released its connection identifier.
  Closed(u64),
}

/// Event published into one core's bounded driver inbox.
pub(super) enum CoreEvent<D: ConnDriver, I> {
  /// One accepted transport waiting for a session task.
  Incoming(IncomingConn<D>),
  /// One finished session waiting for main-loop bookkeeping.
  Done(SessionEnd<D, I>),
  /// Fatal listener accept failure terminating the server loop.
  AcceptErr(Error),
}

/// Protocol handler and lifecycle hook shared by one spawned session task.
pub(super) struct SessionCtx<'a, D: ConnDriver, H: ProtocolServer<D>, K: CoreHook<D, H>> {
  /// Wire protocol implementation.
  pub handler: &'a H,
  /// Lifecycle observer called by the task.
  pub hook: &'a K,
  /// Hot-connection grace period served in place.
  pub idle_park_delay: Duration,
  /// Driver phantom marker.
  pub marker: PhantomData<fn() -> D>,
}

impl<'a, D: ConnDriver, H: ProtocolServer<D>, K: CoreHook<D, H>> Clone for SessionCtx<'a, D, H, K> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<'a, D: ConnDriver, H: ProtocolServer<D>, K: CoreHook<D, H>> Copy for SessionCtx<'a, D, H, K> {}

/// Negotiates one raw transport and runs its session to completion.
pub(super) async fn run_raw<D: ConnDriver, H: ProtocolServer<D>, K: CoreHook<D, H>>(
  ctx: SessionCtx<'_, D, H, K>,
  raw: RawConn<D>,
  id: u64,
  token: AbortToken,
  handshake_abort: AbortToken,
  permit: HandshakePermit,
) -> SessionEnd<D, H::Idle> {
  let negotiated = pinned(|| ctx.handler.handshake(raw, handshake_abort)).await;
  drop(permit);
  match negotiated {
    Ok(HandshakeOutcome::Conn(mut conn)) => {
      ctx.hook.conn_started(id, &mut conn);
      run_conn(ctx, conn, id, token).await
    }
    Ok(HandshakeOutcome::Cancel) => {
      log::debug!("hio_conn: protocol cancel frame on core");
      SessionEnd::Closed(id)
    }
    Err(err) => {
      log::debug!("hio_conn: handshake failed: {err:?}");
      SessionEnd::Closed(id)
    }
  }
}

/// Runs one negotiated session until it parks or closes.
pub(super) async fn run_conn<D: ConnDriver, H: ProtocolServer<D>, K: CoreHook<D, H>>(
  ctx: SessionCtx<'_, D, H, K>,
  conn: H::Conn,
  id: u64,
  token: AbortToken,
) -> SessionEnd<D, H::Idle> {
  match pinned(|| ctx.handler.run_active(conn, token, ctx.idle_park_delay)).await {
    RunOutcome::Idle(park) => SessionEnd::Parked(id, park),
    RunOutcome::Closed => SessionEnd::Closed(id),
  }
}

/// Rebuilds a resumed-connection view over one finished session request.
pub(super) fn park_to_resumed<D: TcpDriver, S>(
  id: u64,
  park: IdleParkReq<D, S>,
) -> ResumedConn<D, S> {
  ResumedConn {
    id,
    io: park.io,
    tls: park.tls,
    abort: park.abort,
    rx_prefix: Vec::new(),
    session: park.session,
  }
}
