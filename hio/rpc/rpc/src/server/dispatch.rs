//! Transport-agnostic RPC server admission, cancellation, and dispatch core.

use std::{
  cell::{Cell, RefCell},
  future::Future,
  mem,
  pin::pin,
  rc::Rc,
  time::Duration,
};

use hio_ctrl::{DeadlineNs, ExecClock};
use hio_exec::{Either, select, sleep, spawn_local, timeout};
use hio_sync::{
  AbortSource, AbortToken, MAX_PERMIT, Notify, Semaphore, SemaphorePermit, acquire_pair,
  try_acquire_pair,
};
use hio_trait::Clock;
use ihash::{HashMap, HashMapExt};

use super::limits::{ServerLimits, ServerMetrics};
use crate::{
  conn::RpcStream,
  ctx::CallCtx,
  error::{ERR_CANCELED, ERR_DEADLINE_EXCEEDED, ERR_OVERLOADED, RpcErr, RpcResult},
  frame::{MsgKind, RpcFrame, read_rpc_frame_head, write_rpc_err_parts},
};

const DEFAULT_ERR_WRITE_TIMEOUT: Duration = Duration::from_secs(2);

/// Detached watch handle resolving when the peer resets a stream or closes the connection.
pub trait ResetWatcher {
  /// Waits until the peer resets the stream or closes the connection.
  fn wait(&self) -> impl Future<Output = ()>;
}

/// Bidirectional RPC stream supporting detached peer-reset watches and early-abort cleanup.
pub trait RpcServerStream: RpcStream {
  /// Detached reset watcher type produced by [`Self::reset_watcher`].
  type ResetWatch: ResetWatcher;
  /// RAII guard cleaning up unfinished directions if dispatch terminates early.
  type DropGuard;

  /// Creates a detached watcher that resolves when the peer resets this stream.
  fn reset_watcher(&self) -> Self::ResetWatch;

  /// Creates an RAII guard that aborts unfinished directions if dropped before completion.
  fn drop_guard(&self) -> Self::DropGuard;
}

/// Multiplexed server-side connection yielding incoming bidirectional RPC streams.
pub trait RpcAcceptConn: 'static {
  /// Concrete stream type accepted on this connection.
  type Stream: RpcServerStream + 'static;

  /// Accepts the next peer-initiated bidirectional stream.
  fn accept_bidi(&self) -> impl Future<Output = RpcResult<Self::Stream>>;
}

/// Transport-agnostic application handler invoked per incoming RPC stream of type `S`.
pub trait StreamRpcHandler<S: RpcStream> {
  /// Handles one RPC call (unary or streaming) over `stream`.
  fn handle(&self, ctx: CallCtx, first: RpcFrame, stream: S)
  -> impl Future<Output = RpcResult<()>>;
}

pub(crate) struct ServerState {
  limits: ServerLimits,
  pub(crate) read_sem: Semaphore,
  stream_sem: Semaphore,
  byte_sem: Semaphore,
  pub(crate) shutdown: AbortSource,
  inflight_streams: Cell<usize>,
  queued_streams: Cell<usize>,
  inflight_bytes: Cell<usize>,
  pub(crate) active_conn_tasks: Cell<usize>,
  pub(crate) conn_idle: Notify,
  stream_idle: Notify,
  rejected_expired: Cell<u64>,
  rejected_overloaded: Cell<u64>,
  canceled_mid_flight: Cell<u64>,
  handler_errors: Cell<u64>,
}

impl ServerState {
  pub(crate) fn new(limits: ServerLimits) -> Self {
    let read_cap = limits
      .max_inflight_streams
      .saturating_add(limits.max_queued_streams)
      .saturating_mul(2)
      .clamp(8, MAX_PERMIT);
    Self {
      limits,
      read_sem: Semaphore::new(read_cap),
      stream_sem: Semaphore::new(limits.max_inflight_streams.min(MAX_PERMIT)),
      byte_sem: Semaphore::new(limits.max_inflight_bytes.min(MAX_PERMIT)),
      shutdown: AbortSource::new(),
      inflight_streams: Cell::new(0),
      queued_streams: Cell::new(0),
      inflight_bytes: Cell::new(0),
      active_conn_tasks: Cell::new(0),
      conn_idle: Notify::new(),
      stream_idle: Notify::new(),
      rejected_expired: Cell::new(0),
      rejected_overloaded: Cell::new(0),
      canceled_mid_flight: Cell::new(0),
      handler_errors: Cell::new(0),
    }
  }

  pub(crate) fn metrics(&self) -> ServerMetrics {
    ServerMetrics {
      inflight_streams: self.inflight_streams.get(),
      queued_streams: self.queued_streams.get(),
      inflight_bytes: self.inflight_bytes.get(),
      active_conn_tasks: self.active_conn_tasks.get(),
      rejected_expired: self.rejected_expired.get(),
      rejected_overloaded: self.rejected_overloaded.get(),
      canceled_mid_flight: self.canceled_mid_flight.get(),
      handler_errors: self.handler_errors.get(),
    }
  }

  /// Wakes drain waiters once no admitted or queued stream remains.
  fn notify_stream_idle(&self) {
    if self.inflight_streams.get() == 0 && self.queued_streams.get() == 0 {
      self.stream_idle.notify_waiter_li();
    }
  }
}

/// Shared admission, cancellation, and per-connection dispatch engine.
#[derive(Clone)]
pub struct RpcServerCore {
  state: Rc<ServerState>,
}

impl RpcServerCore {
  /// Creates a dispatch engine with the supplied [`ServerLimits`].
  #[must_use]
  pub fn new(limits: ServerLimits) -> Self {
    Self {
      state: Rc::new(ServerState::new(limits)),
    }
  }

  /// Returns live admission, cancellation, and connection task counters.
  #[must_use]
  pub fn metrics(&self) -> ServerMetrics {
    self.state.metrics()
  }

  /// Spawns a connection accept loop dispatching accepted streams to `handler`.
  pub fn spawn_conn<C, H>(&self, conn: C, handler: H)
  where
    C: RpcAcceptConn,
    H: StreamRpcHandler<C::Stream> + Clone + 'static,
  {
    spawn_conn_task(&self.state, conn, handler);
  }

  /// Waits until every admitted and queued stream finishes, bounded by `budget`.
  pub async fn wait_drained(&self, budget: Duration) {
    let state = &self.state;
    let wait = async {
      loop {
        let mut wait = pin!(state.stream_idle.notified());
        wait.as_mut().enable();
        if state.inflight_streams.get() == 0 && state.queued_streams.get() == 0 {
          return;
        }
        wait.await;
      }
    };
    let _ = timeout(budget, wait).await;
  }

  /// Aborts active connection/stream tasks and waits until all connection tasks exit.
  pub async fn shutdown(&self) {
    self.state.shutdown.abort();
    self.state.read_sem.close();
    loop {
      let mut wait = pin!(self.state.conn_idle.notified());
      wait.as_mut().enable();
      if self.state.active_conn_tasks.get() == 0 {
        break;
      }
      wait.await;
    }
  }
}

struct PermitGuard<'a> {
  state: &'a ServerState,
  _stream: SemaphorePermit<'a>,
  _bytes: SemaphorePermit<'a>,
  bytes: usize,
}

impl<'a> PermitGuard<'a> {
  fn acquire(
    state: &'a ServerState,
    stream_permit: SemaphorePermit<'a>,
    byte_permit: SemaphorePermit<'a>,
    bytes: usize,
  ) -> Self {
    state.inflight_streams.set(state.inflight_streams.get() + 1);
    state.inflight_bytes.set(state.inflight_bytes.get() + bytes);
    Self {
      state,
      _stream: stream_permit,
      _bytes: byte_permit,
      bytes,
    }
  }
}

impl Drop for PermitGuard<'_> {
  fn drop(&mut self) {
    self
      .state
      .inflight_streams
      .set(self.state.inflight_streams.get().saturating_sub(1));
    self
      .state
      .inflight_bytes
      .set(self.state.inflight_bytes.get().saturating_sub(self.bytes));
    self.state.notify_stream_idle();
  }
}

struct QueueGuard<'a> {
  state: &'a ServerState,
}

impl<'a> QueueGuard<'a> {
  fn enter(state: &'a ServerState) -> Self {
    state.queued_streams.set(state.queued_streams.get() + 1);
    Self { state }
  }
}

impl Drop for QueueGuard<'_> {
  fn drop(&mut self) {
    self
      .state
      .queued_streams
      .set(self.state.queued_streams.get().saturating_sub(1));
    self.state.notify_stream_idle();
  }
}

type CancelMap = Rc<RefCell<HashMap<u64, AbortSource>>>;

struct CancelRegGuard {
  cancels: CancelMap,
  stream_id: u64,
}

impl Drop for CancelRegGuard {
  fn drop(&mut self) {
    self.cancels.borrow_mut().remove(&self.stream_id);
  }
}

struct ConnGuard {
  state: Rc<ServerState>,
  conn_abort: AbortSource,
  cancels: CancelMap,
}

impl Drop for ConnGuard {
  fn drop(&mut self) {
    self.conn_abort.abort();
    let cancels = mem::take(&mut *self.cancels.borrow_mut());
    for (_, source) in cancels {
      source.abort();
    }
    let rem = self.state.active_conn_tasks.get().saturating_sub(1);
    self.state.active_conn_tasks.set(rem);
    if rem == 0 {
      self.state.conn_idle.notify_one();
    }
  }
}

struct OwnedReadPermit {
  state: Rc<ServerState>,
}

impl Drop for OwnedReadPermit {
  fn drop(&mut self) {
    self.state.read_sem.add_permit(1);
  }
}

fn spawn_conn_task<C, H>(state: &Rc<ServerState>, conn: C, handler: H)
where
  C: RpcAcceptConn,
  H: StreamRpcHandler<C::Stream> + Clone + 'static,
{
  let state = Rc::clone(state);
  spawn_local(async move {
    let cancels = Rc::new(RefCell::new(HashMap::new()));
    let conn_abort = AbortSource::new();
    let conn_token = conn_abort.token();
    let shutdown_tok = state.shutdown.token();
    state
      .active_conn_tasks
      .set(state.active_conn_tasks.get() + 1);
    let _conn_guard = ConnGuard {
      state: Rc::clone(&state),
      conn_abort,
      cancels: Rc::clone(&cancels),
    };
    let head_timeout = state.limits.head_timeout;
    loop {
      let mut stream = match select(conn.accept_bidi(), shutdown_tok.aborted()).await {
        Either::Left(Ok(s)) => s,
        Either::Left(Err(_)) | Either::Right(()) => break,
      };
      // Bound concurrent per-stream header-read tasks before spawning so a
      // flood of silent streams cannot spawn unbounded tasks bypassing read_sem.
      let read_permit = match select(
        timeout(head_timeout, state.read_sem.acquire(1)),
        shutdown_tok.aborted(),
      )
      .await
      {
        Either::Left(Ok(Ok(permit))) => {
          permit.forget();
          OwnedReadPermit {
            state: Rc::clone(&state),
          }
        }
        Either::Left(Ok(Err(_))) | Either::Right(()) => {
          let _guard = stream.drop_guard();
          let _ = stream.reset(u64::from(ERR_CANCELED));
          break;
        }
        Either::Left(Err(_)) => {
          let _guard = stream.drop_guard();
          let _ = stream.reset(u64::from(ERR_OVERLOADED));
          continue;
        }
      };
      let h_inner = handler.clone();
      let st_inner = Rc::clone(&state);
      let cancels_inner = Rc::clone(&cancels);
      let token_inner = conn_token.clone();
      spawn_local(async move {
        let _ = select(
          dispatch_stream(h_inner, st_inner, cancels_inner, stream, read_permit),
          token_inner.aborted(),
        )
        .await;
      });
    }
  });
}

async fn dispatch_stream<S, H>(
  handler: H,
  state: Rc<ServerState>,
  cancels: CancelMap,
  mut stream: S,
  read_permit: OwnedReadPermit,
) where
  S: RpcServerStream,
  H: StreamRpcHandler<S>,
{
  let _drop_guard = stream.drop_guard();
  let max_frame = state.limits.max_frame_bytes;
  let head_timeout = state.limits.head_timeout;
  let head = {
    let _read_guard = read_permit;
    let Ok(Ok(Some(head))) =
      timeout(head_timeout, read_rpc_frame_head(&mut stream, max_frame)).await
    else {
      return;
    };
    head
  };
  let arrival = ExecClock.now_ns();
  if head.kind == MsgKind::Cancel {
    if head.payload_len == 8 {
      let mut target_buf = [0_u8; 8];
      if timeout(head_timeout, stream.recv_exact_into(&mut target_buf))
        .await
        .is_ok_and(|res| res.is_ok())
      {
        let target_id = u64::from_le_bytes(target_buf);
        if let Some(source) = cancels.borrow().get(&target_id) {
          source.abort();
          state
            .canceled_mid_flight
            .set(state.canceled_mid_flight.get() + 1);
        }
      }
    }
    return;
  }

  let deadline = head
    .timeout_ms
    .and_then(|ms| ms.checked_mul(1_000_000))
    .and_then(|ns| arrival.checked_add(ns))
    .map_or(DeadlineNs::EMPTY, DeadlineNs::at);
  if head.timeout_ms == Some(0) || deadline.is_expired(ExecClock.now_ns()) {
    state.rejected_expired.set(state.rejected_expired.get() + 1);
    let _ = send_err_with_timeout(
      &mut stream,
      head.service_id,
      head.method_id,
      ERR_DEADLINE_EXCEEDED,
      "deadline exceeded",
      head_timeout,
    )
    .await;
    return;
  }

  let cancel_source = AbortSource::new();
  let cancel_token = cancel_source.token();
  let stream_id = stream.id();
  cancels.borrow_mut().insert(stream_id, cancel_source);
  let _cancel_guard = CancelRegGuard {
    cancels: Rc::clone(&cancels),
    stream_id,
  };

  let reset_watch = stream.reset_watcher();
  let permit = match select(
    acquire_permit(&state, head.payload_len, deadline, &cancel_token),
    reset_watch.wait(),
  )
  .await
  {
    Either::Left(Ok(p)) => p,
    Either::Left(Err(RpcErr::Timeout)) => {
      state.rejected_expired.set(state.rejected_expired.get() + 1);
      let _ = send_err_with_timeout(
        &mut stream,
        head.service_id,
        head.method_id,
        ERR_DEADLINE_EXCEEDED,
        "deadline exceeded while queued",
        head_timeout,
      )
      .await;
      return;
    }
    Either::Left(Err(RpcErr::Canceled)) => {
      let _ = send_err_with_timeout(
        &mut stream,
        head.service_id,
        head.method_id,
        ERR_CANCELED,
        "canceled while queued",
        head_timeout,
      )
      .await;
      return;
    }
    Either::Left(Err(_)) => {
      state
        .rejected_overloaded
        .set(state.rejected_overloaded.get() + 1);
      let _ = send_err_with_timeout(
        &mut stream,
        head.service_id,
        head.method_id,
        ERR_OVERLOADED,
        "server overloaded",
        head_timeout,
      )
      .await;
      return;
    }
    Either::Right(()) => {
      state
        .canceled_mid_flight
        .set(state.canceled_mid_flight.get() + 1);
      return;
    }
  };

  // Re-check deadline right after admission so expired queued calls produce zero side effects.
  if deadline.is_expired(ExecClock.now_ns()) {
    drop(permit);
    state.rejected_expired.set(state.rejected_expired.get() + 1);
    let _ = send_err_with_timeout(
      &mut stream,
      head.service_id,
      head.method_id,
      ERR_DEADLINE_EXCEEDED,
      "deadline exceeded before dispatch",
      head_timeout,
    )
    .await;
    return;
  }
  if cancel_token.is_aborted() {
    drop(permit);
    let _ = send_err_with_timeout(
      &mut stream,
      head.service_id,
      head.method_id,
      ERR_CANCELED,
      "canceled before dispatch",
      head_timeout,
    )
    .await;
    return;
  }

  let payload = if head.payload_len > 0 {
    let body_timeout = match deadline.deadline_ns() {
      Some(_) => {
        let now = ExecClock.now_ns();
        let Some(rem) = deadline.remaining(now).filter(|rem| !rem.is_zero()) else {
          drop(permit);
          state.rejected_expired.set(state.rejected_expired.get() + 1);
          let _ = send_err_with_timeout(
            &mut stream,
            head.service_id,
            head.method_id,
            ERR_DEADLINE_EXCEEDED,
            "deadline exceeded before payload",
            head_timeout,
          )
          .await;
          return;
        };
        head_timeout.min(rem)
      }
      None => head_timeout,
    };
    match select(
      select(
        timeout(body_timeout, stream.recv_exact(head.payload_len)),
        cancel_token.aborted(),
      ),
      reset_watch.wait(),
    )
    .await
    {
      Either::Left(Either::Left(Ok(Ok(bytes)))) => bytes,
      Either::Left(Either::Left(Ok(Err(_)))) => {
        drop(permit);
        return;
      }
      Either::Left(Either::Left(Err(_))) => {
        drop(permit);
        if deadline.is_expired(ExecClock.now_ns()) {
          state.rejected_expired.set(state.rejected_expired.get() + 1);
          let _ = send_err_with_timeout(
            &mut stream,
            head.service_id,
            head.method_id,
            ERR_DEADLINE_EXCEEDED,
            "deadline exceeded reading payload",
            head_timeout,
          )
          .await;
        }
        return;
      }
      Either::Left(Either::Right(())) => {
        drop(permit);
        let _ = send_err_with_timeout(
          &mut stream,
          head.service_id,
          head.method_id,
          ERR_CANCELED,
          "canceled reading payload",
          head_timeout,
        )
        .await;
        return;
      }
      Either::Right(()) => {
        drop(permit);
        state
          .canceled_mid_flight
          .set(state.canceled_mid_flight.get() + 1);
        return;
      }
    }
  } else {
    Vec::new()
  };

  let first = head.into_frame(payload);
  let ctx = CallCtx::new_ns(deadline.deadline_ns(), cancel_token, first.idem_key);
  let mut reset_fut = pin!(reset_watch.wait());
  let mut handler_fut = pin!(handler.handle(ctx, first, stream));
  let mut reset_hit = false;
  let handler_res = match deadline.deadline_ns() {
    Some(_) => {
      let dur = deadline
        .remaining(ExecClock.now_ns())
        .unwrap_or(Duration::ZERO);
      let mut timeout_fut = pin!(sleep(dur));
      loop {
        if reset_hit {
          match select(handler_fut.as_mut(), timeout_fut.as_mut()).await {
            Either::Left(res) => break res,
            Either::Right(()) => {
              abort_stream_cancel(&cancels, stream_id);
              return;
            }
          }
        }
        match select(
          select(handler_fut.as_mut(), reset_fut.as_mut()),
          timeout_fut.as_mut(),
        )
        .await
        {
          Either::Left(Either::Left(res)) => break res,
          Either::Left(Either::Right(())) => {
            abort_stream_cancel(&cancels, stream_id);
            state
              .canceled_mid_flight
              .set(state.canceled_mid_flight.get() + 1);
            reset_hit = true;
          }
          Either::Right(()) => {
            abort_stream_cancel(&cancels, stream_id);
            return;
          }
        }
      }
    }
    None => loop {
      if reset_hit {
        break handler_fut.as_mut().await;
      }
      match select(handler_fut.as_mut(), reset_fut.as_mut()).await {
        Either::Left(res) => break res,
        Either::Right(()) => {
          abort_stream_cancel(&cancels, stream_id);
          state
            .canceled_mid_flight
            .set(state.canceled_mid_flight.get() + 1);
          reset_hit = true;
        }
      }
    },
  };
  if handler_res.is_err() {
    state.handler_errors.set(state.handler_errors.get() + 1);
  }
  drop(permit);
}

fn abort_stream_cancel(cancels: &CancelMap, stream_id: u64) {
  if let Some(source) = cancels.borrow().get(&stream_id) {
    source.abort();
  }
}

async fn acquire_permit<'a>(
  state: &'a ServerState,
  bytes: usize,
  deadline: DeadlineNs,
  cancel_token: &AbortToken,
) -> RpcResult<PermitGuard<'a>> {
  if bytes > state.limits.max_inflight_bytes {
    return Err(RpcErr::Overloaded);
  }
  if let Ok((sp, bp)) = try_acquire_pair(&state.stream_sem, 1, &state.byte_sem, bytes) {
    return Ok(PermitGuard::acquire(state, sp, bp, bytes));
  }
  if state.queued_streams.get() >= state.limits.max_queued_streams {
    return Err(RpcErr::Overloaded);
  }
  let rem = match deadline.deadline_ns() {
    Some(_) => {
      let now = ExecClock.now_ns();
      if deadline.is_expired(now) {
        return Err(RpcErr::Timeout);
      }
      deadline.remaining(now)
    }
    None => None,
  };
  let q_guard = QueueGuard::enter(state);
  let wait_fut = acquire_pair(&state.stream_sem, 1, &state.byte_sem, bytes);
  let res = match rem {
    Some(dur) => match select(select(wait_fut, sleep(dur)), cancel_token.aborted()).await {
      Either::Left(Either::Left(Ok((sp, bp)))) => Ok((sp, bp)),
      Either::Left(Either::Left(Err(_))) => Err(RpcErr::Overloaded),
      Either::Left(Either::Right(())) => Err(RpcErr::Timeout),
      Either::Right(()) => Err(RpcErr::Canceled),
    },
    None => match select(wait_fut, cancel_token.aborted()).await {
      Either::Left(Ok((sp, bp))) => Ok((sp, bp)),
      Either::Left(Err(_)) => Err(RpcErr::Overloaded),
      Either::Right(()) => Err(RpcErr::Canceled),
    },
  };
  drop(q_guard);
  let (sp, bp) = res?;
  Ok(PermitGuard::acquire(state, sp, bp, bytes))
}

async fn send_err_with_timeout<S: RpcStream>(
  stream: &mut S,
  service_id: u32,
  method_id: u32,
  code: u16,
  msg: &str,
  write_timeout: Duration,
) -> RpcResult<()> {
  match timeout(
    write_timeout,
    write_rpc_err_parts(stream, service_id, method_id, code, msg.as_bytes(), true),
  )
  .await
  {
    Ok(res) => res,
    Err(_) => Err(RpcErr::Timeout),
  }
}

/// Convenience helper sending an error response frame over any [`RpcStream`] with write timeout.
pub async fn send_rpc_err<S: RpcStream>(
  stream: &mut S,
  service_id: u32,
  method_id: u32,
  code: u16,
  msg: &str,
) -> RpcResult<()> {
  send_err_with_timeout(
    stream,
    service_id,
    method_id,
    code,
    msg,
    DEFAULT_ERR_WRITE_TIMEOUT,
  )
  .await
}
