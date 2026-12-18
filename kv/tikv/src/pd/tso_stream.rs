//! Persistent pipelined PD TSO bidirectional stream driver.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::Future,
  rc::{Rc, Weak},
};

use anydb_base::TimeoutKind;
use anydb_grpc::{GrpcChannel, GrpcError, GrpcReceiver, GrpcSender};
use anydb_kv_proto::{path, pdpb};
use hio::{
  Either, select,
  sync::{Notify, mpsc},
  time::{timeout_at, try_now_ns},
};

use super::{
  client_util::{check_header, is_leader_error, ts_alloc},
  tso::{TsoAlloc, TsoCfg},
};
use crate::error::{KvError, KvResult};

/// Deadline of one TSO request on the runtime clock.
#[inline]
fn now_ns() -> u64 {
  try_now_ns().unwrap_or(0)
}

/// Timeout reported when a TSO request outlives its configured deadline.
#[inline]
fn timeout_error() -> KvError {
  KvError::Timeout(TimeoutKind::Statement)
}

/// Retryable error reported when the leader changed and the stream was dropped.
#[inline]
fn stream_changed_error() -> KvError {
  KvError::Grpc(GrpcError::Unavailable)
}

/// One queued TSO batch request.
struct TsoCall {
  count: u32,
  tx: mpsc::Sender<KvResult<TsoAlloc>>,
  header: pdpb::RequestHeader,
  deadline_ns: u64,
  retried: bool,
}

/// Shared queue and leader epoch of the persistent TSO stream.
pub(super) struct TsoPipe {
  queue: RefCell<VecDeque<TsoCall>>,
  cfg: Cell<TsoCfg>,
  /// Bumped whenever the leader is refreshed; an older stream must be dropped.
  epoch: Cell<u64>,
  /// Number of leader refreshes currently in progress.
  refresh_cnt: Cell<u32>,
  notify: Notify,
}

impl TsoPipe {
  /// Creates a pipeline with the given configuration.
  pub(super) fn new(cfg: TsoCfg) -> Rc<Self> {
    Rc::new(Self {
      queue: RefCell::new(VecDeque::new()),
      cfg: Cell::new(cfg),
      epoch: Cell::new(0),
      refresh_cnt: Cell::new(0),
      notify: Notify::new(),
    })
  }

  /// Current pipeline configuration.
  #[inline]
  pub(super) fn cfg(&self) -> TsoCfg {
    self.cfg.get()
  }

  /// Replaces the pipeline configuration used by subsequent calls.
  #[inline]
  pub(super) fn set_cfg(&self, cfg: TsoCfg) {
    self.cfg.set(cfg);
  }

  /// Enqueues one TSO batch and wakes the resident driver.
  pub(super) fn enqueue(
    &self,
    count: u32,
    header: pdpb::RequestHeader,
  ) -> mpsc::Receiver<KvResult<TsoAlloc>> {
    let (tx, rx) = mpsc::channel(1);
    let timeout_ns = u64::try_from(self.cfg.get().rpc_timeout.as_nanos()).unwrap_or(u64::MAX);
    let deadline_ns = now_ns().saturating_add(timeout_ns);
    self.queue.borrow_mut().push_back(TsoCall {
      count,
      tx,
      header,
      deadline_ns,
      retried: false,
    });
    self.notify.notify_one();
    rx
  }

  /// Starts one leader refresh and wakes the driver to discard the old stream.
  ///
  /// The returned guard ends the refresh on drop, so cancelling a refresh future
  /// cannot leave the pipeline waiting forever.
  pub(super) fn begin_refresh(self: &Rc<Self>) -> RefreshGuard {
    self
      .refresh_cnt
      .set(self.refresh_cnt.get().saturating_add(1));
    self.epoch.set(self.epoch.get().saturating_add(1));
    self.notify.notify_one();
    RefreshGuard {
      pipe: Rc::clone(self),
    }
  }

  /// Ends one leader refresh and wakes the driver to reconnect.
  fn end_refresh(&self) {
    self
      .refresh_cnt
      .set(self.refresh_cnt.get().saturating_sub(1));
    self.notify.notify_one();
  }
}

/// Ends a leader refresh when dropped, including on cancellation.
pub(super) struct RefreshGuard {
  pipe: Rc<TsoPipe>,
}

impl Drop for RefreshGuard {
  fn drop(&mut self) {
    self.pipe.end_refresh();
  }
}

/// One persistent bidirectional TSO stream bound to a leader epoch.
struct TsoStream {
  sender: GrpcSender,
  receiver: GrpcReceiver,
  epoch: u64,
}

/// Operations the stream driver needs from the owning PD client.
pub(super) trait TsoHost: Sized + 'static {
  /// Current PD leader channel.
  fn tso_channel(&self) -> Rc<GrpcChannel>;
  /// Re-discovers the leader and reconnects the channel.
  fn tso_follow_leader(&self) -> impl Future<Output = KvResult<()>>;
}

/// Drives the persistent stream until the client owning `weak` is dropped.
pub(super) async fn drive<H: TsoHost>(weak: Weak<H>, pipe: Rc<TsoPipe>) {
  let mut stream: Option<TsoStream> = None;
  let mut inflight: VecDeque<TsoCall> = VecDeque::new();
  let mut open_retried = false;
  loop {
    // Drop a stream invalidated by an external leader refresh and requeue its
    // ordered in-flight calls once.
    let invalidated = stream
      .as_ref()
      .is_some_and(|stream| stream.epoch != pipe.epoch.get())
      || (stream.is_some() && pipe.refresh_cnt.get() > 0);
    if invalidated {
      stream = None;
      let retry_li = collect_retry(None, &mut inflight, &stream_changed_error());
      prepend_queue(&pipe, retry_li);
    }
    prune_queue(&pipe);
    if pipe.refresh_cnt.get() > 0 {
      let deadline = pipe.queue.borrow().front().map(|call| call.deadline_ns);
      match deadline {
        Some(deadline) => {
          let _ = timeout_at(deadline, pipe.notify.notified()).await;
        }
        None => pipe.notify.notified().await,
      }
      continue;
    }

    // Responses are ordered; a timed-out front request means the stream cannot
    // skip its frame, so discard the stream and clean the remaining calls.
    if inflight
      .front()
      .is_some_and(|call| call.deadline_ns <= now_ns())
    {
      stream = None;
      let timeout = timeout_error();
      if let Some(sent) = inflight.pop_front() {
        fail_call(sent, &timeout);
      }
      let retry_li = collect_retry(None, &mut inflight, &timeout);
      prepend_queue(&pipe, retry_li);
      continue;
    }

    if stream.is_none() {
      let has_call = pipe.queue.borrow().front().is_some();
      if !has_call {
        if inflight.is_empty() {
          open_retried = false;
          pipe.notify.notified().await;
          continue;
        }
        let retry_li = collect_retry(None, &mut inflight, &stream_changed_error());
        prepend_queue(&pipe, retry_li);
        continue;
      }
      let Some(host) = weak.upgrade() else {
        let error = KvError::RegionError("pd client closed");
        fail_queue(&pipe, &error);
        fail_inflight(&mut inflight, &error);
        return;
      };
      match host.tso_channel().bidi_stream(path::pd::TSO, &[]) {
        Ok((sender, receiver)) => {
          stream = Some(TsoStream {
            sender,
            receiver,
            epoch: pipe.epoch.get(),
          });
          open_retried = false;
        }
        Err(grpc_error) => {
          let error = KvError::from(grpc_error);
          if !open_retried {
            open_retried = true;
            if let Err(follow_error) = host.tso_follow_leader().await {
              fail_queue(&pipe, &follow_error);
              open_retried = false;
            }
          } else {
            fail_queue(&pipe, &error);
            open_retried = false;
          }
        }
      }
      continue;
    }

    // Send as many queued batches as the configured depth allows before
    // waiting for a response, keeping several round trips in flight.
    let depth = pipe.cfg.get().inflight_depth.max(1);
    let next_call = if inflight.len() < depth {
      let mut queue = pipe.queue.borrow_mut();
      queue.pop_front()
    } else {
      None
    };
    if let Some(call) = next_call {
      let req = pdpb::TsoRequest {
        header: Some(call.header.clone()),
        count: call.count,
        dc_location: String::new(),
      };
      let sent = {
        let Some(active) = stream.as_mut() else {
          prepend_call(&pipe, call);
          continue;
        };
        timeout_at(call.deadline_ns, active.sender.send_msg(&req)).await
      };
      match sent {
        Ok(Ok(())) => {
          inflight.push_back(call);
        }
        Ok(Err(grpc_error)) => {
          stream = None;
          let error = KvError::from(grpc_error);
          // `call` is newer than every in-flight request, so retry it after
          // them. Retrying it first would swap the two batches on the new
          // stream, handing the older caller the larger timestamp and making
          // the newer batch fail the monotonicity check downstream.
          inflight.push_back(call);
          let retry_li = collect_retry(None, &mut inflight, &error);
          retry_after_follow(&weak, &pipe, retry_li).await;
        }
        Err(_) => {
          stream = None;
          let timeout = timeout_error();
          fail_call(call, &timeout);
          let retry_li = collect_retry(None, &mut inflight, &timeout);
          prepend_queue(&pipe, retry_li);
        }
      }
      continue;
    }

    if inflight.is_empty() {
      pipe.notify.notified().await;
      continue;
    }

    // Race the next ordered response against new work, leader invalidation and
    // the earliest request deadline.
    let wait_deadline = {
      let front_inflight = inflight.front().map(|call| call.deadline_ns);
      let front_queue = pipe.queue.borrow().front().map(|call| call.deadline_ns);
      match (front_inflight, front_queue) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (Some(left), None) => Some(left),
        (None, Some(right)) => Some(right),
        (None, None) => None,
      }
    };
    let outcome = {
      let Some(active) = stream.as_mut() else {
        continue;
      };
      let wait = select(
        pipe.notify.notified(),
        active.receiver.recv_msg::<pdpb::TsoResponse>(),
      );
      match wait_deadline {
        Some(deadline) => timeout_at(deadline, wait).await.ok(),
        None => Some(wait.await),
      }
    };
    let Some(Either::Right(result)) = outcome else {
      continue;
    };
    handle_response(&weak, &pipe, &mut stream, &mut inflight, result).await;
  }
}

/// Validates one ordered response and completes or retries its request.
async fn handle_response<H: TsoHost>(
  weak: &Weak<H>,
  pipe: &Rc<TsoPipe>,
  stream: &mut Option<TsoStream>,
  inflight: &mut VecDeque<TsoCall>,
  result: Result<pdpb::TsoResponse, GrpcError>,
) {
  let Some(sent) = inflight.pop_front() else {
    // A response without a pending request breaks the ordered stream.
    *stream = None;
    return;
  };
  let response = match result {
    Ok(response) => response,
    Err(grpc_error) => {
      *stream = None;
      let error = KvError::from(grpc_error);
      let retry_li = collect_retry(Some(sent), inflight, &error);
      retry_after_follow(weak, pipe, retry_li).await;
      return;
    }
  };
  if let Err(error) = check_header(response.header.as_ref()) {
    *stream = None;
    if is_leader_error(&error) && !sent.retried {
      let retry_li = collect_retry(Some(sent), inflight, &error);
      retry_after_follow(weak, pipe, retry_li).await;
    } else {
      fail_call(sent, &error);
      let retry_li = collect_retry(None, inflight, &error);
      prepend_queue(pipe, retry_li);
    }
    return;
  }
  if response.count != sent.count {
    let error = KvError::RegionError("pd tso returned a short batch");
    *stream = None;
    fail_call(sent, &error);
    let retry_li = collect_retry(None, inflight, &error);
    prepend_queue(pipe, retry_li);
    return;
  }
  let Some(timestamp) = response.timestamp.as_ref() else {
    let error = KvError::RegionError("pd tso response missing timestamp");
    *stream = None;
    fail_call(sent, &error);
    let retry_li = collect_retry(None, inflight, &error);
    prepend_queue(pipe, retry_li);
    return;
  };
  match ts_alloc(timestamp) {
    Ok(alloc) => {
      let _ = sent.tx.try_send(Ok(alloc));
    }
    Err(error) => {
      *stream = None;
      fail_call(sent, &error);
      let retry_li = collect_retry(None, inflight, &error);
      prepend_queue(pipe, retry_li);
    }
  }
}

/// Follows the leader and either requeues or fails the given retry calls.
async fn retry_after_follow<H: TsoHost>(
  weak: &Weak<H>,
  pipe: &Rc<TsoPipe>,
  retry_li: VecDeque<TsoCall>,
) {
  if retry_li.is_empty() {
    return;
  }
  let Some(host) = weak.upgrade() else {
    let error = KvError::RegionError("pd client closed");
    fail_retry(retry_li, &error);
    return;
  };
  match host.tso_follow_leader().await {
    Ok(()) => prepend_queue(pipe, retry_li),
    Err(error) => fail_retry(retry_li, &error),
  }
}

/// Marks one request retried or fails it when its single retry was spent.
///
/// `sent` must be older than every call in `inflight`: retries are prepended
/// in the returned order, so newer calls belong behind older ones. A newer
/// call whose send failed is therefore appended to `inflight` before calling
/// with `sent = None`.
fn collect_retry(
  sent: Option<TsoCall>,
  inflight: &mut VecDeque<TsoCall>,
  error: &KvError,
) -> VecDeque<TsoCall> {
  let mut retry_li = VecDeque::new();
  for mut call in sent.into_iter().chain(inflight.drain(..)) {
    if call.tx.is_closed() {
      continue;
    }
    if call.retried {
      let _ = call.tx.try_send(Err(error.duplicate()));
    } else {
      call.retried = true;
      retry_li.push_back(call);
    }
  }
  retry_li
}

/// Prepends retried calls in front of newer queued calls, preserving order.
fn prepend_queue(pipe: &TsoPipe, retry_li: VecDeque<TsoCall>) {
  let mut queue = pipe.queue.borrow_mut();
  for call in retry_li.into_iter().rev() {
    queue.push_front(call);
  }
}

/// Puts one unsent call back at the front of the queue.
fn prepend_call(pipe: &TsoPipe, call: TsoCall) {
  pipe.queue.borrow_mut().push_front(call);
}

/// Drops closed or expired queued calls from the front of the queue.
fn prune_queue(pipe: &TsoPipe) {
  let now = now_ns();
  loop {
    let removed = {
      let mut queue = pipe.queue.borrow_mut();
      match queue.front() {
        None => return,
        Some(call) if call.tx.is_closed() || call.deadline_ns <= now => queue.pop_front(),
        Some(_) => return,
      }
    };
    let Some(call) = removed else {
      return;
    };
    let _ = call.tx.try_send(Err(timeout_error()));
  }
}

/// Sends one error to a request, ignoring a vanished caller.
#[inline]
fn fail_call(call: TsoCall, error: &KvError) {
  let _ = call.tx.try_send(Err(error.duplicate()));
}

/// Fails every queued request while leaving them drained.
fn fail_queue(pipe: &TsoPipe, error: &KvError) {
  let mut queue = pipe.queue.borrow_mut();
  while let Some(call) = queue.pop_front() {
    let _ = call.tx.try_send(Err(error.duplicate()));
  }
}

/// Fails every retried call with the same error category.
fn fail_retry(retry_li: VecDeque<TsoCall>, error: &KvError) {
  for call in retry_li {
    let _ = call.tx.try_send(Err(error.duplicate()));
  }
}

/// Fails every in-flight call with the same error category.
fn fail_inflight(inflight: &mut VecDeque<TsoCall>, error: &KvError) {
  while let Some(call) = inflight.pop_front() {
    let _ = call.tx.try_send(Err(error.duplicate()));
  }
}
