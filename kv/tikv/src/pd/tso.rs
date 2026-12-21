//! Single-core TSO micro-batcher with in-flight pipelining and adaptive batching.

use core::mem::take;
use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  rc::Rc,
  time::Duration,
};

use anydb_base::Tso;
use hio::{
  Either, JoinHandle, select,
  chan::{TryRecvErr, oneshot::OneshotRx},
  sync::{Notify, TryRecvError, mpsc},
  time::{timeout_at, try_now_ns},
  try_spawn_local,
};

use crate::error::{KvError, KvResult};

/// Default number of batches concurrently in flight to PD.
const DEFAULT_INFLIGHT_DEPTH: usize = 2;
/// Upper bound of the RTT-derived batch collection window.
const DEFAULT_MAX_BATCH_WAIT: Duration = Duration::from_millis(10);
/// Deadline of one PD TSO RPC.
const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(5);
/// Message reported when a batch task disappears before answering.
const TXT_TASK_CLOSED: &str = "tso batch task closed";

/// Configuration shared by the TSO batcher and the PD TSO stream pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TsoCfg {
  /// Maximum number of batches allowed in flight at the same time.
  ///
  /// A value below two runs stop-and-wait; zero is normalized to one.
  pub inflight_depth: usize,
  /// Cap of the adaptive batch collection window measured from the first
  /// waiter of a batch.
  pub max_batch_wait: Duration,
  /// Deadline of one TSO request, covering stream setup, send and response.
  pub rpc_timeout: Duration,
}

impl TsoCfg {
  /// Default configuration with pipelining enabled.
  #[inline]
  pub const fn new() -> Self {
    Self {
      inflight_depth: DEFAULT_INFLIGHT_DEPTH,
      max_batch_wait: DEFAULT_MAX_BATCH_WAIT,
      rpc_timeout: DEFAULT_RPC_TIMEOUT,
    }
  }

  /// Sets the in-flight batch depth, normalizing zero to one.
  #[inline]
  pub const fn with_inflight_depth(mut self, depth: usize) -> Self {
    self.inflight_depth = if depth == 0 { 1 } else { depth };
    self
  }

  /// Sets the upper bound of the adaptive batch collection window.
  #[inline]
  pub const fn with_max_batch_wait(mut self, wait: Duration) -> Self {
    self.max_batch_wait = wait;
    self
  }

  /// Sets the deadline of one TSO request.
  #[inline]
  pub const fn with_rpc_timeout(mut self, timeout: Duration) -> Self {
    self.rpc_timeout = timeout;
    self
  }
}

impl Default for TsoCfg {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// One TSO allocation returned by PD.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TsoAlloc {
  /// Physical millisecond component.
  pub physical: u64,
  /// Logical counter after the last allocated timestamp.
  pub logical_end: u64,
  /// Suffix bits PD reserved for the batch.
  pub suffix_bit: u32,
}

/// Source of monotonically increasing TSO batches.
pub trait TsoSource {
  /// Allocates `count` consecutive timestamps in one PD round trip.
  fn tso_batch(&self, count: u32) -> impl Future<Output = KvResult<TsoAlloc>>;

  /// Enqueues one batch synchronously onto a FIFO pipeline, preventing
  /// executor scheduling from reordering submissions before they enter the
  /// ordered PD stream.
  fn try_enqueue_tso_batch(
    &self,
    _count: u32,
  ) -> Option<KvResult<mpsc::Receiver<KvResult<TsoAlloc>>>> {
    None
  }

  /// Enqueues one batch synchronously onto a lock-free cross-core FIFO ring.
  ///
  /// Returning `None` lets the batcher fall back to the async path when the
  /// ring is under backpressure.
  fn try_enqueue_tso_batch_oneshot(
    &self,
    _count: u32,
  ) -> Option<OneshotRx<KvResult<TsoAlloc>>> {
    None
  }
}

impl<T: TsoSource + ?Sized> TsoSource for Rc<T> {
  async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    (**self).tso_batch(count).await
  }

  fn try_enqueue_tso_batch(
    &self,
    count: u32,
  ) -> Option<KvResult<mpsc::Receiver<KvResult<TsoAlloc>>>> {
    (**self).try_enqueue_tso_batch(count)
  }

  fn try_enqueue_tso_batch_oneshot(&self, count: u32) -> Option<OneshotRx<KvResult<TsoAlloc>>> {
    (**self).try_enqueue_tso_batch_oneshot(count)
  }
}

/// Waiter channel of one queued timestamp request.
type Waiter = mpsc::Sender<KvResult<u64>>;

/// Result channel of one dispatched batch, either the legacy mpsc receiver
/// returned by [`TsoSource::try_enqueue_tso_batch`] or the lock-free oneshot
/// receiver used by the cross-core TSO mesh.
enum BatchResultRx {
  Mpsc(mpsc::Receiver<KvResult<TsoAlloc>>),
  Oneshot(OneshotRx<KvResult<TsoAlloc>>),
}

impl BatchResultRx {
  fn try_recv(&mut self) -> Option<KvResult<TsoAlloc>> {
    match self {
      Self::Mpsc(rx) => match rx.try_recv() {
        Ok(result) => Some(result),
        Err(TryRecvError::Empty) => None,
        Err(TryRecvError::Closed) => Some(Err(KvError::RegionError(TXT_TASK_CLOSED))),
      },
      Self::Oneshot(rx) => match rx.try_recv() {
        Ok(result) => Some(result),
        Err(TryRecvErr::Empty) => None,
        Err(TryRecvErr::Closed) => Some(Err(KvError::RegionError(TXT_TASK_CLOSED))),
      },
    }
  }

  async fn recv(&mut self) -> Option<KvResult<TsoAlloc>> {
    match self {
      Self::Mpsc(rx) => rx.recv().await,
      Self::Oneshot(rx) => (&mut *rx).await.ok(),
    }
  }
}

/// One dispatched batch waiting for its source call to finish.
struct InflightBatch {
  start_ns: Option<u64>,
  result_rx: BatchResultRx,
  waiter_li: Vec<Waiter>,
}

/// State shared by every clone of one [`TsoBatcher`].
struct BatchState<S> {
  source: S,
  cfg: TsoCfg,
  pending: RefCell<Vec<Waiter>>,
  /// Wakes the resident drainer; the task owns its own handle so it never
  /// keeps the batch state alive across the wait.
  notify: Rc<Notify>,
  last: Cell<u64>,
  estimated_rtt_ns: Cell<u64>,
}

/// Monotonic runtime clock in nanoseconds, or `None` without an executor.
#[inline]
fn now_ns() -> Option<u64> {
  try_now_ns().ok()
}

impl<S: TsoSource + 'static> BatchState<S> {
  /// Drains every waiter currently queued until the batcher becomes idle.
  ///
  /// A single resident drainer consumes one ordered stream instead of opening
  /// an independent stream per concurrent caller. Independent streams allocate
  /// from unrelated PD allocators and can answer with lower timestamps, which
  /// used to surface as `pd tso non-monotonic timestamp`. Up to the configured
  /// depth of batches may be in flight at once, and their completions are
  /// delivered strictly in dispatch order so timestamps stay monotonic.
  async fn drive_once(self: &Rc<Self>) {
    let depth = self.cfg.inflight_depth.max(1);
    let mut inflight: VecDeque<InflightBatch> = VecDeque::new();
    let mut draft: Vec<Waiter> = Vec::new();
    let mut collect_deadline: Option<u64> = None;
    loop {
      // Deliver completed batches in dispatch order. A later batch that
      // finished first stays buffered in its own channel until its turn.
      while !inflight.is_empty() {
        let ready = inflight
          .front_mut()
          .and_then(|front| front.result_rx.try_recv());
        let Some(result) = ready else {
          break;
        };
        let Some(front) = inflight.pop_front() else {
          break;
        };
        if let (Some(start), Some(end)) = (front.start_ns, now_ns()) {
          self.record_rtt(end.saturating_sub(start));
        }
        self.deliver(front.waiter_li, result);
      }

      // Start collecting a new batch whenever there is room in flight.
      // Only wait for the adaptive batch window when a batch is already in
      // flight and multiple waiters are queued; an idle queue dispatches the
      // first request immediately without artificial RTT delay.
      if draft.is_empty() && collect_deadline.is_none() && inflight.len() < depth {
        draft = self.take_pending();
        if !inflight.is_empty() && draft.len() > 1 {
          let window = self.batch_window_ns();
          if window > 0 {
            collect_deadline = now_ns().map(|now| now.saturating_add(window));
          }
        }
      }
      if collect_deadline.is_some() {
        let more = self.take_pending();
        draft.extend(more);
        match collect_deadline.zip(now_ns()) {
          Some((deadline, now)) if !inflight.is_empty() && now < deadline => {}
          _ => collect_deadline = None,
        }
      }

      // Dispatch a complete batch; filter callers cancelled while collecting.
      if !draft.is_empty() && collect_deadline.is_none() && inflight.len() < depth {
        let more = self.take_pending();
        draft.extend(more);
        let mut waiter_li = take(&mut draft);
        waiter_li.retain(|waiter| !waiter.is_closed());
        if !waiter_li.is_empty() {
          self.dispatch(&mut inflight, waiter_li).await;
          continue;
        }
      }

      if draft.is_empty() && collect_deadline.is_none() && inflight.is_empty() {
        return;
      }

      let has_inflight = !inflight.is_empty();
      let deadline = collect_deadline;
      if has_inflight {
        let outcome = {
          let Some(front) = inflight.front_mut() else {
            continue;
          };
          let wait = async { select(self.notify.notified(), front.result_rx.recv()).await };
          match deadline {
            Some(deadline) => timeout_at(deadline, wait).await.ok(),
            None => Some(wait.await),
          }
        };
        match outcome {
          None => continue,
          Some(Either::Left(())) => continue,
          Some(Either::Right(result)) => {
            let Some(front) = inflight.pop_front() else {
              continue;
            };
            if let (Some(start), Some(end)) = (front.start_ns, now_ns()) {
              self.record_rtt(end.saturating_sub(start));
            }
            let result = result.unwrap_or(Err(KvError::RegionError(TXT_TASK_CLOSED)));
            self.deliver(front.waiter_li, result);
            continue;
          }
        }
      }
      if let Some(deadline) = deadline {
        // The final collection absorb runs at the deadline; interim wakeups
        // only drain pending waiters into the existing draft.
        let _ = timeout_at(deadline, self.notify.notified()).await;
        continue;
      }
      // No pending, no draft and nothing in flight: the outer resident loop
      // parks on the notification instead of keeping this strong state alive.
      return;
    }
  }

  /// Takes every queued waiter, dropping callers that already cancelled.
  fn take_pending(&self) -> Vec<Waiter> {
    let mut waiter_li = take(&mut *self.pending.borrow_mut());
    waiter_li.retain(|waiter| !waiter.is_closed());
    waiter_li
  }

  /// Dispatches one batch concurrently without awaiting its completion.
  async fn dispatch(
    self: &Rc<Self>,
    inflight: &mut VecDeque<InflightBatch>,
    waiter_li: Vec<Waiter>,
  ) {
    let count = u32::try_from(waiter_li.len()).unwrap_or(u32::MAX);
    if let Some(result_rx) = self.source.try_enqueue_tso_batch_oneshot(count) {
      inflight.push_back(InflightBatch {
        start_ns: now_ns(),
        result_rx: BatchResultRx::Oneshot(result_rx),
        waiter_li,
      });
      return;
    }
    if let Some(enqueued) = self.source.try_enqueue_tso_batch(count) {
      match enqueued {
        Ok(result_rx) => {
          inflight.push_back(InflightBatch {
            start_ns: now_ns(),
            result_rx: BatchResultRx::Mpsc(result_rx),
            waiter_li,
          });
        }
        Err(error) => self.deliver(waiter_li, Err(error)),
      }
      return;
    }
    let (result_tx, result_rx) = mpsc::channel(1);
    let task_state = Rc::clone(self);
    let task_tx = result_tx.clone();
    let start_ns = now_ns();
    let spawned = try_spawn_local(async move {
      let result = task_state.source.tso_batch(count).await;
      let _ = task_tx.try_send(result);
    });
    match spawned {
      Ok(handle) => {
        handle.detach();
        inflight.push_back(InflightBatch {
          start_ns,
          result_rx: BatchResultRx::Mpsc(result_rx),
          waiter_li,
        });
      }
      Err(_) => {
        // No local executor: run inline so a timestamp never waits for a task
        // that cannot run.
        let result = self.source.tso_batch(count).await;
        if let (Some(start), Some(end)) = (start_ns, now_ns()) {
          self.record_rtt(end.saturating_sub(start));
        }
        self.deliver(waiter_li, result);
      }
    }
  }

  /// Updates the smoothed RTT estimate used by the adaptive batch window.
  fn record_rtt(&self, sample_ns: u64) {
    if sample_ns == 0 {
      return;
    }
    let old = self.estimated_rtt_ns.get();
    let next = if old == 0 {
      sample_ns
    } else {
      old.saturating_mul(3).saturating_add(sample_ns) / 4
    };
    self.estimated_rtt_ns.set(next);
  }

  /// Adaptive batch window derived from the measured RTT and in-flight depth.
  ///
  /// Mirrors PD's `goalBatchTime = estimatedRTT / rpcConcurrency`: batches are
  /// spaced so the configured number of round trips overlap on one stream.
  fn batch_window_ns(&self) -> u64 {
    let depth = self.cfg.inflight_depth.max(1);
    if depth <= 1 {
      return 0;
    }
    let estimated = self.estimated_rtt_ns.get();
    if estimated == 0 {
      return 0;
    }
    let goal = estimated / depth as u64;
    let cap = u64::try_from(self.cfg.max_batch_wait.as_nanos()).unwrap_or(u64::MAX);
    goal.min(cap)
  }

  /// Delivers one completed allocation to every waiter of its batch.
  fn deliver(&self, waiter_li: Vec<Waiter>, result: KvResult<TsoAlloc>) {
    match result {
      Ok(alloc) => self.assign(waiter_li, alloc),
      Err(error) => {
        // Every waiter must see the real failure kind: a deadline stays a
        // deadline, a gRPC category stays that category, and a base error keeps
        // its SQLSTATE instead of collapsing into a region error.
        for tx in waiter_li {
          let _ = tx.try_send(Err(error.duplicate()));
        }
      }
    }
  }

  /// Assigns consecutive timestamps of one allocation to its waiters.
  fn assign(&self, waiter_li: Vec<Waiter>, alloc: TsoAlloc) {
    let Some(step) = 1u64.checked_shl(alloc.suffix_bit) else {
      for tx in waiter_li {
        let _ = tx.try_send(Err(KvError::RegionError("pd tso suffix overflow")));
      }
      return;
    };
    let total = waiter_li.len() as u64;
    for (idx, tx) in waiter_li.into_iter().enumerate() {
      let back = total - 1 - idx as u64;
      let logical_opt = back
        .checked_mul(step)
        .and_then(|delta| alloc.logical_end.checked_sub(delta));
      let Some(logical) = logical_opt else {
        let _ = tx.try_send(Err(KvError::RegionError("pd tso logical underflow")));
        continue;
      };
      let ts = match Tso::compose(alloc.physical, logical) {
        Ok(tso) if tso.get() > self.last.get() => {
          let raw = tso.get();
          self.last.set(raw);
          raw
        }
        Ok(_) => {
          let _ = tx.try_send(Err(KvError::RegionError("pd tso non-monotonic timestamp")));
          continue;
        }
        Err(_) => {
          let _ = tx.try_send(Err(KvError::RegionError("pd tso overflow")));
          continue;
        }
      };
      let _ = tx.try_send(Ok(ts));
    }
  }
}

/// Owns the resident drainer task so the last [`TsoBatcher`] clone stops it.
///
/// The task itself only holds a `Weak` reference to [`BatchState`], so a
/// dropped batch state is collected immediately while the task is parked. The
/// guard cancels the task on drop instead of leaving it resident forever.
pub(super) struct TsoGuard {
  task: RefCell<Option<JoinHandle<()>>>,
}

impl TsoGuard {
  pub(super) fn new() -> Self {
    Self {
      task: RefCell::new(None),
    }
  }

  /// Installs the drainer handle unless one is already resident.
  pub(super) fn install(&self, handle: JoinHandle<()>) {
    *self.task.borrow_mut() = Some(handle);
  }

  /// Whether the resident drainer already runs.
  #[inline]
  pub(super) fn started(&self) -> bool {
    self.task.borrow().is_some()
  }
}

impl Drop for TsoGuard {
  fn drop(&mut self) {
    if let Some(task) = self.task.get_mut().take() {
      task.cancel();
    }
  }
}

/// Micro-batcher turning every pending `tso()` call into pipelined RPCs.
pub struct TsoBatcher<S> {
  state: Rc<BatchState<S>>,
  guard: Rc<TsoGuard>,
}

impl<S: TsoSource + 'static> TsoBatcher<S> {
  /// Creates a batcher over `source` with the default configuration.
  pub fn new(source: S) -> Self {
    Self::with_cfg(source, TsoCfg::default())
  }

  /// Creates a batcher over `source` with an explicit configuration.
  pub fn with_cfg(source: S, cfg: TsoCfg) -> Self {
    Self {
      state: Rc::new(BatchState {
        source,
        cfg,
        pending: RefCell::new(Vec::new()),
        notify: Rc::new(Notify::new()),
        last: Cell::new(0),
        estimated_rtt_ns: Cell::new(0),
      }),
      guard: Rc::new(TsoGuard::new()),
    }
  }

  /// Requests one timestamp, coalescing with every concurrent caller.
  pub async fn tso(&self) -> KvResult<u64> {
    let (tx, mut rx) = mpsc::channel(1);
    self.state.pending.borrow_mut().push(tx);
    let mut resident = self.guard.started();
    if !resident {
      // The drainer inherits the caller's scheduling group, so it is polled in
      // the same ring as the tasks it serves. It upgrades the weak state only
      // while draining, so dropping the last `TsoBatcher` never leaves the
      // resident task holding the source alive.
      let notify = Rc::clone(&self.state.notify);
      let weak = Rc::downgrade(&self.state);
      if let Ok(handle) = try_spawn_local(async move {
        loop {
          notify.notified().await;
          let Some(state) = weak.upgrade() else {
            return;
          };
          state.drive_once().await;
        }
      }) {
        self.guard.install(handle);
        resident = true;
      }
    }
    self.state.notify.notify_one();
    if !resident {
      // No local executor: drain on the calling task so a timestamp is never
      // left waiting for a task that cannot run.
      self.state.drive_once().await;
    }
    match rx.recv().await {
      Some(result) => result,
      None => Err(KvError::RegionError("tso batcher closed")),
    }
  }

  /// Last timestamp handed to a caller.
  #[inline]
  pub fn last_ts(&self) -> u64 {
    self.state.last.get()
  }

  /// Current smoothed RTT estimate in nanoseconds, zero before the first batch.
  #[inline]
  pub fn estimated_rtt_ns(&self) -> u64 {
    self.state.estimated_rtt_ns.get()
  }
}

impl<S> Clone for TsoBatcher<S> {
  fn clone(&self) -> Self {
    Self {
      state: Rc::clone(&self.state),
      guard: Rc::clone(&self.guard),
    }
  }
}
