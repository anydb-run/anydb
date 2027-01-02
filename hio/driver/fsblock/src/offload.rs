//! OS-agnostic bounded blocking offload worker pool over [`SpscWorkerChannel`].
//!
//! Submission is admitted by a bounded budget per loop with a dedicated close
//! reservation (`OffloadQuota::Close`), so a stalled blocking call never starves
//! handle closes or accumulates unbounded queued jobs. The worker thread starts
//! lazily on the first submitted job and is joined with a bounded wait at
//! teardown; a worker still blocked past `DROP_JOIN_WAIT` is detached and its
//! orphan payloads are leaked so in-flight handles remain valid.

use core::{any::Any, mem, sync::atomic::AtomicU32, task::Waker};
use std::{
  cell::RefCell,
  io,
  panic::{AssertUnwindSafe, catch_unwind},
  rc::Rc,
  sync::Arc,
  thread::{self, JoinHandle},
  time::Duration,
};

use hio_queue::{PermitQuota, PermitWaiter, SpscWorkerChannel};
use hio_trait::{AuxDrain, IoError, IoResult, RemoteWake};

use crate::worker_exit::{WorkerExitGuard, join_worker_exit};

mod future;

use future::OffloadFuture;

/// Jobs one loop keeps in flight on the offload worker, closes included.
pub const OFFLOAD_INFLIGHT_MAX: usize = 256;

/// Part of [`OFFLOAD_INFLIGHT_MAX`] reserved for handle closes.
pub const CLOSE_INFLIGHT_MAX: usize = 16;

/// Part of [`OFFLOAD_INFLIGHT_MAX`] the ordinary submit path may use.
pub const JOB_INFLIGHT_MAX: usize = OFFLOAD_INFLIGHT_MAX - CLOSE_INFLIGHT_MAX;

/// Admission budget one offload job draws on.
#[derive(Clone, Copy)]
pub enum OffloadQuota {
  /// Ordinary submission sharing [`JOB_INFLIGHT_MAX`].
  Job,
  /// Handle close drawing on the reserve of [`CLOSE_INFLIGHT_MAX`].
  Close,
}

/// Message returned when the offload worker no longer accepts a job.
const TXT_WORKER_STOPPED: &str = "offload worker stopped";

/// Message recorded when an offload job panicked.
const TXT_OFFLOAD_PANICKED: &str = "offload worker panicked";

/// Message returned when an offload result has an unexpected type.
const TXT_RESULT_MISMATCH: &str = "offload result type mismatch";

/// Time teardown waits for the worker before detaching it from a parked call.
const DROP_JOIN_WAIT: Duration = Duration::from_millis(if cfg!(test) { 25 } else { 500 });

/// Result one offload job produced on the worker.
type JobOutcome = Result<Box<dyn Any + Send>, IoError>;

/// Outcome, displaced waker, and inherited permit waker returned by `abandon`.
type AbandonOutcome = (Option<JobOutcome>, Option<Waker>, Option<Waker>);

/// Worker-side body of one offload job.
type JobRun = Box<dyn FnOnce() -> JobOutcome + Send>;

/// Wraps `f` into the worker-side body of one offload job.
fn job_run<T: Send + 'static>(f: impl FnOnce() -> IoResult<T> + Send + 'static) -> JobRun {
  Box::new(move || f().map(|value| Box::new(value) as Box<dyn Any + Send>))
}

/// One job handed to the offload worker.
struct OffloadJob {
  /// Slot the completion belongs to.
  id: usize,
  /// Work the worker runs.
  run: JobRun,
}

/// One finished job waiting for the loop to harvest it.
struct OffloadDone {
  /// Slot the completion belongs to.
  id: usize,
  /// Outcome the worker produced.
  outcome: JobOutcome,
}

/// Bidirectional lock-free job pipe shared with the worker.
type JobPipe = SpscWorkerChannel<OffloadJob, OffloadDone>;

/// Result and waker of one reserved slot.
struct Slot {
  /// Budget the job of this slot was admitted under.
  quota: OffloadQuota,
  /// Outcome once the job reported it.
  outcome: Option<JobOutcome>,
  /// Task waiting for the outcome.
  waker: Option<Waker>,
  /// Payload of a cancelled future, kept alive until its completion.
  orphan: Option<Box<dyn Any>>,
}

impl Slot {
  /// Creates a slot admitted under `quota`, without an outcome or a waiter.
  #[inline]
  fn new(quota: OffloadQuota) -> Self {
    Self {
      quota,
      outcome: None,
      waker: None,
      orphan: None,
    }
  }
}

/// Loop-side state of the offload worker.
struct OffloadState {
  /// Slot of each identifier, empty while the identifier is free.
  slot_li: Vec<Option<Slot>>,
  /// Free identifiers ready for reuse.
  free_li: Vec<usize>,
  /// Slots currently owned by a caller.
  live_cnt: usize,
  /// Payloads waiting for a completion.
  orphan_cnt: usize,
  /// Admission budget of the ordinary submit path.
  job_quota: PermitQuota,
  /// Admission budget reserved for handle closes.
  close_quota: PermitQuota,
  /// Waker list of the last harvest, reused by the next one.
  waker_buf: Vec<Waker>,
  /// Payload list of the last harvest, reused by the next one.
  release_buf: Vec<Box<dyn Any>>,
}

impl OffloadState {
  /// Creates the empty loop-side state.
  #[inline]
  fn new() -> Self {
    Self {
      slot_li: Vec::new(),
      free_li: Vec::new(),
      live_cnt: 0,
      orphan_cnt: 0,
      job_quota: PermitQuota::new(JOB_INFLIGHT_MAX),
      close_quota: PermitQuota::new(CLOSE_INFLIGHT_MAX),
      waker_buf: Vec::new(),
      release_buf: Vec::new(),
    }
  }

  /// Budget `quota` draws on.
  #[inline]
  fn quota_mut(&mut self, quota: OffloadQuota) -> &mut PermitQuota {
    match quota {
      OffloadQuota::Job => &mut self.job_quota,
      OffloadQuota::Close => &mut self.close_quota,
    }
  }

  /// Admits one submitter of `quota`, reporting whether it may post its job.
  fn admit(
    &mut self,
    quota: OffloadQuota,
    waiter: &mut Option<u64>,
    waker: &Waker,
  ) -> (bool, Option<Waker>) {
    let budget = self.quota_mut(quota);
    if budget.take(waiter) {
      return (true, None);
    }
    (false, budget.park(waiter, waker))
  }

  /// Drops the queue entry `id` of a cancelled submitter.
  fn drop_waiter(&mut self, quota: OffloadQuota, id: u64) -> (Option<PermitWaiter>, Option<Waker>) {
    let budget = self.quota_mut(quota);
    let removed = budget.give_up(id);
    (removed, budget.hand_out())
  }

  /// Reserves one slot under `quota` and reports its identifier.
  fn alloc(&mut self, quota: OffloadQuota) -> usize {
    let id = match self.free_li.pop() {
      Some(id) => id,
      None => {
        self.slot_li.push(None);
        self.slot_li.len() - 1
      }
    };
    self.slot_li[id] = Some(Slot::new(quota));
    self.live_cnt += 1;
    id
  }

  /// Returns `id` to the free list and reports whether it was live, together
  /// with the waker of the submitter that inherited the released permit.
  fn release(&mut self, id: usize) -> (bool, Option<Waker>) {
    let Some(entry) = self.slot_li.get_mut(id) else {
      return (false, None);
    };
    let Some(slot) = entry.take() else {
      return (false, None);
    };
    self.live_cnt -= 1;
    self.free_li.push(id);
    let notify = self.quota_mut(slot.quota).release();
    (true, notify)
  }

  /// Reports whether `id` still names a reserved slot.
  #[inline]
  fn is_live(&self, id: usize) -> bool {
    matches!(self.slot_li.get(id), Some(Some(_)))
  }

  /// Takes the outcome of `id` and releases the slot.
  fn take_outcome(&mut self, id: usize) -> (Option<JobOutcome>, Option<Waker>) {
    let Some(outcome) = self
      .slot_li
      .get_mut(id)
      .and_then(Option::as_mut)
      .and_then(|slot| slot.outcome.take())
    else {
      return (None, None);
    };
    let (_, notify) = self.release(id);
    (Some(outcome), notify)
  }

  /// Parks `waker` until the outcome of `id` arrives.
  fn park_waker(&mut self, id: usize, waker: &Waker) -> Option<Waker> {
    let slot = self.slot_li.get_mut(id).and_then(Option::as_mut)?;
    match &slot.waker {
      Some(cur) if cur.will_wake(waker) => None,
      _ => slot.waker.replace(waker.clone()),
    }
  }

  /// Settles the slot of a cancelled future in one borrow.
  fn abandon<O: 'static>(&mut self, id: usize, owner: O) -> AbandonOutcome {
    let Some(slot) = self.slot_li.get_mut(id).and_then(Option::as_mut) else {
      return (None, None, None);
    };
    let (outcome, displaced, first_orphan) = match slot.outcome.take() {
      Some(outcome) => (Some(outcome), None, false),
      None => {
        let first_orphan = slot.orphan.is_none();
        slot.orphan = Some(Box::new(owner));
        (None, slot.waker.take(), first_orphan)
      }
    };
    if outcome.is_some() {
      let (_, notify) = self.release(id);
      return (outcome, displaced, notify);
    }
    if first_orphan {
      self.orphan_cnt += 1;
    }
    (None, displaced, None)
  }

  /// Publishes one outcome to its slot.
  fn complete(
    &mut self,
    id: usize,
    outcome: JobOutcome,
    waker_li: &mut Vec<Waker>,
    release_li: &mut Vec<Box<dyn Any>>,
  ) -> bool {
    let Some(slot) = self.slot_li.get_mut(id).and_then(Option::as_mut) else {
      return false;
    };
    let orphan = match slot.orphan.take() {
      Some(orphan) => Some(orphan),
      None => {
        slot.outcome = Some(outcome);
        if let Some(waker) = slot.waker.take() {
          waker_li.push(waker);
        }
        return true;
      }
    };
    if let Some(orphan) = orphan {
      self.orphan_cnt -= 1;
      let (_, notify) = self.release(id);
      if let Some(notify) = notify {
        waker_li.push(notify);
      }
      release_li.push(orphan);
      if let Ok(value) = outcome {
        release_li.push(value);
      }
    }
    true
  }
}

/// Lazily started single-thread worker pool over [`SpscWorkerChannel`] and [`PermitQuota`].
pub struct OffloadPool<W: RemoteWake + Clone + Send + 'static> {
  /// Bidirectional SPSC job and completion channel shared with the worker.
  pipe: Arc<JobPipe>,
  /// Exit notification word set before the worker thread returns or unwinds.
  exit_bell: Arc<AtomicU32>,
  /// Slots and payloads owned by the loop.
  state: RefCell<OffloadState>,
  /// Worker thread, created on demand and joined when the loop shuts down.
  worker: RefCell<Option<JoinHandle<()>>>,
  /// Thread name used when spawning the lazy worker.
  worker_name: &'static str,
  /// Platform-specific worker initialization hook (e.g. thread QoS).
  on_worker_start: fn(),
  /// Wake handle the worker rings after a job.
  wake: W,
}

impl<W: RemoteWake + Clone + Send + 'static> OffloadPool<W> {
  /// Creates the loop-side handle without starting the worker thread.
  pub fn new(wake: W, worker_name: &'static str, on_worker_start: fn()) -> Rc<Self> {
    Rc::new(Self {
      pipe: Arc::new(JobPipe::new()),
      exit_bell: Arc::new(AtomicU32::new(0)),
      state: RefCell::new(OffloadState::new()),
      worker: RefCell::new(None),
      worker_name,
      on_worker_start,
      wake,
    })
  }

  /// Starts the worker thread when the handle owns none yet.
  fn ensure_worker(&self) -> IoResult<()> {
    let mut worker = self.worker.borrow_mut();
    if worker.is_some() {
      return Ok(());
    }
    if self.pipe.is_closed() {
      return Err(offload_stopped());
    }
    let job_pipe = Arc::clone(&self.pipe);
    let exit_bell = Arc::clone(&self.exit_bell);
    let wake = self.wake.clone();
    let on_start = self.on_worker_start;
    let spawned = thread::Builder::new()
      .name(self.worker_name.into())
      .spawn(move || {
        let _exit = WorkerExitGuard(&exit_bell);
        on_start();
        worker_loop(&job_pipe, &wake);
      })?;
    *worker = Some(spawned);
    Ok(())
  }

  /// Hands one job to the worker and returns its future.
  fn submit<O: 'static, T: Send + 'static>(
    self: &Rc<Self>,
    owner: O,
    f: impl FnOnce() -> IoResult<T> + Send + 'static,
    quota: OffloadQuota,
  ) -> OffloadFuture<W, T, O> {
    OffloadFuture::new(self, quota, owner, job_run(f))
  }

  /// Posts one admitted job and reports the slot it owns.
  fn post(&self, quota: OffloadQuota, run: JobRun) -> Result<usize, IoError> {
    let id = self.state.borrow_mut().alloc(quota);
    match self.send(OffloadJob { id, run }) {
      Ok(()) => Ok(id),
      Err(err) => {
        let (_, notify) = self.state.borrow_mut().release(id);
        if let Some(waker) = notify {
          waker.wake();
        }
        Err(err)
      }
    }
  }

  /// Queues one probe job under `quota` without waiting for a permit and
  /// cancels its future immediately, used by teardown/saturation tests.
  #[cfg(feature = "test-support")]
  pub fn probe_job<O: 'static, T: Send + 'static>(
    self: &Rc<Self>,
    quota: OffloadQuota,
    owner: O,
    f: impl FnOnce() -> IoResult<T> + Send + 'static,
  ) -> IoResult<()> {
    self.state.borrow_mut().quota_mut(quota).hold();
    let posted = self.post(quota, job_run(f));
    drop(OffloadFuture::<W, T, O>::posted(self, quota, owner, posted));
    Ok(())
  }

  /// Runs `f` on the worker while `owner` keeps its resources alive.
  pub async fn run_blocking_with<O: 'static, T: Send + 'static>(
    self: &Rc<Self>,
    owner: O,
    f: impl FnOnce() -> IoResult<T> + Send + 'static,
  ) -> (IoResult<T>, O) {
    self.submit(owner, f, OffloadQuota::Job).await
  }

  /// Runs `f` on the worker and awaits its result.
  pub async fn run_blocking<T: Send + 'static>(
    self: &Rc<Self>,
    f: impl FnOnce() -> IoResult<T> + Send + 'static,
  ) -> IoResult<T> {
    self.submit((), f, OffloadQuota::Job).await.0
  }

  /// Runs `f` on the worker under the budget reserved for handle closes.
  pub async fn run_close<T: Send + 'static>(
    self: &Rc<Self>,
    f: impl FnOnce() -> IoResult<T> + Send + 'static,
  ) -> IoResult<T> {
    self.submit((), f, OffloadQuota::Close).await.0
  }

  /// Sends one job to the worker, starting it when this is the first job.
  #[inline]
  fn send(&self, job: OffloadJob) -> IoResult<()> {
    if self.pipe.is_closed() {
      return Err(offload_stopped());
    }
    self.ensure_worker()?;
    // SAFETY: the loop thread is the single producer of `pipe`.
    unsafe { self.pipe.push_sub(job) };
    Ok(())
  }

  /// Slots a caller still owns.
  #[cfg(feature = "test-support")]
  #[inline]
  pub fn pending_cnt(&self) -> usize {
    self.state.borrow().live_cnt
  }

  /// Payloads of cancelled futures still waiting for their completion.
  #[cfg(feature = "test-support")]
  #[inline]
  pub fn orphan_cnt(&self) -> usize {
    self.state.borrow().orphan_cnt
  }

  /// Wake calls the worker issued for finished jobs.
  #[cfg(feature = "test-support")]
  #[inline]
  pub fn wake_cnt(&self) -> usize {
    self.pipe.wake_cnt()
  }
}

impl<W: RemoteWake + Clone + Send + 'static> Drop for OffloadPool<W> {
  fn drop(&mut self) {
    self.pipe.close();
    let Some(worker) = self.worker.get_mut().take() else {
      return;
    };
    if join_worker_exit(&self.exit_bell, worker, DROP_JOIN_WAIT) {
      return;
    }
    // A detached worker may still be inside a blocking call for a cancelled job;
    // leak parked orphan payloads so resources stay valid until the call returns.
    for slot in self.state.get_mut().slot_li.iter_mut().flatten() {
      if let Some(orphan) = slot.orphan.take() {
        mem::forget(orphan);
      }
    }
  }
}

impl<W: RemoteWake + Clone + Send + 'static> AuxDrain for OffloadPool<W> {
  fn drain(&self) -> usize {
    let mut done_cnt = 0;
    loop {
      self.pipe.clear_wake();
      let (mut release_li, mut waker_li, harvested) = {
        let mut state = self.state.borrow_mut();
        let mut release_li = mem::take(&mut state.release_buf);
        let mut waker_li = mem::take(&mut state.waker_buf);
        let mut harvested = 0;
        // SAFETY: `OffloadPool::drain` is the sole consumer of `pipe` completions.
        while let Some(done) = unsafe { self.pipe.try_pop_done() } {
          harvested +=
            usize::from(state.complete(done.id, done.outcome, &mut waker_li, &mut release_li));
        }
        (release_li, waker_li, harvested)
      };
      done_cnt += harvested;
      release_li.clear();
      for waker in waker_li.drain(..) {
        waker.wake();
      }
      let mut state = self.state.borrow_mut();
      if state.release_buf.capacity() == 0 {
        state.release_buf = release_li;
      }
      if state.waker_buf.capacity() == 0 {
        state.waker_buf = waker_li;
      }
      drop(state);
      if !self.pipe.take_wake() {
        break;
      }
    }
    done_cnt
  }
}

/// Runs jobs on the offload worker until `pipe` is closed.
fn worker_loop<W: RemoteWake>(pipe: &JobPipe, wake: &W) {
  let mut worked = false;
  // SAFETY: this worker thread is the sole consumer of `sub` and sole producer
  // of `done` inside `pipe`.
  while let Some(job) = unsafe { pipe.recv_sub(worked) } {
    worked = true;
    let outcome = match catch_unwind(AssertUnwindSafe(job.run)) {
      Ok(outcome) => outcome,
      Err(_) => Err(IoError::from(io::Error::other(TXT_OFFLOAD_PANICKED))),
    };
    // SAFETY: see above.
    unsafe {
      pipe.push_done(
        OffloadDone {
          id: job.id,
          outcome,
        },
        || wake.wake(),
      );
    }
  }
}

/// Error reported when the offload worker no longer accepts a job.
#[inline]
fn offload_stopped() -> IoError {
  IoError::from(io::Error::other(TXT_WORKER_STOPPED))
}
