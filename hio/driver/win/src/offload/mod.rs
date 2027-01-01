//! Lazily started blocking worker shared by the file and mount layers.
//!
//! Calls that can park for a redirector timeout, such as opening a path on a
//! network share, listing a directory or enumerating the volume table, run on
//! this worker instead of the event loop. A loop that only submits inline work
//! never starts it, and the first blocking call creates the thread the loop
//! later joins during shutdown after closing the job queue. A worker parked in a
//! blocking call past that wait is detached and its orphan payload is leaked.
//!
//! Submission is admitted by one bounded budget per loop: a caller that finds
//! the worker saturated waits for a permit instead of adding a job, a slot and a
//! payload to the queue, so a call that timed out and retried cannot pile jobs
//! onto a stalled redirector call. A file close draws on a reserve of that
//! budget, so it never queues behind the ordinary submit path.

#![expect(
  clippy::disallowed_methods,
  reason = "this module owns the one blocking worker that absorbs redirector timeouts"
)]

use core::{any::Any, mem, sync::atomic::Ordering, task::Waker};
#[cfg(feature = "fs")]
use std::os::windows::io::{AsRawHandle, OwnedHandle};
use std::{
  cell::RefCell,
  io,
  rc::{Rc, Weak},
  sync::Arc,
  thread::{self, JoinHandle},
  time::{Duration, Instant},
};

use hio_queue::{RawQueue, SpscSeg};
use hio_trait::{AuxDrain, IoDriver, IoError, IoResult};
#[cfg(feature = "fs")]
use windows_sys::Win32::Foundation::HANDLE;

use crate::{iocp::WinDriver, topo::apply_worker_qos, wake::WinWake};

mod future;
mod pipe;
mod quota;

use future::OffloadFuture;
use pipe::{JobPipe, worker_loop};
#[cfg(all(feature = "fs", feature = "test-support"))]
pub(crate) use quota::INFLIGHT_MAX;
use quota::{CLOSE_INFLIGHT_MAX, JOB_INFLIGHT_MAX, PermitQuota, PermitWaiter, Quota};

/// Message returned when the offload worker no longer accepts a job.
const TXT_WORKER_STOPPED: &str = "offload worker stopped";

/// Message recorded when an offload job panicked.
const TXT_OFFLOAD_PANICKED: &str = "offload worker panicked";

/// Message returned when an offload result has an unexpected type.
const TXT_RESULT_MISMATCH: &str = "offload result type mismatch";

/// Raw handle value sent to the worker beside a job.
#[cfg(feature = "fs")]
pub(crate) struct OffloadHandle(HANDLE);

// SAFETY: the value only reaches the offload worker, and every job that carries
// it also travels with a payload holding the owning handle open until the job
// completes, its orphan drops, or a detached teardown leaks that payload.
#[cfg(feature = "fs")]
unsafe impl Send for OffloadHandle {}

#[cfg(feature = "fs")]
impl OffloadHandle {
  /// Raw handle value of `handle`'s owner.
  #[inline]
  pub(crate) fn new(handle: &Rc<OwnedHandle>) -> Self {
    Self(handle.as_raw_handle())
  }

  /// Wraps a raw handle whose owner keeps it open through the job.
  #[cfg(feature = "tcp")]
  #[inline]
  pub(crate) fn from_raw(handle: HANDLE) -> Self {
    Self(handle)
  }

  /// Raw handle value handed to the worker.
  #[inline]
  pub(crate) fn raw(self) -> HANDLE {
    self.0
  }
}

/// Result one offload job produced on the worker.
type JobOutcome = Result<Box<dyn Any + Send>, IoError>;

/// Outcome, displaced waker, and inherited permit waker returned by [`OffloadState::abandon`].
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

/// Result and waker of one reserved slot.
struct Slot {
  /// Budget the job of this slot was admitted under.
  quota: Quota,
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
  fn new(quota: Quota) -> Self {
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
  /// Admission budget reserved for file closes.
  #[cfg(feature = "fs")]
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
      #[cfg(feature = "fs")]
      close_quota: PermitQuota::new(CLOSE_INFLIGHT_MAX),
      waker_buf: Vec::new(),
      release_buf: Vec::new(),
    }
  }

  /// Budget `quota` draws on.
  #[inline]
  fn quota_mut(&mut self, quota: Quota) -> &mut PermitQuota {
    match quota {
      Quota::Job => &mut self.job_quota,
      #[cfg(feature = "fs")]
      Quota::Close => &mut self.close_quota,
    }
  }

  /// Admits one submitter of `quota`, reporting whether it may post its job.
  ///
  /// `waiter` names the queue entry of the submitter and is cleared once its
  /// reservation is consumed. A submitter without room parks as `waiter`; the
  /// returned waker is the one that park displaced, which the caller drops
  /// after the state borrow ends.
  fn admit(
    &mut self,
    quota: Quota,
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
  ///
  /// Both values leave the state borrow with the caller: the removed entry,
  /// whose waker only has to drop, and the waiter that inherited its
  /// reservation, which has to be woken.
  fn drop_waiter(&mut self, quota: Quota, id: u64) -> (Option<PermitWaiter>, Option<Waker>) {
    let budget = self.quota_mut(quota);
    let removed = budget.give_up(id);
    (removed, budget.hand_out())
  }

  /// Reserves one slot under `quota` and reports its identifier.
  fn alloc(&mut self, quota: Quota) -> usize {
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
  ///
  /// The waker leaves the state borrow with the caller, which wakes it once the
  /// borrow ends.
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
  ///
  /// The second return value is the waker of the submitter that inherited the
  /// released permit, which the caller wakes after the state borrow ends.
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
  ///
  /// Returns the displaced waker so the caller releases it after the state
  /// borrow ends: a waker destructor is user code and may re-enter the driver.
  fn park_waker(&mut self, id: usize, waker: &Waker) -> Option<Waker> {
    let slot = self.slot_li.get_mut(id).and_then(Option::as_mut)?;
    match &slot.waker {
      // A repeated poll from the same task keeps the parked clone instead of
      // cloning and dropping one per turn.
      Some(cur) if cur.will_wake(waker) => None,
      _ => slot.waker.replace(waker.clone()),
    }
  }

  /// Settles the slot of a cancelled future in one borrow.
  ///
  /// A ready outcome releases the slot and comes back to the caller, which drops
  /// it outside the borrow. Otherwise the payload waits beside the slot until
  /// the completion drain releases it on this thread. Besides the outcome, the
  /// return values are the waker the cancellation displaced, which only has to
  /// drop, and the waker of the submitter that inherited the released permit,
  /// which has to be woken; both leave the borrow with the caller.
  fn abandon<O: 'static>(&mut self, id: usize, owner: O) -> AbandonOutcome {
    let Some(slot) = self.slot_li.get_mut(id).and_then(Option::as_mut) else {
      return (None, None, None);
    };
    let (outcome, displaced, first_orphan) = match slot.outcome.take() {
      Some(outcome) => (Some(outcome), None, false),
      None => {
        let first_orphan = slot.orphan.is_none();
        slot.orphan = Some(Box::new(owner));
        // The cancelled future has no reader, so its waker leaves the slot
        // with this call instead of dropping inside the borrow.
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
  ///
  /// A slot whose future was cancelled has no reader, so it returns to the free
  /// list here and both the parked payload and the produced value leave through
  /// `release_li`, which the caller drops after the borrow ends. The waker of a
  /// submitter that inherited the released permit joins `waker_li` beside the
  /// waiting task of the slot.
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

impl WinDriver {
  /// Offload worker of this loop, when one was ever created.
  pub(crate) fn find_offload(&self) -> Option<Rc<Offload>> {
    self.inner().borrow().offload.clone()
  }

  /// Offload worker of this loop, created on first use.
  pub(crate) fn offload(&self) -> IoResult<Rc<Offload>> {
    if let Some(offload) = self.find_offload() {
      return Ok(offload);
    }
    let wake = self.local_wake();
    let offload = Offload::new(wake);
    self.register_aux_drain(Rc::downgrade(&offload) as Weak<dyn AuxDrain>);
    self.inner().borrow_mut().offload = Some(offload.clone());
    Ok(offload)
  }

  /// Queues one probe job on the offload worker and cancels its future at once,
  /// so a test can hold the worker on a gate while the loop drops under it.
  ///
  /// The probe takes a job permit without waiting: it exists to park the worker,
  /// so it reaches the queue even while the ordinary budget is full.
  #[cfg(feature = "test-support")]
  pub fn fs_offload_probe_job<O: 'static, T: Send + 'static>(
    &self,
    owner: O,
    f: impl FnOnce() -> IoResult<T> + Send + 'static,
  ) -> IoResult<()> {
    let offload = self.offload()?;
    offload.hold_permit(Quota::Job);
    let posted = offload.post(Quota::Job, job_run(f));
    drop(OffloadFuture::<T, O>::posted(
      &offload,
      Quota::Job,
      owner,
      posted,
    ));
    Ok(())
  }
}

/// Lazily started single-thread worker that runs blocking file calls.
///
/// The loop owns every slot and every payload; the worker only receives a boxed
/// closure and returns its outcome through lock-free `hio_queue::SpscSeg`
/// queues, so no standard mutex or channel sits on the path. The worker thread
/// itself is created on the first job that really has to leave the loop, so an
/// inline open or a loop that only submits inline work never starts one.
pub(crate) struct Offload {
  /// Jobs the loop hands to the worker.
  job_pipe: Option<Arc<JobPipe>>,
  /// Outcomes the worker reports back to the loop.
  done_rx: Arc<SpscSeg<OffloadDone>>,
  /// Slots and payloads owned by the loop.
  state: RefCell<OffloadState>,
  /// Worker thread, created on demand and joined when the loop shuts down.
  worker: RefCell<Option<JoinHandle<()>>>,
  /// Wake handle the worker rings after a job and the spawn path needs.
  wake: WinWake,
}

impl Offload {
  /// Creates the loop-side handle without starting the worker.
  pub(crate) fn new(wake: WinWake) -> Rc<Self> {
    Rc::new(Self {
      job_pipe: Some(Arc::new(JobPipe::new())),
      done_rx: Arc::new(SpscSeg::<OffloadDone>::new()),
      state: RefCell::new(OffloadState::new()),
      worker: RefCell::new(None),
      wake,
    })
  }

  /// Starts the worker thread when the handle owns none yet.
  fn ensure_worker(&self) -> IoResult<()> {
    let mut worker = self.worker.borrow_mut();
    if worker.is_some() {
      return Ok(());
    }
    let Some(pipe) = self.job_pipe.as_ref() else {
      return Err(offload_stopped());
    };
    let job_pipe = Arc::clone(pipe);
    let done_tx = Arc::clone(&self.done_rx);
    let wake = self.wake.clone();
    let spawned = thread::Builder::new()
      .name("hio-win-fs".into())
      .spawn(move || {
        // The worker asks the process policy at spawn time: a loop that trades
        // execution speed for power, or a process that opted into EcoQoS, gets
        // a worker off the performance cores.
        let _ = apply_worker_qos();
        worker_loop(&job_pipe, &done_tx, &wake);
      })?;
    *worker = Some(spawned);
    Ok(())
  }

  /// Hands one job to the worker and returns its future.
  ///
  /// The job is admitted under `quota` and waits there for a permit before it
  /// allocates a slot, so a saturated worker makes the caller wait instead of
  /// growing the queue.
  fn submit<O: 'static, T: Send + 'static>(
    self: &Rc<Self>,
    owner: O,
    f: impl FnOnce() -> IoResult<T> + Send + 'static,
    quota: Quota,
  ) -> OffloadFuture<T, O> {
    OffloadFuture::new(self, quota, owner, job_run(f))
  }

  /// Posts one admitted job and reports the slot it owns.
  ///
  /// The permit of `quota` was granted before this call. A failed posting
  /// returns the slot and its permit at once, because the job never reached the
  /// worker, and wakes the submitter that inherited the permit here, after the
  /// state borrow ended.
  fn post(&self, quota: Quota, run: JobRun) -> Result<usize, IoError> {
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

  /// Takes one permit of `quota` without waiting.
  ///
  /// Only the test probe uses this, to park the worker regardless of the
  /// budget; every ordinary submission waits for its permit instead.
  #[cfg(feature = "test-support")]
  fn hold_permit(&self, quota: Quota) {
    self.state.borrow_mut().quota_mut(quota).hold();
  }

  /// Runs `f` on the worker while `owner` keeps its resources alive.
  #[cfg(feature = "fs")]
  pub(crate) async fn run_blocking_with<O: 'static, T: Send + 'static>(
    self: &Rc<Self>,
    owner: O,
    f: impl FnOnce() -> IoResult<T> + Send + 'static,
  ) -> (IoResult<T>, O) {
    self.submit(owner, f, Quota::Job).await
  }

  /// Runs `f` on the worker and awaits its result.
  pub(crate) async fn run_blocking<T: Send + 'static>(
    self: &Rc<Self>,
    f: impl FnOnce() -> IoResult<T> + Send + 'static,
  ) -> IoResult<T> {
    self.submit((), f, Quota::Job).await.0
  }

  /// Runs `f` on the worker under the budget reserved for file closes.
  ///
  /// A close cannot queue behind the ordinary submissions: a loop whose worker
  /// parks in a stalled redirector call would otherwise keep the handle of a
  /// closed file open past the caller's deadline. The reserve is bounded as
  /// well, so closes wait for each other once it is used up.
  #[cfg(feature = "fs")]
  pub(crate) async fn run_close<T: Send + 'static>(
    self: &Rc<Self>,
    f: impl FnOnce() -> IoResult<T> + Send + 'static,
  ) -> IoResult<T> {
    self.submit((), f, Quota::Close).await.0
  }

  /// Sends one job to the worker, starting it when this is the first job.
  #[inline]
  fn send(&self, job: OffloadJob) -> IoResult<()> {
    let Some(pipe) = self.job_pipe.as_ref() else {
      return Err(offload_stopped());
    };
    if pipe.closed.load(Ordering::Acquire) {
      return Err(offload_stopped());
    }
    self.ensure_worker()?;
    pipe.push(job);
    Ok(())
  }

  /// Slots a caller still owns.
  #[cfg(feature = "test-support")]
  #[inline]
  #[cfg(feature = "fs")]
  pub(crate) fn pending_cnt(&self) -> usize {
    self.state.borrow().live_cnt
  }

  /// Payloads of cancelled futures still waiting for their completion.
  #[cfg(feature = "test-support")]
  #[inline]
  #[cfg(feature = "fs")]
  pub(crate) fn orphan_cnt(&self) -> usize {
    self.state.borrow().orphan_cnt
  }

  /// Wake calls the worker issued for finished jobs.
  #[cfg(feature = "test-support")]
  #[inline]
  pub(crate) fn wake_cnt(&self) -> usize {
    self.job_pipe.as_ref().map_or(0, |pipe| pipe.wake_cnt())
  }
}

impl Drop for Offload {
  fn drop(&mut self) {
    // Closing the job pipe wakes the worker and stops it from starting a job
    // that is still queued, so teardown runs no work nobody waits for.
    if let Some(pipe) = self.job_pipe.take() {
      pipe.close();
    }
    let Some(worker) = self.worker.get_mut().take() else {
      // No worker ever started, so no call is in flight.
      return;
    };
    // Ownership transfer ends when the worker stopped. A joined worker leaves
    // no call in flight, so the state released below drops every orphan
    // payload cleanly.
    if join_worker(worker) {
      return;
    }
    // A detached worker may still be inside a blocking call for a cancelled
    // job: it touches the raw handle the job's orphan payload keeps open, so
    // releasing it here would close the handle under a live kernel call and
    // let its value be reused. The leak is the contract that makes detaching
    // safe and is reachable only on this abnormal path.
    for slot in self.state.get_mut().slot_li.iter_mut().flatten() {
      if let Some(orphan) = slot.orphan.take() {
        mem::forget(orphan);
      }
    }
  }
}

/// Time teardown waits for the worker before detaching it from a parked call.
const DROP_JOIN_WAIT: Duration = Duration::from_millis(500);

/// Poll interval of the bounded worker join.
const JOIN_POLL: Duration = Duration::from_millis(1);

/// Waits up to [`DROP_JOIN_WAIT`] for the worker to exit and reports whether it
/// was joined; past the bound the handle drops in place and detaches the thread.
fn join_worker(worker: JoinHandle<()>) -> bool {
  let deadline = Instant::now() + DROP_JOIN_WAIT;
  loop {
    if worker.is_finished() {
      let _ = worker.join();
      return true;
    }
    let now = Instant::now();
    if now >= deadline {
      return false;
    }
    thread::sleep(JOIN_POLL.min(deadline - now));
  }
}

impl AuxDrain for Offload {
  fn drain(&self) -> usize {
    // Payloads and wakers leave the state borrow before they are touched: a
    // payload destructor may call back into the driver. Every list comes out of
    // the state instead of being allocated per drain, so a turn that harvests
    // nothing moves a few empty vectors and a busy loop reuses the capacity it
    // already grew.
    let mut done_cnt = 0;
    loop {
      if let Some(pipe) = self.job_pipe.as_ref() {
        pipe.clear_wake();
      }
      let (mut release_li, mut waker_li, harvested) = {
        let mut state = self.state.borrow_mut();
        let mut release_li = mem::take(&mut state.release_buf);
        let mut waker_li = mem::take(&mut state.waker_buf);
        let mut harvested = 0;
        // SAFETY: `Offload::drain_done` is the sole consumer of `done_rx`.
        while let Some(done) = unsafe { self.done_rx.try_pop() } {
          harvested +=
            usize::from(state.complete(done.id, done.outcome, &mut waker_li, &mut release_li));
        }
        (release_li, waker_li, harvested)
      };
      done_cnt += harvested;
      // Dropping the list releases every payload, which may re-enter the driver.
      release_li.clear();
      // An empty harvest wakes nothing, so an idle turn costs one empty loop.
      for waker in waker_li.drain(..) {
        waker.wake();
      }
      // A destructor or waker may have drained re-entrantly and installed its own
      // buffers, so an emptied slot is the only one this turn refills.
      let mut state = self.state.borrow_mut();
      if state.release_buf.capacity() == 0 {
        state.release_buf = release_li;
      }
      if state.waker_buf.capacity() == 0 {
        state.waker_buf = waker_li;
      }
      drop(state);
      // A completion that raced with this pass claimed the pending wake, so the
      // next pass harvests it before the loop returns to sleep.
      if !self.job_pipe.as_ref().is_some_and(|pipe| pipe.take_wake()) {
        break;
      }
    }
    done_cnt
  }
}

/// Error reported when the offload worker no longer accepts a job.
#[inline]
fn offload_stopped() -> IoError {
  IoError::from(io::Error::other(TXT_WORKER_STOPPED))
}
