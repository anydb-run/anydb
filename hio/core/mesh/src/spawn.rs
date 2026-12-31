//! Remote spawn of `!Send` futures onto a chosen core.
//!
//! A producer on any thread pushes a type-erased [`SpawnJob`] into the inbox of
//! one target core, then claims the `SLEEPING -> NOTIFIED` edge of that core
//! through [`WakeMatrix`]. The owning thread drains the inbox while its
//! [`CoreContext`](hio_exec::CoreContext) is entered, calls the stored
//! [`AsyncFnOnce`] there, and schedules the resulting future with
//! [`hio_exec::try_spawn_local`].
//!
//! The split is intentional: the closure environment and the output must be
//! `Send`, while the future the closure builds on the target core may hold
//! `Rc`, `Cell`, `RefCell` or any other thread-local state, because it is
//! constructed and polled on that one core.
//!
//! The output travels back through a lock-free single-value cell, so the
//! awaiting [`RemoteJoinHandle`] may live on another core, in an external async
//! executor or in a plain `block_on` loop.

use core::{
  cell::Cell,
  future::Future,
  marker::PhantomData,
  pin::Pin,
  sync::atomic::{AtomicU64, AtomicUsize, Ordering},
  task::{Context, Poll},
};
use std::{
  panic::{AssertUnwindSafe, catch_unwind},
  sync::Arc,
};

use hio_exec::try_spawn_local;
use hio_queue::{OneshotRx, OneshotTx, RecvErr, oneshot};
use hio_trait::RemoteWake;

use crate::{
  error::{MeshError, Result},
  mpsc::MpscInbox,
  wake::WakeMatrix,
};

/// Awaitable result of one [`SpawnClient::spawn_on`] call.
///
/// The handle is `Unpin` and `Send` for `T: Send`, so it may be awaited
/// on the origin core, on a third core or in a foreign executor. Dropping it
/// detaches the task: the closure keeps running on its target core and the
/// output is dropped when it arrives.
///
/// The handoff is one [`hio_queue::oneshot`], so the target core publishes the
/// result with a single release and never takes a lock to wake the awaiter. The
/// receiver owns its slot directly, so the handle is not `Sync`.
///
/// The handle settles only after the destination [`SpawnWorker`] drains its
/// inbox and the target core polls the task, so a core that is never driven
/// leaves it pending.
#[must_use = "dropping the handle detaches the task and discards its output"]
pub struct RemoteJoinHandle<T: Send> {
  /// Single-value handoff filled by the target core.
  rx: OneshotRx<Result<T>>,
}

impl<T: Send> Future for RemoteJoinHandle<T> {
  type Output = Result<T>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    match Pin::new(&mut self.get_mut().rx).poll(cx) {
      Poll::Ready(Ok(res)) => Poll::Ready(res),
      // The target core shut down before the job ran, or dropped its sender.
      Poll::Ready(Err(RecvErr::Closed)) => Poll::Ready(Err(MeshError::ChannelClosed)),
      Poll::Pending => Poll::Pending,
    }
  }
}

/// Builds the two halves of one remote single-value channel.
#[inline]
fn remote_oneshot<T: Send>() -> (OneshotTx<Result<T>>, RemoteJoinHandle<T>) {
  let (tx, rx) = oneshot();
  (tx, RemoteJoinHandle { rx })
}

/// Future adapter that turns a panic raised while polling into [`MeshError::TaskPanicked`].
struct CatchUnwind<F> {
  /// Future built on the target core; it need not be `Send`.
  fut: F,
}

impl<F: Future> Future for CatchUnwind<F> {
  type Output = Result<F::Output>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: the future is never moved out of the adapter; only a pinned
    // reference to the field is produced, so its address stays stable.
    let fut = unsafe { self.map_unchecked_mut(|this| &mut this.fut) };
    match catch_unwind(AssertUnwindSafe(move || fut.poll(cx))) {
      Ok(Poll::Ready(val)) => Poll::Ready(Ok(val)),
      Ok(Poll::Pending) => Poll::Pending,
      Err(_) => Poll::Ready(Err(MeshError::TaskPanicked)),
    }
  }
}

/// One type-erased action that must execute on a specific core.
pub(crate) struct SpawnJob {
  /// Action invoked by the owning core thread.
  call: Box<dyn FnOnce() + Send + 'static>,
}

impl SpawnJob {
  /// Wraps `call` into a job that may cross a core boundary.
  #[inline]
  pub fn new(call: impl FnOnce() + Send + 'static) -> Self {
    Self {
      call: Box::new(call),
    }
  }

  /// Runs the action on the calling thread.
  #[inline]
  fn run(self) {
    (self.call)();
  }
}

/// Bit of [`SpawnInbox::gate`] set once the owning worker is gone.
const INBOX_CLOSED: u64 = 1;
/// One in-flight producer counted in [`SpawnInbox::gate`].
const INBOX_PRODUCER: u64 = 1 << 1;
/// Maximum jobs queued or running per inbox before submissions see [`MeshError::QueueFull`].
const INBOX_INFLIGHT_MAX: usize = 64;

/// One reserved in-flight slot of a [`SpawnInbox`].
///
/// The slot returns to its inbox when the job completes, its future is dropped
/// with the executor, or the queued job is discarded during close cleanup.
struct InflightSlot {
  /// Shared in-flight counter of the owning inbox.
  cnt: Arc<AtomicUsize>,
}

impl Drop for InflightSlot {
  fn drop(&mut self) {
    self.cnt.fetch_sub(1, Ordering::AcqRel);
  }
}

/// Per-core MPSC inbox of [`SpawnJob`] shared between producers and its worker.
///
/// The push side is lock-free and safe from any thread, which is what
/// [`SpawnClient`] exposes. Draining stays private: the `pub(crate)` `drain`
/// runs only from the unique `!Sync` worker of the core or from the one
/// [`Sharded`](crate::Sharded) worker thread that owns this inbox, so the
/// single-consumer contract of [`MpscInbox`] is never violated.
pub(crate) struct SpawnInbox {
  /// Queue of jobs waiting for the owning core.
  inbox: MpscInbox<SpawnJob>,
  /// Dense index of the owning core.
  core: usize,
  /// Close handshake: the low bit marks the closed core and the upper bits
  /// count producers with an accepted push in flight. Whichever side observes
  /// the last in-flight producer drops every queued job exactly once.
  gate: AtomicU64,
  /// Jobs accepted and not yet finished, including queued and running ones.
  inflight: Arc<AtomicUsize>,
}

// SAFETY: producers only reach the atomically gated `spawn_on` and the
// lock-free `has_pending` probe, which may run concurrently. `drain` runs only
// from the unique `!Sync` worker of the core or from the one shard thread that
// owns this inbox, and the closed-cleanup drain runs only after the close
// handshake observed no producer in flight, so no two threads ever pop at the
// same time.
unsafe impl Sync for SpawnInbox {}

impl SpawnInbox {
  /// Builds an empty inbox for `core`.
  #[inline]
  pub(crate) fn new(core: usize) -> Self {
    Self {
      inbox: MpscInbox::new(),
      core,
      gate: AtomicU64::new(0),
      inflight: Arc::new(AtomicUsize::new(0)),
    }
  }

  /// Dense index of the owning core.
  #[inline]
  pub fn core(&self) -> usize {
    self.core
  }

  /// Reports whether a job is queued or still being linked.
  #[inline]
  pub fn has_pending(&self) -> bool {
    self.inbox.has_pending()
  }

  /// Closes the inbox and drops every job that was not executed.
  ///
  /// Called by the unique worker when it is dropped. New submissions are
  /// rejected from now on. An in-flight producer finishes its publish and then
  /// runs the cleanup itself, so a job is never pushed after the final drain.
  pub(crate) fn close(&self) {
    let prev = self.gate.fetch_or(INBOX_CLOSED, Ordering::AcqRel);
    if prev & INBOX_CLOSED != 0 {
      return;
    }
    if prev & !INBOX_CLOSED == 0 {
      self.drain_closed();
    }
  }

  /// Claims one producer slot unless the inbox is already closed.
  ///
  /// Returns `false` when the worker is gone, in which case the caller drops
  /// the job on its own thread without touching the queue.
  #[inline]
  fn enter_push(&self) -> bool {
    let mut state = self.gate.load(Ordering::Acquire);
    loop {
      if state & INBOX_CLOSED != 0 {
        return false;
      }
      match self.gate.compare_exchange_weak(
        state,
        state + INBOX_PRODUCER,
        Ordering::AcqRel,
        Ordering::Acquire,
      ) {
        Ok(_) => return true,
        Err(observed) => state = observed,
      }
    }
  }

  /// Releases one producer slot and hands the close cleanup to the last exit.
  #[inline]
  fn leave_push(&self) {
    let prev = self.gate.fetch_sub(INBOX_PRODUCER, Ordering::AcqRel);
    if prev & INBOX_CLOSED != 0 && prev & !INBOX_CLOSED == INBOX_PRODUCER {
      self.drain_closed();
    }
  }

  /// Drops every queued job once no producer can publish into the inbox.
  #[cold]
  #[inline(never)]
  fn drain_closed(&self) {
    self.inbox.drain_batch(usize::MAX, drop);
  }

  /// Reserves one in-flight slot, or reports that the inbox is at capacity.
  fn try_acquire_slot(&self) -> Option<InflightSlot> {
    let mut cur = self.inflight.load(Ordering::Relaxed);
    loop {
      if cur >= INBOX_INFLIGHT_MAX {
        return None;
      }
      match self
        .inflight
        .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Relaxed)
      {
        Ok(_) => {
          return Some(InflightSlot {
            cnt: Arc::clone(&self.inflight),
          });
        }
        Err(observed) => cur = observed,
      }
    }
  }

  /// Queues `f` for the owning core and returns its result handle.
  ///
  /// The closure and its output must be `Send`; the future it builds is created
  /// later, on the owning core, so it may borrow `!Send` state there.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::ChannelClosed`] when the owning worker has already
  /// dropped; `f` is dropped on the caller thread and nothing is queued.
  /// Returns [`MeshError::QueueFull`] when every in-flight slot of the target
  /// core is still held by a queued or running job; `f` is dropped on the
  /// caller thread and nothing is queued.
  pub(crate) fn spawn_on<F, T>(&self, f: F) -> Result<RemoteJoinHandle<T>>
  where
    F: AsyncFnOnce() -> T + Send + 'static,
    T: Send + 'static,
  {
    if !self.enter_push() {
      return Err(MeshError::ChannelClosed);
    }
    let Some(slot) = self.try_acquire_slot() else {
      self.leave_push();
      return Err(MeshError::QueueFull { core: self.core });
    };
    let (tx, handle) = remote_oneshot();
    self
      .inbox
      .push(SpawnJob::new(move || dispatch(f, tx, slot)));
    self.leave_push();
    Ok(handle)
  }

  /// Runs up to `limit` queued jobs on the calling core thread.
  pub(crate) fn drain(&self, limit: usize) -> usize {
    self.inbox.drain_batch(limit, SpawnJob::run)
  }
}

/// Core-thread half of a split [`SpawnHub`].
///
/// The worker is `Send` but deliberately `!Sync`: only the thread that owns it
/// drains the shared inbox, and that uniqueness is what keeps the single-consumer
/// pop sound across producers. Dropping it closes the core: queued jobs are
/// dropped so their handles settle with [`MeshError::ChannelClosed`], and later
/// submissions for that core are rejected.
pub struct SpawnWorker<R: RemoteWake> {
  /// Dense index of the owning core.
  core: usize,
  /// Inbox drained by this worker.
  inbox: Arc<SpawnInbox>,
  /// Gates that wake parked cores.
  wake: Arc<WakeMatrix<R>>,
  /// Keeps the worker `!Sync` so a second thread cannot drain the inbox.
  _not_sync: PhantomData<Cell<()>>,
}

impl<R: RemoteWake> SpawnWorker<R> {
  /// Dense index of the owning core.
  #[inline]
  pub fn core(&self) -> usize {
    self.core
  }

  /// Reports whether a job is queued or still being linked.
  #[inline]
  pub fn has_pending(&self) -> bool {
    self.inbox.has_pending()
  }

  /// Runs up to `limit` jobs on the calling core thread.
  ///
  /// The caller must have entered the target `CoreContext`; without it every
  /// job is rejected and its join handle observes [`MeshError::ChannelClosed`].
  #[inline]
  pub fn drain_on_core(&self, limit: usize) -> usize {
    self.inbox.drain(limit)
  }

  /// Arms this core for sleep and rechecks the inbox under a full barrier.
  ///
  /// `has_pending` reports the caller's own work, such as a non-empty ready
  /// queue. Returns `true` when the core may park; call [`Self::finish_sleep`]
  /// after the park returns.
  pub fn prepare_sleep(&self, has_pending: impl FnOnce() -> bool) -> bool {
    // SAFETY: `split` takes `self.core` from `inbox.core()`, an index of the
    // `inbox_li` that `SpawnHub::new` sized from `wake.core_cnt()`.
    let gate = unsafe { self.wake.gate_at(self.core) };
    gate.prepare_sleep(|| self.inbox.has_pending() || has_pending())
  }

  /// Restores the running state after a parked core wakes up.
  #[inline]
  pub fn finish_sleep(&self) {
    // SAFETY: same constructor invariant as `prepare_sleep`.
    let gate = unsafe { self.wake.gate_at(self.core) };
    gate.finish_sleep();
  }

  /// Drains one batch and then tries to park.
  ///
  /// Returns `true` when the caller may park, in which case it must call
  /// [`Self::finish_sleep`] afterwards and loop back to [`Self::drain_on_core`].
  /// Returns `false` when work is already queued and the caller must keep
  /// running.
  #[inline]
  pub fn run_step(&self, limit: usize, has_pending: impl FnOnce() -> bool) -> bool {
    self.drain_on_core(limit);
    self.prepare_sleep(has_pending)
  }
}

impl<R: RemoteWake> Drop for SpawnWorker<R> {
  fn drop(&mut self) {
    self.inbox.close();
  }
}

/// Thread-safe producer half of a split [`SpawnHub`].
///
/// A client may be cloned into any thread or external pool. It only pushes and
/// notifies, so it never touches the single-consumer path of an inbox.
pub struct SpawnClient<R: RemoteWake> {
  /// Gates that wake parked cores.
  wake: Arc<WakeMatrix<R>>,
  /// One inbox per core, indexed by dense core position.
  inbox_li: Arc<[Arc<SpawnInbox>]>,
}

impl<R: RemoteWake> Clone for SpawnClient<R> {
  fn clone(&self) -> Self {
    Self {
      wake: Arc::clone(&self.wake),
      inbox_li: Arc::clone(&self.inbox_li),
    }
  }
}

/// Job queued by [`SpawnClient::spawn_on`], paired with its wake edge.
///
/// The handle always refers to a published job; the second element reports
/// whether the target core was notified.
pub type QueuedJob<T> = (RemoteJoinHandle<T>, Result<()>);

impl<R: RemoteWake> SpawnClient<R> {
  /// Number of cores reachable through this client.
  #[inline]
  pub fn core_cnt(&self) -> usize {
    self.inbox_li.len()
  }

  /// Schedules `f` to run on `target_core`.
  ///
  /// The closure environment must be `Send`, while the future it builds on the
  /// target core may be `!Send`: the body only runs while the destination
  /// thread is inside its `CoreContext`, and the future is polled there.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::InvalidCore`] when `target_core` is outside the
  /// matrix; nothing was queued in that case. Returns
  /// [`MeshError::ChannelClosed`] when the worker of `target_core` has already
  /// dropped; `f` is dropped on the caller thread and nothing is queued.
  /// Returns [`MeshError::QueueFull`] when the target core already holds its
  /// maximum number of queued or running jobs; `f` is dropped on the caller
  /// thread and nothing is queued.
  ///
  /// The inner `Result` reports the wake edge of an already queued job. On
  /// [`MeshError::WakeFailed`] the job stays queued and its handle stays valid:
  /// retry only the notification with [`Self::notify`], never the push, then
  /// await the returned handle. The gate returns the edge to `CORE_SLEEPING`,
  /// so a retried notification still reaches a parked core.
  pub fn spawn_on<F, T>(&self, target_core: usize, f: F) -> Result<QueuedJob<T>>
  where
    F: AsyncFnOnce() -> T + Send + 'static,
    T: Send + 'static,
  {
    // Validated before anything is allocated or published.
    let gate = self.wake.gate(target_core)?;
    let inbox = self
      .inbox_li
      .get(target_core)
      .ok_or(MeshError::InvalidCore {
        core: target_core,
        core_cnt: self.inbox_li.len(),
      })?;
    // The inbox itself rejects a closed core, so the validated path never
    // publishes into a worker that is already gone.
    let handle = inbox.spawn_on(f)?;
    // The job is already published, so the wake outcome cannot be an outer
    // error: returning it there would drop the only handle to the queued job.
    let wake = gate.notify().map_err(MeshError::from);
    Ok((handle, wake))
  }

  /// Retries the wake edge of `target_core` without pushing another job.
  ///
  /// Use this after the inner result of [`Self::spawn_on`] reported
  /// [`MeshError::WakeFailed`]; the job is already queued, must not be submitted
  /// again, and its handle stays valid while the notification is retried.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::InvalidCore`] when `target_core` is outside the
  /// matrix, or [`MeshError::WakeFailed`] when the retried backend wake fails.
  pub fn notify(&self, target_core: usize) -> Result<()> {
    self.wake.gate(target_core)?.notify()?;
    Ok(())
  }
}

/// Owns every per-core inbox and the wake matrix that gates them.
pub struct SpawnHub<R: RemoteWake> {
  /// Gates that wake parked cores.
  wake: Arc<WakeMatrix<R>>,
  /// One inbox per core, indexed by dense core position.
  inbox_li: Vec<Arc<SpawnInbox>>,
}

impl<R: RemoteWake> SpawnHub<R> {
  /// Builds one inbox per gate of `wake`.
  pub fn new(wake: WakeMatrix<R>) -> Self {
    let core_cnt = wake.core_cnt();
    let mut inbox_li = Vec::with_capacity(core_cnt);
    inbox_li.extend((0..core_cnt).map(|core| Arc::new(SpawnInbox::new(core))));
    Self {
      wake: Arc::new(wake),
      inbox_li,
    }
  }

  /// Number of cores reachable through this hub.
  #[inline]
  pub fn core_cnt(&self) -> usize {
    self.inbox_li.len()
  }

  /// Splits the hub into one worker per core and one cloneable client.
  pub fn split(self) -> (Vec<SpawnWorker<R>>, SpawnClient<R>) {
    let Self { wake, inbox_li } = self;
    let mut worker_li = Vec::with_capacity(inbox_li.len());
    worker_li.extend(inbox_li.iter().map(|inbox| SpawnWorker {
      core: inbox.core(),
      inbox: Arc::clone(inbox),
      wake: Arc::clone(&wake),
      _not_sync: PhantomData,
    }));
    let client = SpawnClient {
      wake,
      inbox_li: inbox_li.into(),
    };
    (worker_li, client)
  }
}

/// Runs on the target core: builds the future, contains its panic and schedules it.
///
/// The closure body and every poll execute on this thread, so the future may
/// borrow thread-local state freely. Its panic is converted into
/// [`MeshError::TaskPanicked`] instead of unwinding into the scheduler loop.
fn dispatch<F, T>(f: F, tx: OneshotTx<Result<T>>, slot: InflightSlot)
where
  F: AsyncFnOnce() -> T + 'static,
  T: Send + 'static,
{
  let fut = match catch_unwind(AssertUnwindSafe(move || f())) {
    Ok(fut) => fut,
    Err(_) => {
      // Release the slot before the waiter observes the terminal result.
      drop(slot);
      // A dropped handle refuses the value, which simply drops here.
      let _ = tx.send(Err(MeshError::TaskPanicked));
      return;
    }
  };
  let deliver = async move {
    let res = {
      // Keeps the in-flight slot reserved until this task completes or is
      // dropped, and returns it before the waiter observes the result.
      let _slot = slot;
      CatchUnwind { fut }.await
    };
    // A detached or already-closed handle refuses the value; dropping it is
    // the documented behaviour of a dropped join handle.
    let _ = tx.send(res);
  };
  // A rejected spawn drops the future, and with it the sender, so a wait on the
  // handle ends with `ChannelClosed` instead of hanging.
  if let Ok(join) = try_spawn_local(deliver) {
    join.detach();
  }
}
