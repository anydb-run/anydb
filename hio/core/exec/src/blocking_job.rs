//! Result slot and type-erased job storage for [`super::BlockingPool`].
//!
//! The handoff between a worker and the awaiting handle is a
//! [`hio_queue::oneshot`]: the worker publishes with one atomic release and the
//! poll installs its waker without a mutex, so a completion never contends on a
//! lock with the polling task.
#![expect(
  clippy::disallowed_types,
  reason = "the blocking worker pool hands results to a handle on another thread"
)]

use core::{
  cell::Cell,
  future::Future,
  mem,
  pin::Pin,
  ptr::NonNull,
  sync::atomic::{AtomicBool, Ordering},
  task::{Context, Poll},
};
use std::{
  io,
  panic::{AssertUnwindSafe, catch_unwind},
  sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use hio_queue::{OneshotRx, OneshotTx, RecvErr, oneshot};

use crate::{error::ExecError, waker::WakeHook};

/// Locks `mutex`, recovering the inner value if a previous holder panicked.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
  mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Cloneable cancellation flag of one offloaded blocking job.
///
/// The flag is raised when the owning [`BlockingHandle`] is cancelled or
/// dropped, so a long-running closure can stop promptly once nobody waits for
/// its result. The clone handed to the worker stays `Send + Sync` and never
/// touches the core-local handle state.
#[derive(Clone)]
pub struct BlockingCancel {
  /// Shared flag set by the handle owner.
  flag: Arc<AtomicBool>,
}

impl BlockingCancel {
  /// Creates a flag that is not raised yet.
  fn new() -> Self {
    Self {
      flag: Arc::new(AtomicBool::new(false)),
    }
  }

  /// Returns `true` once the handle was cancelled or dropped.
  #[inline]
  #[must_use]
  pub fn is_cancelled(&self) -> bool {
    self.flag.load(Ordering::Acquire)
  }

  /// Raises the flag so the running closure observes the cancellation.
  #[inline]
  fn cancel(&self) {
    self.flag.store(true, Ordering::Release);
  }
}

/// Owner-side future of one offloaded closure.
///
/// The handle owns no thread and never blocks; polling installs the caller
/// waker in the shared oneshot slot, and dropping it cancels the job. The slot
/// keeps the handle usable after the worker published a result nobody polled
/// yet.
pub struct BlockingHandle<R: Send> {
  /// Single-value handoff shared with the worker.
  rx: OneshotRx<Result<R, ExecError>>,
  /// Set when the caller explicitly cancelled, which distinguishes
  /// [`ExecError::Cancelled`] from the [`ExecError::Closed`] of a dropped job.
  cancelled: Cell<bool>,
  /// Cancellation flag shared with a cancellable job closure.
  cancel: Option<BlockingCancel>,
}

impl<R: Send> Unpin for BlockingHandle<R> {}

impl<R: Send> BlockingHandle<R> {
  /// Creates a handle whose job completed with [`ExecError::Closed`].
  pub(crate) fn closed() -> Self {
    let (tx, rx) = oneshot();
    let _ = tx.send(Err(ExecError::Closed));
    Self {
      rx,
      cancelled: Cell::new(false),
      cancel: None,
    }
  }

  /// Whether the job finished, was cancelled or was consumed.
  pub fn is_finished(&self) -> bool {
    self.rx.is_ready()
  }

  /// Cancels the job and wakes the task awaiting it, if any.
  ///
  /// A job that did not start yet never runs its closure. An output that was
  /// published but not polled yet is dropped as well: a cancelled handle must
  /// never hand it out later.
  pub fn cancel(&self) {
    self.cancelled.set(true);
    if let Some(cancel) = &self.cancel {
      cancel.cancel();
    }
    // Take any value the worker already published, so it is dropped instead of
    // being handed out after the cancel.
    let _ = self.rx.try_recv();
    self.rx.cancel();
  }

  /// Cancels the job and keeps the handle inert.
  ///
  /// The name mirrors [`crate::JoinHandle::abort`]: the handle stays usable
  /// and reports [`ExecError::Cancelled`] when polled.
  pub fn abort(&self) {
    self.cancel();
  }
}

impl<R: Send> Drop for BlockingHandle<R> {
  fn drop(&mut self) {
    // Dropping the await future abandons the job, so the worker observes the
    // cancellation instead of running a result nobody consumes.
    if let Some(cancel) = &self.cancel {
      cancel.cancel();
    }
  }
}

impl<R: Send> Future for BlockingHandle<R> {
  type Output = io::Result<R>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    match Pin::new(&mut this.rx).poll(cx) {
      Poll::Ready(Ok(res)) => Poll::Ready(res.map_err(io::Error::from)),
      Poll::Ready(Err(RecvErr::Closed)) => {
        let err = if this.cancelled.get() {
          ExecError::Cancelled
        } else {
          ExecError::Closed
        };
        Poll::Ready(Err(err.into()))
      }
      Poll::Pending => Poll::Pending,
    }
  }
}

/// One type-erased closure plus the handoff it fills.
struct JobCell<F, R: Send> {
  /// Work the worker runs at most once.
  f: F,
  /// Handoff the output is published into.
  tx: OneshotTx<Result<R, ExecError>>,
  /// Loop wake hook inherited from the pool at spawn time.
  wake: Option<WakeHook>,
}

/// Type-erased job of the pool queue.
///
/// The pair is a vtable without `dyn`: `run` knows the concrete `F` and `R`
/// the cell was boxed with, so a job stays `NonNull` + function pointer.
pub(crate) struct BlockingJob {
  /// Heap cell produced by [`job_pair`].
  data: NonNull<()>,
  /// Runs the cell with `true`, or releases it unexecuted with `false`.
  run: unsafe fn(NonNull<()>, bool),
}

// SAFETY: the cell holds only the closure, a `Send` oneshot sender and a
// thread-safe wake hook, so moving the job to a worker thread is sound.
unsafe impl Send for BlockingJob {}

impl BlockingJob {
  /// Runs the closure of this job.
  pub(crate) fn exec(self) {
    let data = self.data;
    let run = self.run;
    // The cell is freed by `run`, so the drop glue must not run.
    mem::forget(self);
    // SAFETY: the job owns the cell and hands it to its own `run`.
    unsafe { run(data, true) };
  }
}

impl Drop for BlockingJob {
  fn drop(&mut self) {
    // SAFETY: a dropped job still owns its cell; `run` frees it without
    // executing the closure and closes the handoff with `Closed`.
    unsafe { (self.run)(self.data, false) };
  }
}

/// Boxes `f` into a `(handle, job)` pair sharing one result slot.
pub(crate) fn job_pair<F, R>(f: F, wake: Option<WakeHook>) -> (BlockingHandle<R>, BlockingJob)
where
  F: FnOnce() -> R + Send + 'static,
  R: Send + 'static,
{
  let (tx, rx) = oneshot();
  let handle = BlockingHandle {
    rx,
    cancelled: Cell::new(false),
    cancel: None,
  };
  let raw = Box::into_raw(Box::new(JobCell { f, tx, wake }));
  let job = BlockingJob {
    // SAFETY: `Box::into_raw` never returns a null pointer.
    data: unsafe { NonNull::new_unchecked(raw.cast::<()>()) },
    run: job_run::<F, R>,
  };
  (handle, job)
}

/// Boxes a cancellable closure into a handle and job sharing one result slot.
pub(crate) fn job_pair_cancellable<F, R>(
  f: F,
  wake: Option<WakeHook>,
) -> (BlockingHandle<R>, BlockingJob)
where
  F: FnOnce(BlockingCancel) -> R + Send + 'static,
  R: Send + 'static,
{
  let cancel = BlockingCancel::new();
  let worker_cancel = cancel.clone();
  let (mut handle, job) = job_pair(move || f(worker_cancel), wake);
  handle.cancel = Some(cancel);
  (handle, job)
}

/// Runs or releases one erased job cell.
///
/// # Safety
///
/// `ptr` must have been produced by [`job_pair`] for the same `F` and `R`, and
/// the caller must not use the cell afterwards.
unsafe fn job_run<F, R>(ptr: NonNull<()>, execute: bool)
where
  F: FnOnce() -> R + Send + 'static,
  R: Send + 'static,
{
  // SAFETY: the pointer came from `Box::into_raw` of a cell with these types.
  let cell = unsafe { Box::from_raw(ptr.as_ptr().cast::<JobCell<F, R>>()) };
  let JobCell { f, tx, wake } = *cell;
  if !execute {
    // Cancelled before it started: release the closure without running it and
    // close the handoff, so an awaiting handle never hangs on a dead pool.
    // The closure is user code, so a panicking destructor stays contained.
    let _ = catch_unwind(AssertUnwindSafe(|| drop(f)));
    drop(tx);
    if let Some(hook) = wake {
      let _ = catch_unwind(AssertUnwindSafe(|| hook.wake()));
    }
    return;
  }
  if tx.is_closed() {
    // The handle is gone: the closure must not run and its output is
    // meaningless, so it drops here, panic-contained.
    let _ = catch_unwind(AssertUnwindSafe(|| drop(f)));
    return;
  }
  // A panic becomes a task error instead of killing the worker and losing the
  // handoff.
  let res = catch_unwind(AssertUnwindSafe(f)).map_err(|_| ExecError::Panicked);
  let rejected = match tx.send(res) {
    Ok(()) => false,
    // A handle that is gone owns no output, so the rejected value drops here
    // with its destructor contained.
    Err(res) => {
      let _ = catch_unwind(AssertUnwindSafe(|| drop(res)));
      true
    }
  };
  if let Some(hook) = wake {
    // A rejected result belongs to no handle, so only a delivered one wakes the
    // loop; the oneshot wakes the awaiting waker on its own.
    if !rejected {
      let _ = catch_unwind(AssertUnwindSafe(|| hook.wake()));
    }
  }
}
