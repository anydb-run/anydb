//! On-demand off-core pool for blocking work.
//!
//! Even a fully asynchronous core occasionally has to run a closure that
//! blocks, such as a directory listing or a short CPU burst. The pool here
//! keeps the "zero background thread" promise: no worker exists before the
//! first job, each worker exits after an idle period, and the queue itself is
//! created together with the pool.
//!
//! A job is a type-erased closure plus one shared result slot. The worker runs
//! it on its own thread, publishes the output into the slot and wakes the core
//! loop: through the task waker the awaiting future registered, and through the
//! [`hio_trait::RemoteWake`] hook the loop installed. Dropping the handle cancels the job,
//! and a result nobody waits for is dropped instead of leaked.
//!
//! Every lock-free job handoff and idle park reuses `hio_queue::{MpmcSeg, barrier, park}`,
//! confining the worker OS thread boundary inside the private `cold_pool` module.

use core::{num::NonZeroUsize, ptr::fn_addr_eq, time::Duration};

pub use cold_pool::BlockingPool;

pub use crate::blocking_job::{BlockingCancel, BlockingHandle};
use crate::{
  error::ExecError,
  queue::{spawn_blocking_current, spawn_blocking_current_cancellable},
};

/// Worker thread count a default configuration allows.
pub const DEFAULT_MAX_THREAD: usize = 16;

/// Idle time after which a default worker releases its stack.
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(10);

/// Hook run once on a blocking worker thread before its first job.
///
/// A platform uses it to apply an efficiency-core affinity or a background QoS
/// class to the worker without the scheduler naming any operating-system call.
/// The default is no hook, so an ordinary core pays nothing.
pub type WorkerInit = fn();

/// Configuration of a [`BlockingPool`].
#[derive(Debug, Clone, Copy)]
pub struct BlockingCfg {
  /// Upper bound of worker threads alive at the same time.
  pub max_thread: NonZeroUsize,
  /// Idle time after which a worker exits.
  ///
  /// [`Duration::ZERO`] retires every worker right after its job, so a burst
  /// never leaves a parked thread behind. A value overflowing
  /// [`std::time::Instant`] keeps an idle worker parked until new work arrives
  /// or the pool closes.
  pub idle_timeout: Duration,
  /// Stack size requested for each worker, or the platform default.
  pub stack_size: Option<usize>,
  /// Optional hook applied to each worker thread before its first job.
  pub worker_init: Option<WorkerInit>,
}

const _: () = assert!(DEFAULT_MAX_THREAD > 0);

impl BlockingCfg {
  /// Creates the conservative default configuration.
  pub const fn new() -> Self {
    Self {
      max_thread: NonZeroUsize::MIN.saturating_add(DEFAULT_MAX_THREAD - 1),
      idle_timeout: DEFAULT_IDLE_TIMEOUT,
      stack_size: None,
      worker_init: None,
    }
  }

  /// Sets the upper bound of live worker threads.
  #[inline]
  pub const fn with_max_thread(mut self, max_thread: NonZeroUsize) -> Self {
    self.max_thread = max_thread;
    self
  }

  /// Sets the idle time after which a worker exits.
  #[inline]
  pub const fn with_idle_timeout(mut self, idle_timeout: Duration) -> Self {
    self.idle_timeout = idle_timeout;
    self
  }

  /// Installs a hook run on each worker thread before its first job.
  #[inline]
  pub const fn with_worker_init(mut self, worker_init: Option<WorkerInit>) -> Self {
    self.worker_init = worker_init;
    self
  }
}

impl Default for BlockingCfg {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl PartialEq for BlockingCfg {
  fn eq(&self, other: &Self) -> bool {
    self.max_thread == other.max_thread
      && self.idle_timeout == other.idle_timeout
      && self.stack_size == other.stack_size
      && match (self.worker_init, other.worker_init) {
        (None, None) => true,
        // A derived comparison warns because a function address is not a stable
        // identity; `fn_addr_eq` states the intended pointer comparison.
        (Some(lhs), Some(rhs)) => fn_addr_eq(lhs, rhs),
        _ => false,
      }
  }
}

impl Eq for BlockingCfg {}

/// Offloads `f` to the blocking pool of the context entered on this thread.
///
/// # Errors
///
/// Returns [`ExecError::NoExecutor`] when no context is entered, and
/// [`ExecError::Closed`] when the context already began shutting down.
pub fn try_spawn_blocking<F, R>(f: F) -> Result<BlockingHandle<R>, ExecError>
where
  F: FnOnce() -> R + Send + 'static,
  R: Send + 'static,
{
  spawn_blocking_current(f)
}

/// Offloads `f` to the blocking pool with a cancellation flag raised when the
/// returned handle is cancelled or dropped.
///
/// The closure receives a [`BlockingCancel`] clone and can stop long-running
/// work once nobody awaits the result.
///
/// # Errors
///
/// Returns [`ExecError::NoExecutor`] when no context is entered, and
/// [`ExecError::Closed`] when the context already began shutting down.
pub fn try_spawn_blocking_cancellable<F, R>(f: F) -> Result<BlockingHandle<R>, ExecError>
where
  F: FnOnce(BlockingCancel) -> R + Send + 'static,
  R: Send + 'static,
{
  spawn_blocking_current_cancellable(f)
}

/// Offloads `f` to the blocking pool of the context entered on this thread.
///
/// The pool is created on first use, so a core that never calls this function
/// owns no worker thread and no queue.
///
/// # Panics
///
/// Panics when no context is entered, which is a programming error. Use
/// [`try_spawn_blocking`] to handle the missing executor. A context that shut
/// down while the call raced it yields a handle completing with
/// [`ExecError::Closed`] instead of a panic.
#[track_caller]
pub fn spawn_blocking<F, R>(f: F) -> BlockingHandle<R>
where
  F: FnOnce() -> R + Send + 'static,
  R: Send + 'static,
{
  match try_spawn_blocking(f) {
    Ok(handle) => handle,
    Err(err @ ExecError::NoExecutor) => panic!("{err}"),
    Err(_) => BlockingHandle::closed(),
  }
}

mod cold_pool {
  #![expect(
    clippy::disallowed_types,
    reason = "the blocking worker pool hands jobs to operating system threads and must track OS join handles"
  )]
  #![expect(
    clippy::disallowed_methods,
    reason = "this module is the pool that owns the operating system worker threads"
  )]

  use core::{
    cell::{Cell, RefCell},
    marker::PhantomData,
    mem,
    sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering},
  };
  use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex},
    thread::{self, JoinHandle},
    time::Instant,
  };

  use hio_queue::{Backoff, MpmcSeg, RawQueue, barrier, park};
  use hio_trait::RemoteWake;

  use super::BlockingCfg;
  use crate::{
    blocking_job::{
      BlockingCancel, BlockingHandle, BlockingJob, job_pair, job_pair_cancellable, lock,
    },
    waker::WakeHook,
  };

  /// Cold worker thread metadata guarded only during spawn, retire and shutdown.
  struct WorkerMeta {
    /// Join handle of each worker that was not reaped yet.
    thread_li: Vec<(u64, JoinHandle<()>)>,
    /// Identifier of each worker that already left its loop.
    exited_li: Vec<u64>,
  }

  /// State shared with every worker of one pool.
  struct PoolShared {
    /// Configuration given at construction.
    cfg: BlockingCfg,
    /// Effective worker bound, never zero.
    max_thread: usize,
    /// Lock-free MPMC queue of pending blocking jobs.
    job_li: MpmcSeg<BlockingJob>,
    /// Workers that are alive.
    live_cnt: AtomicUsize,
    /// Workers parked on the idle futex.
    idle_cnt: AtomicUsize,
    /// Generation sequence used for `park::wait` / `park::wake_*`.
    wake_seq: AtomicU32,
    /// Set by `shutdown`; later jobs are refused.
    closed: AtomicBool,
    /// Fast flag set while holding `meta` when at least one worker exited.
    has_exited: AtomicBool,
    /// Cold thread-handle tracking.
    meta: Mutex<WorkerMeta>,
  }

  /// Reserves one live-worker slot while the pool is below `max_thread`.
  ///
  /// Returns `false` when every slot is taken, so both the spawn path and a
  /// worker that reclaims its own slot race on the same single compare-exchange
  /// loop.
  fn claim_live(shared: &PoolShared) -> bool {
    let mut cur = shared.live_cnt.load(Ordering::Acquire);
    while cur < shared.max_thread {
      match shared
        .live_cnt
        .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
      {
        Ok(_) => return true,
        Err(actual) => cur = actual,
      }
    }
    false
  }

  /// On-demand blocking worker pool of one core.
  ///
  /// The pool is `!Send + !Sync`: it belongs to the core that created it, while
  /// the workers reach the shared state through an `Arc` clone. No worker is
  /// created before the first [`BlockingPool::spawn`], and each one exits after
  /// the configured idle time, so an unused core keeps zero worker thread.
  pub struct BlockingPool {
    /// State shared with the workers.
    shared: Arc<PoolShared>,
    /// Number of jobs submitted on the owning core since creation.
    submit_cnt: Cell<u64>,
    /// Source of the next worker name suffix.
    next_worker_id: RefCell<u64>,
    /// Wake hook inherited by every job spawned on this core.
    wake_hook: RefCell<Option<WakeHook>>,
    /// Keeps the pool `!Send + !Sync`.
    _marker: PhantomData<*mut ()>,
  }

  impl BlockingPool {
    /// Creates an empty pool that starts its workers on demand.
    pub fn new(cfg: BlockingCfg) -> Self {
      Self::with_wake_hook(cfg, None)
    }

    /// Creates an empty pool whose job completions also signal `wake`.
    pub fn with_wake<W: RemoteWake>(cfg: BlockingCfg, wake: W) -> Self {
      Self::with_wake_hook(cfg, Some(WakeHook::new(wake)))
    }

    /// Creates an empty pool with an optional loop wake hook.
    pub(crate) fn with_wake_hook(cfg: BlockingCfg, wake_hook: Option<WakeHook>) -> Self {
      Self {
        shared: Arc::new(PoolShared {
          cfg,
          max_thread: cfg.max_thread.get(),
          job_li: MpmcSeg::new(),
          live_cnt: AtomicUsize::new(0),
          idle_cnt: AtomicUsize::new(0),
          wake_seq: AtomicU32::new(0),
          closed: AtomicBool::new(false),
          has_exited: AtomicBool::new(false),
          meta: Mutex::new(WorkerMeta {
            thread_li: Vec::new(),
            exited_li: Vec::new(),
          }),
        }),
        submit_cnt: Cell::new(0),
        next_worker_id: RefCell::new(0),
        wake_hook: RefCell::new(wake_hook),
        _marker: PhantomData,
      }
    }

    /// Replaces the hook signalled when a job finishes.
    pub(crate) fn set_wake_hook(&self, hook: WakeHook) {
      let old = self.wake_hook.borrow_mut().replace(hook);
      drop(old);
    }

    /// Number of live workers, zero before the first job.
    pub fn worker_cnt(&self) -> usize {
      self.shared.live_cnt.load(Ordering::Acquire)
    }

    /// Number of workers currently parked on the idle wait.
    pub fn idle_cnt(&self) -> usize {
      self.shared.idle_cnt.load(Ordering::Acquire)
    }

    /// Number of jobs queued but not started yet.
    pub fn pending_cnt(&self) -> usize {
      self.shared.job_li.len()
    }

    /// Number of jobs submitted to this pool since creation.
    pub fn submit_cnt(&self) -> u64 {
      self.submit_cnt.get()
    }

    /// Queues `f` and returns the future that yields its output.
    ///
    /// A worker starts when every live worker is busy, up to `max_thread`; a
    /// closed pool returns a handle completing with [`crate::ExecError::Closed`].
    pub fn spawn<F, R>(&self, f: F) -> BlockingHandle<R>
    where
      F: FnOnce() -> R + Send + 'static,
      R: Send + 'static,
    {
      self.submit(|hook| job_pair(f, hook))
    }

    /// Queues a cancellable `f` and returns the future that yields its output.
    ///
    /// The closure receives a [`BlockingCancel`] clone that is raised when the
    /// returned handle is cancelled or dropped.
    pub fn spawn_cancellable<F, R>(&self, f: F) -> BlockingHandle<R>
    where
      F: FnOnce(BlockingCancel) -> R + Send + 'static,
      R: Send + 'static,
    {
      self.submit(|hook| job_pair_cancellable(f, hook))
    }

    /// Queues one built job, starts a worker when needed, and returns its handle.
    fn submit<R>(
      &self,
      build: impl FnOnce(Option<WakeHook>) -> (BlockingHandle<R>, BlockingJob),
    ) -> BlockingHandle<R>
    where
      R: Send + 'static,
    {
      self.reap_exited();
      if self.shared.closed.load(Ordering::Acquire) {
        return BlockingHandle::closed();
      }
      self.submit_cnt.set(self.submit_cnt.get().saturating_add(1));
      let hook = self.wake_hook.borrow().clone();
      let (handle, job) = build(hook);
      self.shared.job_li.push(job);
      barrier::light_barrier();

      // Dekker pair with `worker_loop`: the worker publishes `idle_cnt` and
      // then rechecks `job_li`, so this probe must not be reordered before the
      // push. `light_barrier` closes the hot edge while the worker's
      // `heavy_barrier` closes the cold edge; the probe itself only needs an
      // acquire load.
      let idle = self.shared.idle_cnt.load(Ordering::Acquire);
      if idle > 0 {
        self.shared.wake_seq.fetch_add(1, Ordering::Release);
        park::wake_one(&self.shared.wake_seq);
      }

      if self.shared.job_li.len() > idle
        && let Some(worker_id) = self.try_claim_worker()
      {
        self.start_worker(worker_id);
      }
      handle
    }

    /// Reserves one worker slot up to `max_thread` without locking `meta`.
    fn try_claim_worker(&self) -> Option<u64> {
      if !claim_live(&self.shared) {
        return None;
      }
      let mut next = self.next_worker_id.borrow_mut();
      *next = next.wrapping_add(1);
      if *next == 0 {
        *next = 1;
      }
      Some(*next)
    }

    /// Starts one worker thread named after `worker_id`.
    fn start_worker(&self, worker_id: u64) {
      let mut builder = thread::Builder::new().name(worker_name(worker_id));
      if let Some(size) = self.shared.cfg.stack_size {
        builder = builder.stack_size(size);
      }
      let shared = Arc::clone(&self.shared);
      let join = match builder.spawn(move || worker_loop(&shared, worker_id)) {
        Ok(join) => join,
        Err(_) => {
          self.fail_pending();
          return;
        }
      };
      // A worker whose job queue was empty may have exited before its handle
      // reached the pool; joining it here keeps the exit lists consistent.
      let early = {
        let mut meta = lock(&self.shared.meta);
        match meta.exited_li.iter().position(|&id| id == worker_id) {
          Some(pos) => {
            meta.exited_li.swap_remove(pos);
            if meta.exited_li.is_empty() {
              self.shared.has_exited.store(false, Ordering::Release);
            }
            Some(join)
          }
          None => {
            meta.thread_li.push((worker_id, join));
            None
          }
        }
      };
      if let Some(join) = early {
        // A worker panic stays contained in its own thread; the guard already
        // restored every counter when the thread unwound.
        let _ = join.join();
      }
    }

    /// Fails the queued jobs when no worker could be started.
    ///
    /// Without a live worker nothing would ever pop them, so their handles
    /// complete with [`crate::ExecError::Closed`] instead of hanging forever.
    fn fail_pending(&self) {
      let leftover = if self.shared.live_cnt.fetch_sub(1, Ordering::AcqRel) == 1 {
        drain_pending(&self.shared.job_li)
      } else {
        Vec::new()
      };
      drop(leftover);
    }

    /// Joins the workers that left since the last spawn.
    fn reap_exited(&self) {
      if !self.shared.has_exited.load(Ordering::Acquire) {
        return;
      }
      let done_li = {
        let mut meta = lock(&self.shared.meta);
        if meta.exited_li.is_empty() {
          self.shared.has_exited.store(false, Ordering::Release);
          return;
        }
        // Moving the exit set out lets `extract_if` borrow the join list while
        // the membership test reads the other field, and every handle it yields
        // leaves the list in one pass.
        let exited_li = mem::take(&mut meta.exited_li);
        let done_li: Vec<JoinHandle<()>> = meta
          .thread_li
          .extract_if(.., |(id, _)| exited_li.contains(id))
          .map(|(_, join)| join)
          .collect();
        self.shared.has_exited.store(false, Ordering::Release);
        done_li
      };
      for join in done_li {
        // Contain an unwound worker instead of propagating its panic to the
        // core that reaps it.
        let _ = join.join();
      }
    }

    /// Stops every worker and fails the jobs still queued.
    ///
    /// The queued jobs complete with [`crate::ExecError::Closed`] before any worker is
    /// joined, so an awaiting handle never hangs on a pool that goes away. A
    /// worker that unwound is joined without propagating its panic.
    pub fn shutdown(&self) {
      self.shutdown_inner();
    }

    /// Stops every worker from a `Drop` path without surfacing worker panics.
    pub(crate) fn shutdown_in_drop(&self) {
      self.shutdown_inner();
    }

    /// Shared teardown body used by [`Self::shutdown`] and `Drop`.
    fn shutdown_inner(&self) {
      self.shared.closed.store(true, Ordering::Release);
      self.shared.wake_seq.fetch_add(1, Ordering::AcqRel);
      barrier::heavy_barrier();
      park::wake_all(&self.shared.wake_seq);
      let leftover = drain_pending(&self.shared.job_li);
      let join_li = {
        let mut meta = lock(&self.shared.meta);
        mem::take(&mut meta.thread_li)
      };
      drop(leftover);
      for (_, join) in join_li {
        // A panicking worker must never propagate into the host thread that
        // tears the pool down, including from `Drop`.
        let _ = join.join();
      }
      {
        let mut meta = lock(&self.shared.meta);
        meta.exited_li.clear();
        self.shared.has_exited.store(false, Ordering::Release);
      }
      let _ = self.shared.job_li.trim_spare();
    }
  }

  impl Drop for BlockingPool {
    fn drop(&mut self) {
      self.shutdown_in_drop();
    }
  }

  /// Drains any unstarted jobs so dropping them completes handles with `Closed`.
  fn drain_pending(job_li: &MpmcSeg<BlockingJob>) -> Vec<BlockingJob> {
    let mut leftover = Vec::new();
    // SAFETY: the MPMC job queue admits any consumer.
    while let Some(job) = unsafe { job_li.try_pop() } {
      leftover.push(job);
    }
    leftover
  }

  /// Restores the pool counters when a worker leaves its loop.
  ///
  /// The guard also covers an unexpected unwind, so a panicking worker never
  /// leaves a stale live count behind.
  struct WorkerGuard<'a> {
    /// Pool the worker belongs to.
    shared: &'a PoolShared,
    /// Identifier recorded in the exit list.
    worker_id: u64,
    /// Whether the worker is still counted in `live_cnt`.
    active: bool,
  }

  impl Drop for WorkerGuard<'_> {
    fn drop(&mut self) {
      if !self.active {
        return;
      }
      let prev = self.shared.live_cnt.fetch_sub(1, Ordering::AcqRel);
      record_exited(self.shared, self.worker_id);
      if prev == 1 && self.shared.closed.load(Ordering::Acquire) {
        let leftover = drain_pending(&self.shared.job_li);
        drop(leftover);
      }
    }
  }

  /// Records `worker_id` in the cold exit list for reaping on the core thread.
  fn record_exited(shared: &PoolShared, worker_id: u64) {
    let mut meta = lock(&shared.meta);
    meta.exited_li.push(worker_id);
    shared.has_exited.store(true, Ordering::Release);
  }

  /// Attempts to retire this worker; returns `false` if a newly queued job claimed it back.
  fn try_retire(shared: &PoolShared, worker_id: u64, guard: &mut WorkerGuard<'_>) -> bool {
    shared.live_cnt.fetch_sub(1, Ordering::AcqRel);
    barrier::heavy_barrier();
    if !shared.closed.load(Ordering::Acquire) && !shared.job_li.is_empty() && claim_live(shared) {
      return false;
    }
    record_exited(shared, worker_id);
    guard.active = false;
    true
  }

  /// Waits briefly with exponential backoff when a writer has advanced `tail`
  /// (`!is_empty()`) before publishing `SLOT_READY`, avoiding `heavy_barrier` spin.
  fn spin_for_published(shared: &PoolShared) -> Option<BlockingJob> {
    let mut backoff = Backoff::new();
    while !shared.job_li.is_empty() && !shared.closed.load(Ordering::Acquire) {
      // SAFETY: the MPMC job queue admits any consumer.
      if let Some(job) = unsafe { shared.job_li.try_pop() } {
        return Some(job);
      }
      backoff.snooze();
    }
    None
  }

  /// Runs jobs of `shared` until the pool closes or this worker idles out.
  fn worker_loop(shared: &PoolShared, worker_id: u64) {
    let mut guard = WorkerGuard {
      shared,
      worker_id,
      active: true,
    };
    // The hook runs on the worker itself, before it can take a job, so a
    // platform affinity or QoS setting is already in force for every job. A
    // panicking hook is contained here so the worker and its pending job stay
    // alive and the host thread never inherits the panic.
    if let Some(init) = shared.cfg.worker_init {
      let _ = catch_unwind(AssertUnwindSafe(init));
    }
    'work: loop {
      // SAFETY: the MPMC job queue admits any consumer.
      if let Some(job) = unsafe { shared.job_li.try_pop() } {
        job.exec();
        continue 'work;
      }
      if shared.closed.load(Ordering::Acquire) {
        return;
      }
      if shared.cfg.idle_timeout.is_zero() {
        if try_retire(shared, worker_id, &mut guard) {
          return;
        }
        if let Some(job) = spin_for_published(shared) {
          job.exec();
        }
        continue 'work;
      }

      let deadline = Instant::now().checked_add(shared.cfg.idle_timeout);
      loop {
        // Dekker pair with `spawn`: publish `idle_cnt` with a release store and
        // close the cold edge with `heavy_barrier` before snapshotting `wake_seq`
        // and rechecking `job_li` / `closed`. A job pushed after `light_barrier`
        // either is popped below or observes `idle_cnt > 0` and advances
        // `wake_seq` before this worker parks.
        shared.idle_cnt.fetch_add(1, Ordering::Release);
        barrier::heavy_barrier();
        let seq = shared.wake_seq.load(Ordering::Acquire);
        // SAFETY: the MPMC job queue admits any consumer.
        if let Some(job) = unsafe { shared.job_li.try_pop() } {
          shared.idle_cnt.fetch_sub(1, Ordering::Relaxed);
          job.exec();
          continue 'work;
        }
        if shared.closed.load(Ordering::Acquire) {
          shared.idle_cnt.fetch_sub(1, Ordering::Relaxed);
          return;
        }
        let woken = match deadline {
          Some(dl) => match dl.checked_duration_since(Instant::now()) {
            Some(rem) if !rem.is_zero() => park::wait_timeout(&shared.wake_seq, seq, rem),
            _ => false,
          },
          // A deadline beyond the representable range never arrives, so the
          // worker parks until new work or the shutdown.
          None => {
            park::wait(&shared.wake_seq, seq);
            true
          }
        };
        shared.idle_cnt.fetch_sub(1, Ordering::Relaxed);

        // SAFETY: the MPMC job queue admits any consumer.
        if let Some(job) = unsafe { shared.job_li.try_pop() } {
          job.exec();
          continue 'work;
        }
        if shared.closed.load(Ordering::Acquire) {
          return;
        }
        if !woken {
          if try_retire(shared, worker_id, &mut guard) {
            return;
          }
          if let Some(job) = spin_for_published(shared) {
            job.exec();
          }
          continue 'work;
        }
      }
    }
  }

  /// Thread name of the worker `worker_id`.
  fn worker_name(worker_id: u64) -> String {
    format!("hio-blk-{worker_id}")
  }
}
