//! Behavior of the on-demand blocking worker pool.
//!
//! The tests drive the returned futures by polling them on the test thread with
//! a no-op waker, so a worker publishing a result is the only event that makes
//! progress. Every wait is bounded by a tick count instead of an exact wall
//! clock reading: Miri virtualizes time and schedules threads far slower than
//! the host.

#![expect(
  clippy::disallowed_methods,
  clippy::disallowed_types,
  reason = "the test crosses a real thread boundary to exercise the cross-core wake and process path"
)]
use core::num::NonZeroUsize;
#[cfg(panic = "unwind")]
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::{
  future::Future,
  io,
  pin::pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, Sender},
  },
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
  thread,
  time::Duration,
};

use hio_exec::{
  BlockingCfg, BlockingPool, CoreContext, ExecError, JoinResultExt, spawn_blocking, spawn_local,
  try_spawn_blocking,
};
use hio_trait::{IoResult, RemoteWake};

/// Idle bound used by the tests.
///
/// Miri virtualizes the idle wait, so a zero bound keeps every worker
/// deterministic while still exercising the retirement path.
#[cfg(miri)]
const IDLE_TIMEOUT: Duration = Duration::ZERO;
/// Idle bound used by the tests: short enough to observe the shrink quickly.
#[cfg(not(miri))]
const IDLE_TIMEOUT: Duration = Duration::from_millis(20);

/// Polls allowed before a helper gives up; Miri needs more virtual ticks.
const TICK_MAX: usize = 20_000;

/// Longest a channel receive waits for a worker signal.
const WAIT: Duration = Duration::from_secs(30);

/// Jobs used by the burst test; Miri schedules far fewer threads.
#[cfg(miri)]
const BURST_CNT: usize = 12;
/// Jobs used by the burst test.
#[cfg(not(miri))]
const BURST_CNT: usize = 50;

/// Worker bound used by the burst test.
#[cfg(miri)]
const BURST_WORKER_MAX: usize = 2;
/// Worker bound used by the burst test.
#[cfg(not(miri))]
const BURST_WORKER_MAX: usize = 8;

/// Idle bound of the single-worker park/wake test.
///
/// A lost wake-up must outlive the poll budget of `block_on`, otherwise the
/// idle timeout would deliver the job anyway and mask the regression.
const PARK_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Rounds the single-worker park/wake test alternates park and spawn.
#[cfg(miri)]
const PARK_ROUND_CNT: usize = 8;
/// Rounds the single-worker park/wake test alternates park and spawn.
#[cfg(not(miri))]
const PARK_ROUND_CNT: usize = 200;

/// Simultaneous worker count the scale test waits for; Miri runs fewer.
#[cfg(miri)]
const SCALE_MAX: usize = 2;
/// Simultaneous worker count the scale test waits for.
#[cfg(not(miri))]
const SCALE_MAX: usize = 4;

/// Configuration shared by the pool tests.
fn pool_cfg(max_thread: usize) -> BlockingCfg {
  BlockingCfg {
    max_thread: NonZeroUsize::new(max_thread).unwrap(),
    idle_timeout: IDLE_TIMEOUT,
    ..BlockingCfg::new()
  }
}

/// Polls `fut` on this thread until it reports ready.
fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  for _ in 0..TICK_MAX {
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(out) => return out,
      Poll::Pending => thread::sleep(Duration::from_millis(1)),
    }
  }
  panic!("future did not complete in time");
}

/// Sleeps until `cond` holds or the tick budget is exhausted.
fn wait_until(mut cond: impl FnMut() -> bool) {
  for _ in 0..TICK_MAX {
    if cond() {
      return;
    }
    thread::sleep(Duration::from_millis(1));
  }
  panic!("condition did not hold in time");
}

/// Reports through a channel whether its closure ever ran.
struct RunProbe {
  /// Set by the closure body before the probe is released.
  ran: bool,
  /// Reports the flag when the probe drops.
  tx: Sender<bool>,
}

impl RunProbe {
  /// Records that the closure body executed.
  fn mark(&mut self) {
    self.ran = true;
  }
}

impl Drop for RunProbe {
  fn drop(&mut self) {
    let _ = self.tx.send(self.ran);
  }
}

/// Reports through a channel when a result value is dropped.
struct ResultProbe {
  /// Signalled by the destructor.
  tx: Sender<()>,
}

impl Drop for ResultProbe {
  fn drop(&mut self) {
    let _ = self.tx.send(());
  }
}

/// Wakes the test loop by sending one token through a channel.
#[derive(Clone)]
struct ChanWake {
  /// Token channel shared with the test.
  tx: Sender<()>,
}

impl RemoteWake for ChanWake {
  fn wake(&self) -> IoResult<()> {
    self
      .tx
      .send(())
      .map_err(|_| io::Error::other("wake receiver gone").into())
  }
}

/// Vtable of a waker that reports every wake through a token channel.
static CHAN_WAKER_VTABLE: RawWakerVTable = RawWakerVTable::new(
  chan_waker_clone,
  chan_waker_wake,
  chan_waker_wake_ref,
  chan_waker_release,
);

/// Builds a waker that sends one token through `tx` on every wake.
///
/// The sender owns no `Arc` or atomic in test code, so the workspace ban on
/// cross-core primitives still holds, and a wake from a worker thread reaches
/// the test thread through the channel.
fn chan_waker(tx: &Sender<()>) -> Waker {
  let data = Box::into_raw(Box::new(tx.clone())).cast::<()>();
  // SAFETY: `data` is the boxed sender the vtable functions expect, and every
  // function below upholds the `RawWaker` contract.
  unsafe { Waker::from_raw(RawWaker::new(data, &CHAN_WAKER_VTABLE)) }
}

/// Clones the boxed sender into a fresh raw waker.
fn chan_waker_clone(data: *const ()) -> RawWaker {
  // SAFETY: `data` came from `chan_waker`, which boxes a `Sender`.
  let tx = unsafe { &*data.cast::<Sender<()>>() };
  let clone = Box::into_raw(Box::new(tx.clone())).cast::<()>();
  RawWaker::new(clone, &CHAN_WAKER_VTABLE)
}

/// Sends one token and releases the boxed sender.
fn chan_waker_wake(data: *const ()) {
  // SAFETY: `wake` consumes the waker, so the boxed sender is reclaimed exactly
  // once here.
  let tx = unsafe { Box::from_raw(data.cast_mut().cast::<Sender<()>>()) };
  let _ = tx.send(());
}

/// Sends one token while leaving the boxed sender owned by the caller.
fn chan_waker_wake_ref(data: *const ()) {
  // SAFETY: `wake_by_ref` keeps ownership of `data`, so the box stays alive for
  // this call.
  let tx = unsafe { &*data.cast::<Sender<()>>() };
  let _ = tx.send(());
}

/// Releases the boxed sender of a dropped waker.
fn chan_waker_release(data: *const ()) {
  // SAFETY: the waker owned `data` and is consumed here, so the box is
  // reclaimed exactly once.
  drop(unsafe { Box::from_raw(data.cast_mut().cast::<Sender<()>>()) });
}

/// Reports whether its closure ran, then panics from the destructor.
#[cfg(panic = "unwind")]
struct DropPanic {
  /// Set by the closure body when it executed.
  ran: bool,
  /// Reports the flag before the destructor panics.
  tx: Sender<bool>,
}

#[cfg(panic = "unwind")]
impl DropPanic {
  /// Records that the closure body executed.
  fn mark(&mut self) {
    self.ran = true;
  }
}

#[cfg(panic = "unwind")]
impl Drop for DropPanic {
  fn drop(&mut self) {
    let _ = self.tx.send(self.ran);
    panic!("destructor panic");
  }
}

#[test]
fn lazy_zero_thread_when_unused() {
  let ctx = CoreContext::new();
  assert!(!ctx.has_blocking_pool());
  assert_eq!(ctx.blocking_worker_cnt(), 0);
  let join = {
    let _guard = ctx.enter();
    spawn_local(async { 7u32 })
  };
  let _guard = ctx.enter();
  ctx.drive_until_idle();
  assert_eq!(block_on(join).unwrap(), 7);
  // Driving local tasks must not create the off-core pool.
  assert!(!ctx.has_blocking_pool());
  assert_eq!(ctx.blocking_worker_cnt(), 0);
}

#[test]
fn burst_fifty_offload_and_reclaim() {
  let pool = BlockingPool::new(pool_cfg(BURST_WORKER_MAX));
  assert_eq!(pool.worker_cnt(), 0);
  let handle_li: Vec<_> = (0..BURST_CNT)
    .map(|idx| pool.spawn(move || idx * 2))
    .collect();
  for (idx, handle) in handle_li.into_iter().enumerate() {
    // Every handle receives its own output, even under out-of-order execution.
    assert_eq!(block_on(handle).unwrap(), idx * 2);
  }
  assert_eq!(pool.pending_cnt(), 0);
  // Every worker releases its stack once the burst is over.
  wait_until(|| pool.worker_cnt() == 0);
  assert_eq!(pool.worker_cnt(), 0);
}

#[test]
fn scale_to_max_and_shrink_to_zero() {
  let pool = BlockingPool::new(pool_cfg(SCALE_MAX));
  let (start_tx, start_rx) = mpsc::channel::<()>();
  let mut gate_li = Vec::new();
  let mut job_li = Vec::new();
  for idx in 0..SCALE_MAX {
    // Each closure parks on its own gate, so the pool must reach its bound.
    let (gate_tx, gate_rx) = mpsc::channel::<()>();
    gate_li.push(gate_tx);
    let start_tx = start_tx.clone();
    job_li.push(pool.spawn(move || {
      let _ = start_tx.send(());
      let _ = gate_rx.recv();
      idx
    }));
  }
  drop(start_tx);
  for _ in 0..SCALE_MAX {
    start_rx.recv_timeout(WAIT).expect("job must start");
  }
  wait_until(|| pool.worker_cnt() == SCALE_MAX);
  // Releasing every gate drains the queue and releases every worker stack.
  drop(gate_li);
  for (idx, handle) in job_li.into_iter().enumerate() {
    assert_eq!(block_on(handle).unwrap(), idx);
  }
  wait_until(|| pool.worker_cnt() == 0);
  assert_eq!(pool.idle_cnt(), 0);
}

#[test]
fn early_drop_cancel_and_no_leak() {
  let pool = BlockingPool::new(pool_cfg(1));
  let (gate_tx, gate_rx) = mpsc::channel::<()>();
  // Occupy the only worker so the next job stays queued.
  let busy = pool.spawn(move || {
    let _ = gate_rx.recv();
    1u8
  });
  wait_until(|| pool.pending_cnt() == 0);

  // A job cancelled while still queued must never run its closure.
  let (probe_tx, probe_rx) = mpsc::channel::<bool>();
  let mut probe = RunProbe {
    ran: false,
    tx: probe_tx,
  };
  let queued = pool.spawn(move || {
    probe.mark();
    2usize
  });
  queued.cancel();
  assert!(queued.is_finished());
  drop(queued);
  gate_tx.send(()).unwrap();
  assert!(!probe_rx.recv_timeout(WAIT).unwrap());
  assert_eq!(block_on(busy).unwrap(), 1);

  // A job cancelled while running drops its output instead of leaking it.
  let (start_tx, start_rx) = mpsc::channel::<()>();
  let (hold_tx, hold_rx) = mpsc::channel::<()>();
  let (result_tx, result_rx) = mpsc::channel::<()>();
  let running = pool.spawn(move || {
    let _ = start_tx.send(());
    let _ = hold_rx.recv();
    ResultProbe { tx: result_tx }
  });
  start_rx.recv_timeout(WAIT).unwrap();
  drop(running);
  hold_tx.send(()).unwrap();
  result_rx
    .recv_timeout(WAIT)
    .expect("an orphaned result must be dropped");
  assert_eq!(pool.pending_cnt(), 0);
}

#[test]
fn single_worker_wakes_from_park_each_round() {
  // `max_thread = 1`: once the only worker published `idle_cnt` and rechecked
  // the queue, every later job must be delivered through `wake_seq`. The long
  // idle bound makes a lost wake-up stall past the poll budget instead of being
  // repaired by the timer, so the test only passes when the relaxed load in
  // `spawn` cannot be reordered before the push.
  let pool = BlockingPool::new(BlockingCfg {
    max_thread: NonZeroUsize::MIN,
    idle_timeout: PARK_IDLE_TIMEOUT,
    ..BlockingCfg::new()
  });
  // The first job starts the only worker; every later one must reach it while
  // it is parked.
  assert_eq!(block_on(pool.spawn(|| 0usize)).unwrap(), 0);
  for round in 1..PARK_ROUND_CNT {
    // Wait for the park window before publishing, so the wake path and not the
    // empty-queue fast path has to hand the job over.
    wait_until(|| pool.idle_cnt() == 1);
    assert_eq!(block_on(pool.spawn(move || round)).unwrap(), round);
  }
  // The single worker stays alive: it never paid the idle timeout.
  wait_until(|| pool.idle_cnt() == 1);
  assert_eq!(pool.worker_cnt(), 1);
  pool.shutdown();
}

#[test]
fn idle_shrink_to_zero() {
  let pool = BlockingPool::new(pool_cfg(4));
  assert_eq!(pool.worker_cnt(), 0);
  assert_eq!(block_on(pool.spawn(|| 1u8)).unwrap(), 1);
  wait_until(|| pool.worker_cnt() == 0);
  assert_eq!(pool.idle_cnt(), 0);
  // The pool must grow again after every worker released its stack.
  let handle_li: Vec<_> = (0..4).map(|idx| pool.spawn(move || idx + 1)).collect();
  for (idx, handle) in handle_li.into_iter().enumerate() {
    assert_eq!(block_on(handle).unwrap(), idx + 1);
  }
  wait_until(|| pool.worker_cnt() == 0);
}

#[test]
fn explicit_cancel_wake_waiter() {
  let pool = BlockingPool::new(pool_cfg(1));
  let (gate_tx, gate_rx) = mpsc::channel::<()>();
  // Occupy the only worker so the polled job stays queued.
  let busy = pool.spawn(move || {
    let _ = gate_rx.recv();
    1u8
  });
  wait_until(|| pool.pending_cnt() == 0);
  let (wake_tx, wake_rx) = mpsc::channel::<()>();
  let waker = chan_waker(&wake_tx);
  let mut cx = Context::from_waker(&waker);
  let mut pending = pin!(pool.spawn(|| 2u8));
  assert!(pending.as_mut().poll(&mut cx).is_pending());
  // An explicit cancel wakes the task parked on the handle at once.
  pending.as_ref().cancel();
  wake_rx
    .recv_timeout(WAIT)
    .expect("cancel must wake the awaiting task");
  assert_eq!(
    pending.as_mut().poll(&mut cx).map(|res| res.exec_error()),
    Poll::Ready(Some(ExecError::Cancelled))
  );
  gate_tx.send(()).unwrap();
  assert_eq!(block_on(busy).unwrap(), 1);
}

#[cfg(panic = "unwind")]
#[test]
fn panic_captured_as_exec_error() {
  let pool = BlockingPool::new(pool_cfg(1));
  let panicked = block_on(pool.spawn(|| -> u8 { panic!("offloaded panic") }));
  assert!(panicked.is_panicked());
  // The worker survives the panic and serves the next job.
  assert_eq!(block_on(pool.spawn(|| 5u8)).unwrap(), 5);
}

#[test]
fn remote_wake_notified_on_complete() {
  let (tx, rx) = mpsc::channel::<()>();
  let ctx = CoreContext::new();
  ctx.set_remote_wake(ChanWake { tx });
  let join = {
    let _guard = ctx.enter();
    spawn_local(async { spawn_blocking(|| 41u32 + 1).await })
  };
  {
    let _guard = ctx.enter();
    // The task polls the offloaded future and parks on it.
    ctx.drive_until_idle();
  }
  // The completion must signal the installed wake source, with no polling help.
  rx.recv_timeout(WAIT)
    .expect("blocking completion must wake the loop");
  {
    let _guard = ctx.enter();
    ctx.drive_until_idle();
  }
  assert_eq!(block_on(join).unwrap().unwrap(), 42);

  // A standalone pool installed with its own wake source behaves the same.
  let (tx2, rx2) = mpsc::channel::<()>();
  let pool = BlockingPool::with_wake(pool_cfg(1), ChanWake { tx: tx2 });
  let handle = pool.spawn(|| 3u8);
  rx2
    .recv_timeout(WAIT)
    .expect("a completion with no waiter must still wake the loop");
  assert_eq!(block_on(handle).unwrap(), 3);
}

#[test]
fn pool_shutdown_unblock_and_no_executor() {
  // Outside any context the fallible entry point reports the missing executor.
  assert_eq!(
    try_spawn_blocking(|| 1u8).err(),
    Some(ExecError::NoExecutor)
  );

  let pool = BlockingPool::new(pool_cfg(1));
  let (gate_tx, gate_rx) = mpsc::channel::<()>();
  let (drain_tx, drain_rx) = mpsc::channel::<bool>();
  let busy = pool.spawn(move || {
    let _ = gate_rx.recv();
    1u8
  });
  wait_until(|| pool.pending_cnt() == 0);

  // The queued closure signals its own drop, which lets the release happen only
  // after `shutdown` drained the queue: the worker stays blocked until then.
  let mut probe = RunProbe {
    ran: false,
    tx: drain_tx,
  };
  let queued = pool.spawn(move || {
    probe.mark();
    2u8
  });
  let release = thread::spawn(move || {
    let _ = drain_rx.recv();
    let _ = gate_tx.send(());
  });
  pool.shutdown();
  release.join().unwrap();
  let drained = block_on(queued);
  assert_eq!(drained.exec_error(), Some(ExecError::Closed));
  assert_eq!(block_on(busy).unwrap(), 1);
  // A closed pool refuses later jobs with a completed handle.
  let after = block_on(pool.spawn(|| 3u8));
  assert_eq!(after.exec_error(), Some(ExecError::Closed));
}

#[test]
fn context_drop_shutdown_pool_and_drain() {
  let ctx = CoreContext::new();
  assert!(ctx.set_blocking_cfg(pool_cfg(1)));
  let (start_tx, start_rx) = mpsc::channel::<()>();
  let (gate_tx, gate_rx) = mpsc::channel::<()>();
  let (drain_tx, drain_rx) = mpsc::channel::<bool>();
  let (busy, queued) = {
    let _guard = ctx.enter();
    let busy = spawn_blocking(move || {
      let _ = start_tx.send(());
      let _ = gate_rx.recv();
      1u8
    });
    let mut probe = RunProbe {
      ran: false,
      tx: drain_tx,
    };
    let queued = spawn_blocking(move || {
      probe.mark();
      2u8
    });
    (busy, queued)
  };
  start_rx
    .recv_timeout(WAIT)
    .expect("the running job must start");
  // The queued closure signals its own drop, which releases the running worker
  // only after the context drained the queue.
  let release = thread::spawn(move || {
    let ran = drain_rx
      .recv_timeout(WAIT)
      .expect("the queued job must be drained");
    let _ = gate_tx.send(());
    ran
  });
  drop(ctx);
  assert!(!release.join().unwrap());
  assert!(busy.is_finished(), "shutdown must join the running job");
  assert_eq!(block_on(queued).exec_error(), Some(ExecError::Closed));
  assert_eq!(block_on(busy).unwrap(), 1);
}

#[test]
fn cfg_locked_after_pool_start() {
  let ctx = CoreContext::new();
  // The smallest legal bound keeps a single worker.
  assert!(ctx.set_blocking_cfg(BlockingCfg {
    max_thread: NonZeroUsize::MIN,
    idle_timeout: IDLE_TIMEOUT,
    ..BlockingCfg::new()
  }));
  let _guard = ctx.enter();
  let (gate_tx, gate_rx) = mpsc::channel::<()>();
  let busy = spawn_blocking(move || {
    let _ = gate_rx.recv();
    0u8
  });
  wait_until(|| ctx.blocking_worker_cnt() == 1);
  let queued_li: Vec<_> = (1u8..4).map(|idx| spawn_blocking(move || idx)).collect();
  // The clamped pool never grows past its single worker.
  assert_eq!(ctx.blocking_worker_cnt(), 1);
  gate_tx.send(()).unwrap();
  assert_eq!(block_on(busy).unwrap(), 0);
  for (idx, handle) in queued_li.into_iter().enumerate() {
    assert_eq!(block_on(handle).unwrap(), idx as u8 + 1);
  }
  // A live pool refuses a later configuration change.
  assert!(!ctx.set_blocking_cfg(pool_cfg(4)));
}

#[test]
fn zero_idle_retire_after_each_job() {
  let pool = BlockingPool::new(BlockingCfg {
    max_thread: NonZeroUsize::new(2).unwrap(),
    idle_timeout: Duration::ZERO,
    ..BlockingCfg::new()
  });
  for idx in 0..8u8 {
    assert_eq!(block_on(pool.spawn(move || idx + 1)).unwrap(), idx + 1);
  }
  // A zero idle bound retires every worker as soon as the queue drains.
  wait_until(|| pool.worker_cnt() == 0);
  assert_eq!(pool.worker_cnt(), 0);
  // The pool still accepts work after the full shrink.
  assert_eq!(block_on(pool.spawn(|| 9u8)).unwrap(), 9);
}

#[cfg(panic = "unwind")]
#[test]
fn drop_panic_isolated_in_pool() {
  // A panicking destructor of a queued closure must not abort the shutdown.
  let pool = BlockingPool::new(pool_cfg(1));
  let (start_tx, start_rx) = mpsc::channel::<()>();
  let (gate_tx, gate_rx) = mpsc::channel::<()>();
  let busy = pool.spawn(move || {
    let _ = start_tx.send(());
    let _ = gate_rx.recv();
    1u8
  });
  start_rx
    .recv_timeout(WAIT)
    .expect("the running job must start");
  let (probe_tx, probe_rx) = mpsc::channel::<bool>();
  let mut probe = DropPanic {
    ran: false,
    tx: probe_tx,
  };
  // The closure never runs, so the pool drops it during shutdown.
  let queued = pool.spawn(move || {
    probe.mark();
    2u8
  });
  let release = thread::spawn(move || {
    let ran = probe_rx
      .recv_timeout(WAIT)
      .expect("the queued closure must be drained");
    let _ = gate_tx.send(());
    ran
  });
  let shutdown = catch_unwind(AssertUnwindSafe(|| pool.shutdown()));
  assert!(
    shutdown.is_ok(),
    "a dropping closure must not abort shutdown"
  );
  assert!(!release.join().unwrap());
  assert_eq!(pool.worker_cnt(), 0);
  assert_eq!(block_on(queued).exec_error(), Some(ExecError::Closed));
  assert_eq!(block_on(busy).unwrap(), 1);

  // A panicking result destructor must not poison the worker either.
  let pool = BlockingPool::new(pool_cfg(1));
  let (start_tx, start_rx) = mpsc::channel::<()>();
  let (gate_tx, gate_rx) = mpsc::channel::<()>();
  let (drop_tx, drop_rx) = mpsc::channel::<bool>();
  let orphan = pool.spawn(move || {
    let _ = start_tx.send(());
    let _ = gate_rx.recv();
    DropPanic {
      ran: true,
      tx: drop_tx,
    }
  });
  start_rx
    .recv_timeout(WAIT)
    .expect("the running job must start");
  drop(orphan);
  gate_tx.send(()).unwrap();
  assert!(
    drop_rx
      .recv_timeout(WAIT)
      .expect("the orphaned result must be dropped")
  );
  assert_eq!(block_on(pool.spawn(|| 99u8)).unwrap(), 99);
}

/// Worker hook invocations observed by the test below.
static INIT_CNT: AtomicUsize = AtomicUsize::new(0);

/// Hook installed on each worker of the initialization test.
fn mark_init() {
  INIT_CNT.fetch_add(1, Ordering::SeqCst);
}

#[test]
fn worker_init_runs_before_the_first_job() {
  INIT_CNT.store(0, Ordering::SeqCst);
  let pool = BlockingPool::new(BlockingCfg {
    max_thread: NonZeroUsize::new(1).unwrap(),
    idle_timeout: IDLE_TIMEOUT,
    worker_init: Some(mark_init),
    ..BlockingCfg::new()
  });
  assert_eq!(block_on(pool.spawn(|| 11u8)).unwrap(), 11);
  wait_until(|| INIT_CNT.load(Ordering::SeqCst) >= 1);
  assert!(INIT_CNT.load(Ordering::SeqCst) >= 1);
}

/// Panicking initialization hook used by the isolation test below.
#[cfg(panic = "unwind")]
fn panic_init() {
  panic!("worker init panic");
}

#[cfg(panic = "unwind")]
#[test]
fn worker_init_panic_stays_inside_worker() {
  let pool = BlockingPool::new(BlockingCfg {
    max_thread: NonZeroUsize::new(1).unwrap(),
    idle_timeout: IDLE_TIMEOUT,
    worker_init: Some(panic_init),
    ..BlockingCfg::new()
  });
  // The worker survives its panicking hook and still completes the job.
  assert_eq!(block_on(pool.spawn(|| 13u8)).unwrap(), 13);
  // Reaping and shutdown must not surface the worker panic to the host.
  wait_until(|| pool.worker_cnt() == 0);
  pool.shutdown();
}

#[test]
fn cancellable_job_observes_handle_cancel() {
  let pool = BlockingPool::new(pool_cfg(1));
  let (start_tx, start_rx) = mpsc::channel::<()>();
  let (done_tx, done_rx) = mpsc::channel::<bool>();
  let handle = pool.spawn_cancellable(move |cancel| {
    let _ = start_tx.send(());
    while !cancel.is_cancelled() {
      thread::sleep(Duration::from_millis(1));
    }
    let _ = done_tx.send(cancel.is_cancelled());
    7u8
  });
  start_rx
    .recv_timeout(WAIT)
    .expect("the cancellable job must start");
  handle.cancel();
  assert!(
    done_rx
      .recv_timeout(WAIT)
      .expect("the job must observe cancellation")
  );
  assert_eq!(block_on(handle).exec_error(), Some(ExecError::Cancelled));
}
