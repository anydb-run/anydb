//! Cross-core spawn, panic containment, cancellation and sleep-edge stress.

#![expect(
  clippy::disallowed_methods,
  reason = "the stress test spawns real worker threads and parks them on a condition variable"
)]
use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::{Pin, pin},
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  task::{Context, Poll, Waker},
};
#[cfg(not(miri))]
use std::time::Duration;
use std::{
  rc::Rc,
  sync::{Arc, Condvar, Mutex},
  task::Wake,
  thread,
};

use hio_exec::CoreContext;
use hio_mesh::{
  MeshError, QueuedJob, RemoteJoinHandle, Result as MeshResult, SpawnClient, SpawnHub, SpawnWorker,
  WakeMatrix,
};
use hio_trait::{CoreId, ErrorKind, IoError, IoResult, RemoteWake};

/// Signals a parked thread and also serves as a std task waker.
#[derive(Clone)]
struct ParkWake {
  /// Flag and condition variable of the parked thread.
  sig: Arc<ParkSig>,
}

/// State shared by a [`ParkWake`] and its parked thread.
struct ParkSig {
  /// Set by a remote wake and taken by the next park.
  flag: AtomicBool,
  /// Mutex that guards the condition variable.
  lock: Mutex<()>,
  /// Signalled whenever `flag` is set.
  cond: Condvar,
}

impl ParkWake {
  /// Builds a handle with no pending wake-up.
  fn new() -> Self {
    Self {
      sig: Arc::new(ParkSig {
        flag: AtomicBool::new(false),
        lock: Mutex::new(()),
        cond: Condvar::new(),
      }),
    }
  }

  /// Reports whether a wake-up is pending without taking it.
  fn is_notified(&self) -> bool {
    self.sig.flag.load(Ordering::Acquire)
  }

  /// Publishes one wake-up to the parked thread.
  fn notify(&self) {
    self.sig.flag.store(true, Ordering::Release);
    let _guard = self
      .sig
      .lock
      .lock()
      .unwrap_or_else(|poison| poison.into_inner());
    self.sig.cond.notify_all();
  }

  /// Blocks until a wake-up is pending.
  ///
  /// A wake raised before the park returns immediately because the flag is
  /// sticky, so no notification can be lost between the recheck and the park.
  /// A lost wakeup hangs the loop, so the native build turns a long park into a
  /// test failure instead of a stuck CI job.
  fn park(&self) {
    let mut guard = self
      .sig
      .lock
      .lock()
      .unwrap_or_else(|poison| poison.into_inner());
    while !self.sig.flag.swap(false, Ordering::AcqRel) {
      #[cfg(miri)]
      {
        guard = self
          .sig
          .cond
          .wait(guard)
          .unwrap_or_else(|poison| poison.into_inner());
      }
      #[cfg(not(miri))]
      {
        let (next, timeout) = self
          .sig
          .cond
          .wait_timeout(guard, Duration::from_secs(60))
          .unwrap_or_else(|poison| poison.into_inner());
        assert!(
          !timeout.timed_out() || self.sig.flag.load(Ordering::Acquire),
          "wakeup lost: parked for 60 s without a notification"
        );
        guard = next;
      }
    }
  }
}

impl RemoteWake for ParkWake {
  fn wake(&self) -> IoResult<()> {
    self.notify();
    Ok(())
  }

  fn wake_from_core(&self, _from: CoreId) -> IoResult<()> {
    self.notify();
    Ok(())
  }
}

impl Wake for ParkWake {
  fn wake(self: Arc<Self>) {
    self.notify();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.notify();
  }
}

/// Drives `fut` on the calling thread with a condition-variable waker.
fn block_on<F: Future>(fut: F) -> F::Output {
  let wake = ParkWake::new();
  let waker = Waker::from(Arc::new(wake.clone()));
  let mut cx = Context::from_waker(&waker);
  let mut fut = pin!(fut);
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    wake.park();
  }
}

/// Spins until `cond` holds, yielding so the other thread makes progress.
fn wait_until(cond: impl Fn() -> bool) {
  let limit = if cfg!(miri) { 200_000 } else { 2_000_000 };
  for _ in 0..limit {
    if cond() {
      return;
    }
    thread::yield_now();
  }
  assert!(cond(), "condition did not settle");
}

/// Unwraps the `(handle, wake)` pair of a spawn whose wake must be accepted.
fn spawn_ok<T: Send>(spawned: MeshResult<QueuedJob<T>>) -> RemoteJoinHandle<T> {
  let (handle, wake) = spawned.expect("spawn");
  wake.expect("the wake must reach the target core");
  handle
}

/// Yields once, which keeps a thread-local value live across a suspend point.
#[derive(Default)]
struct YieldOnce {
  /// Whether the future was polled before.
  polled: bool,
}

impl Future for YieldOnce {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    if self.polled {
      return Poll::Ready(());
    }
    self.polled = true;
    cx.waker().wake_by_ref();
    Poll::Pending
  }
}

/// Counts drops of a result whose join handle was cancelled.
struct DropSpy(Arc<AtomicUsize>);

impl Drop for DropSpy {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::AcqRel);
  }
}

/// A mesh with one parked core thread per slot.
struct CoreHarness {
  /// Producer half shared with the test thread.
  client: SpawnClient<ParkWake>,
  /// One wake handle per core, kept to release parked loops.
  wake_li: Vec<ParkWake>,
  /// Set when the core loops should exit.
  stop: Arc<AtomicBool>,
  /// Core loop threads.
  join_li: Vec<thread::JoinHandle<()>>,
  /// Number of parks entered by every core together.
  park_cnt: Arc<AtomicUsize>,
}

impl CoreHarness {
  /// Starts `core_cnt` core loops, each entered in its own `CoreContext`.
  fn start(core_cnt: usize) -> Self {
    let wake_li: Vec<ParkWake> = (0..core_cnt).map(|_| ParkWake::new()).collect();
    let matrix = WakeMatrix::new(wake_li.clone()).expect("wake matrix");
    let (worker_li, client) = SpawnHub::new(matrix).split();
    let stop = Arc::new(AtomicBool::new(false));
    let park_cnt = Arc::new(AtomicUsize::new(0));
    let mut join_li = Vec::with_capacity(core_cnt);
    for worker in worker_li {
      let wake = wake_li[worker.core()].clone();
      let stop = Arc::clone(&stop);
      let park_cnt = Arc::clone(&park_cnt);
      join_li.push(thread::spawn(move || {
        run_core(worker, wake, stop, park_cnt)
      }));
    }
    Self {
      client,
      wake_li,
      stop,
      join_li,
      park_cnt,
    }
  }

  /// Stops the core loops and asserts that none of them panicked.
  fn finish(mut self) {
    self.shutdown();
    for join in self.join_li.drain(..) {
      join.join().expect("core loop");
    }
  }

  /// Asks every core loop to exit and wakes its parked thread.
  fn shutdown(&mut self) {
    self.stop.store(true, Ordering::Release);
    for wake in &self.wake_li {
      wake.notify();
    }
  }
}

impl Drop for CoreHarness {
  fn drop(&mut self) {
    self.shutdown();
    for join in self.join_li.drain(..) {
      let _ = join.join();
    }
  }
}

/// Drains spawn jobs and parked-edge wake-ups until `stop` is observed idle.
fn run_core(
  worker: SpawnWorker<ParkWake>,
  wake: ParkWake,
  stop: Arc<AtomicBool>,
  park_cnt: Arc<AtomicUsize>,
) {
  let ctx = CoreContext::new();
  let _enter = ctx.enter();
  let budget = if cfg!(miri) { 8 } else { 32 };
  loop {
    worker.drain_on_core(budget);
    ctx.drive_budget(budget);
    if stop.load(Ordering::Acquire) && !worker.has_pending() {
      break;
    }
    let extra = || stop.load(Ordering::Acquire) || ctx.has_queued();
    if worker.prepare_sleep(extra) {
      park_cnt.fetch_add(1, Ordering::AcqRel);
      wake.park();
      worker.finish_sleep();
    }
  }
}

#[test]
fn spawn_on_runs_non_send_future_on_target_core() {
  let core = CoreHarness::start(1);
  let caller = thread::current().id();
  let handle: RemoteJoinHandle<u32> = spawn_ok(core.client.spawn_on(0, async move || {
    // Both locals make the future `!Send`; it is built and polled on the
    // target core, never on the caller thread.
    let cell = Rc::new(Cell::new(1u32));
    let buf = Rc::new(RefCell::new(Vec::new()));
    YieldOnce::default().await;
    buf.borrow_mut().extend([cell.get(), cell.get() + 1]);
    cell.set(buf.borrow().len() as u32);
    assert_ne!(thread::current().id(), caller);
    cell.get() + 42
  }));
  assert_eq!(block_on(handle), Ok(44));
  core.finish();
}

#[test]
fn spawn_on_reports_task_panic() {
  let core = CoreHarness::start(1);
  let handle = spawn_ok(core.client.spawn_on(0, async || {
    panic!("boom");
  }));
  assert_eq!(block_on(handle), Err(MeshError::TaskPanicked));
  // The scheduler loop survives a panicking task and keeps accepting work.
  let handle = spawn_ok(core.client.spawn_on(0, async || 7u32));
  assert_eq!(block_on(handle), Ok(7));
  core.finish();
}

/// Builds a future, or panics before it exists when `boom` is set.
fn build_or_panic(boom: bool) -> impl Future<Output = u32> {
  if boom {
    panic!("panicked before the future existed");
  }
  async { 7u32 }
}

#[test]
fn spawn_on_reports_panic_after_yield() {
  let core = CoreHarness::start(1);
  let handle = spawn_ok(core.client.spawn_on(0, async || {
    // The `!Send` local stays live across the suspend point, so the panic
    // happens on a later poll than the one that built the future.
    let cell = Rc::new(Cell::new(0u32));
    YieldOnce::default().await;
    cell.set(1);
    panic!("boom after yield");
  }));
  assert_eq!(block_on(handle), Err(MeshError::TaskPanicked));
  // The scheduler loop survives a task that panics mid-flight.
  let handle = spawn_ok(core.client.spawn_on(0, async || 3u32));
  assert_eq!(block_on(handle), Ok(3));
  core.finish();
}

#[test]
fn spawn_on_reports_panic_before_future() {
  let core = CoreHarness::start(1);
  // The closure panics while the future is still being built, before any poll.
  let handle = spawn_ok(core.client.spawn_on(0, || build_or_panic(true)));
  assert_eq!(block_on(handle), Err(MeshError::TaskPanicked));
  let handle = spawn_ok(core.client.spawn_on(0, || build_or_panic(false)));
  assert_eq!(block_on(handle), Ok(7));
  core.finish();
}

#[test]
fn worker_run_step_drains_before_sleeping() {
  let matrix = WakeMatrix::new(vec![ParkWake::new()]).expect("wake matrix");
  let (worker_li, client) = SpawnHub::new(matrix).split();
  let worker = worker_li.into_iter().next().expect("worker");
  let ctx = CoreContext::new();
  let _enter = ctx.enter();

  let first = spawn_ok(client.spawn_on(0, async || 1u32));
  let second = spawn_ok(client.spawn_on(0, async || 2u32));
  // One drained job leaves another queued, so the step must not arm the park.
  assert!(
    !worker.run_step(1, || false),
    "a queued job must keep the core awake"
  );
  assert!(worker.has_pending());
  // Draining the rest empties the inbox, so this step arms the sleep edge.
  assert!(worker.run_step(4, || false));
  assert!(!worker.has_pending());
  worker.finish_sleep();

  ctx.drive_budget(8);
  assert_eq!(block_on(first), Ok(1));
  assert_eq!(block_on(second), Ok(2));
}

#[test]
fn spawn_on_keeps_handle_and_queued_job_when_wake_fails() {
  /// Remote wake that fails its first backend call.
  #[derive(Clone)]
  struct FlakyWake {
    /// Set while the next `wake` call must fail.
    fail: Arc<AtomicBool>,
    /// Number of backend wake calls, successful or not.
    call_cnt: Arc<AtomicUsize>,
  }

  impl RemoteWake for FlakyWake {
    fn wake(&self) -> IoResult<()> {
      self.call_cnt.fetch_add(1, Ordering::AcqRel);
      if self.fail.swap(false, Ordering::AcqRel) {
        return Err(IoError::new(ErrorKind::Other));
      }
      Ok(())
    }

    fn wake_from_core(&self, _from: CoreId) -> IoResult<()> {
      self.wake()
    }
  }

  let call_cnt = Arc::new(AtomicUsize::new(0));
  let matrix = WakeMatrix::new(vec![FlakyWake {
    fail: Arc::new(AtomicBool::new(true)),
    call_cnt: Arc::clone(&call_cnt),
  }])
  .expect("wake matrix");
  // Park the core so the notification must reach the backend.
  assert!(matrix.prepare_sleep(0, || false).expect("arm sleep"));

  let run_cnt = Arc::new(AtomicUsize::new(0));
  let (mut worker_li, client) = SpawnHub::new(matrix).split();
  let runs = Arc::clone(&run_cnt);
  let (handle, wake) = client
    .spawn_on(0, async move || {
      runs.fetch_add(1, Ordering::AcqRel);
      42u32
    })
    .expect("the job must be queued");
  let err = wake.expect_err("a failed wake must reach the caller");
  assert!(matches!(err, MeshError::WakeFailed(_)));
  // The job is already in the inbox after the failed claim was rolled back.
  assert!(worker_li[0].has_pending());
  assert_eq!(call_cnt.load(Ordering::Acquire), 1);
  assert_eq!(run_cnt.load(Ordering::Acquire), 0);

  // Retrying only the notification wakes the parked core without a second push.
  client.notify(0).expect("retried wake");
  assert_eq!(call_cnt.load(Ordering::Acquire), 2);

  let worker = worker_li.pop().expect("worker");
  thread::spawn(move || {
    let ctx = CoreContext::new();
    let _enter = ctx.enter();
    worker.drain_on_core(4);
    ctx.drive_budget(8);
  })
  .join()
  .expect("runner");
  // The handle outlived the failed wake, so the output is still reachable.
  assert_eq!(block_on(handle), Ok(42));
  assert_eq!(
    run_cnt.load(Ordering::Acquire),
    1,
    "the queued job must run exactly once"
  );
}

#[test]
fn spawn_on_cancel_and_invalid_core() {
  let core = CoreHarness::start(1);
  let drop_cnt = Arc::new(AtomicUsize::new(0));
  let handle = spawn_ok(core.client.spawn_on(0, {
    let drop_cnt = Arc::clone(&drop_cnt);
    async move || DropSpy(drop_cnt)
  }));
  // Detaching keeps the task running; its output is dropped when it arrives.
  drop(handle);
  wait_until(|| drop_cnt.load(Ordering::Acquire) == 1);

  let invalid = core
    .client
    .spawn_on(1, async || 0u32)
    .err()
    .expect("invalid core");
  assert_eq!(
    invalid,
    MeshError::InvalidCore {
      core: 1,
      core_cnt: 1
    }
  );
  core.finish();
}

#[test]
fn worker_gate_slot_is_inside_the_wake_matrix() {
  let matrix = WakeMatrix::new((0..3).map(|_| ParkWake::new()).collect()).expect("wake matrix");
  let (worker_li, client) = SpawnHub::new(matrix).split();
  // `SpawnHub::new` sizes one inbox per gate, so every worker's unchecked gate
  // access stays inside the matrix, and only an index past both lengths is
  // rejected by `spawn_on`.
  assert_eq!(worker_li.len(), client.core_cnt());
  for (idx, worker) in worker_li.iter().enumerate() {
    assert_eq!(worker.core(), idx);
    assert!(worker.core() < client.core_cnt());
  }
  let invalid = client
    .spawn_on(worker_li.len(), async || 0u32)
    .err()
    .expect("invalid core");
  assert_eq!(
    invalid,
    MeshError::InvalidCore {
      core: 3,
      core_cnt: 3
    }
  );
}

#[test]
fn spawn_on_without_entered_context_closes_handle() {
  let matrix = WakeMatrix::new(vec![ParkWake::new()]).expect("wake matrix");
  let (worker_li, client) = SpawnHub::new(matrix).split();
  let handle = spawn_ok(client.spawn_on(0, async || 11u32));
  let worker = worker_li.into_iter().next().expect("worker");
  // No `CoreContext` is entered on this thread, so the executor rejects the
  // task and the sender is dropped instead of leaving the handle pending.
  assert_eq!(worker.drain_on_core(4), 1);
  assert_eq!(block_on(handle), Err(MeshError::ChannelClosed));
}

#[test]
fn spawn_on_repoll_uses_latest_waker() {
  let matrix = WakeMatrix::new(vec![ParkWake::new()]).expect("wake matrix");
  let (worker_li, client) = SpawnHub::new(matrix).split();
  let handle = spawn_ok(client.spawn_on(0, async || 5u32));
  let first = ParkWake::new();
  let waker_a = Waker::from(Arc::new(first.clone()));
  let mut cx_a = Context::from_waker(&waker_a);
  let mut handle = pin!(handle);
  assert!(handle.as_mut().poll(&mut cx_a).is_pending());
  // A re-poll with another waker must replace the registered one.
  let second = ParkWake::new();
  let waker_b = Waker::from(Arc::new(second.clone()));
  let mut cx_b = Context::from_waker(&waker_b);
  assert!(handle.as_mut().poll(&mut cx_b).is_pending());

  let worker = worker_li.into_iter().next().expect("worker");
  thread::spawn(move || {
    let ctx = CoreContext::new();
    let _enter = ctx.enter();
    worker.drain_on_core(4);
    ctx.drive_budget(8);
  })
  .join()
  .expect("runner");

  assert!(!first.is_notified(), "the stale waker was woken");
  assert!(second.is_notified(), "the latest waker was not woken");
  assert_eq!(handle.as_mut().poll(&mut cx_b), Poll::Ready(Ok(5)));
}

#[test]
fn worker_drop_closes_only_its_inbox() {
  let matrix = WakeMatrix::new(vec![ParkWake::new(), ParkWake::new()]).expect("wake matrix");
  let (worker_li, client) = SpawnHub::new(matrix).split();
  let client_other = client.clone();
  let handle = spawn_ok(client.spawn_on(0, async || 9u32));
  let wake = ParkWake::new();
  let waker = Waker::from(Arc::new(wake.clone()));
  let mut cx = Context::from_waker(&waker);
  let mut handle = pin!(handle);
  assert!(handle.as_mut().poll(&mut cx).is_pending());

  let mut worker_iter = worker_li.into_iter();
  let worker0 = worker_iter.next().expect("core 0");
  let worker1 = worker_iter.next().expect("core 1");
  // Release only core 0's worker while both clients stay alive. The queued
  // job must be dropped, waking the registered waiter with ChannelClosed.
  drop(worker0);
  assert!(wake.is_notified());
  assert_eq!(
    handle.as_mut().poll(&mut cx),
    Poll::Ready(Err(MeshError::ChannelClosed))
  );

  // A later submission to the closed core is rejected and drops its capture.
  let reject_drop_cnt = Arc::new(AtomicUsize::new(0));
  let guard = DropSpy(Arc::clone(&reject_drop_cnt));
  let closed = client_other
    .spawn_on(0, move || async move {
      let _guard = guard;
      0u32
    })
    .err()
    .expect("a closed core rejects submissions");
  assert_eq!(closed, MeshError::ChannelClosed);
  assert_eq!(reject_drop_cnt.load(Ordering::Acquire), 1);

  // The surviving core keeps accepting and running work.
  let ctx = CoreContext::new();
  let _enter = ctx.enter();
  let other = spawn_ok(client.spawn_on(1, async || 21u32));
  assert_eq!(worker1.drain_on_core(4), 1);
  ctx.drive_budget(8);
  assert_eq!(block_on(other), Ok(21));
}

#[test]
fn worker_close_and_submit_drop_each_capture_once() {
  let submit_cnt = if cfg!(miri) { 4 } else { 64 };
  let matrix = WakeMatrix::new(vec![ParkWake::new()]).expect("wake matrix");
  let (worker_li, client) = SpawnHub::new(matrix).split();
  let drop_cnt = Arc::new(AtomicUsize::new(0));
  let ready = Arc::new(AtomicUsize::new(0));
  let go = Arc::new(AtomicBool::new(false));
  let mut submit_li = Vec::with_capacity(submit_cnt);
  for _ in 0..submit_cnt {
    let client = client.clone();
    let drop_cnt = Arc::clone(&drop_cnt);
    let ready = Arc::clone(&ready);
    let go = Arc::clone(&go);
    submit_li.push(thread::spawn(move || {
      ready.fetch_add(1, Ordering::AcqRel);
      while !go.load(Ordering::Acquire) {
        thread::yield_now();
      }
      let guard = DropSpy(drop_cnt);
      let _ = client.spawn_on(0, move || async move {
        let _guard = guard;
        0u32
      });
    }));
  }
  wait_until(|| ready.load(Ordering::Acquire) == submit_cnt);
  let worker = worker_li.into_iter().next().expect("worker");
  go.store(true, Ordering::Release);
  drop(worker);
  for join in submit_li {
    join.join().expect("producer");
  }
  // Accepted jobs are dropped by the close cleanup and rejected ones on their
  // producer thread, so every capture is released exactly once.
  assert_eq!(drop_cnt.load(Ordering::Acquire), submit_cnt);
}

#[test]
fn spawn_on_sleep_edge_never_loses_wakeup() {
  const CORE_CNT: usize = 2;
  let core = CoreHarness::start(CORE_CNT);
  // Every core starts with an empty inbox, so at least one park must happen
  // before the producers run; that makes the sleep edge deterministic.
  wait_until(|| core.park_cnt.load(Ordering::Acquire) > 0);
  let round = if cfg!(miri) { 8 } else { 10_000 };
  let burst = if cfg!(miri) { 2 } else { 4 };
  let done = Arc::new(AtomicUsize::new(0));
  let mut prod_li = Vec::with_capacity(CORE_CNT);
  for target in 0..CORE_CNT {
    let client = core.client.clone();
    let done = Arc::clone(&done);
    prod_li.push(thread::spawn(move || {
      // Each round queues a burst and awaits every result, so the core crosses
      // its sleep edge between rounds while the inbox refills.
      for idx in 0..round {
        let mut handle_li = Vec::with_capacity(burst);
        for slot in 0..burst {
          let seq = idx * burst + slot;
          let handle = spawn_ok(client.spawn_on(target, {
            let done = Arc::clone(&done);
            async move || {
              // A thread-local value proves the future is built on the core.
              let rc = Rc::new(Cell::new(seq));
              rc.set(rc.get() + 1);
              done.fetch_add(1, Ordering::AcqRel);
              rc.get()
            }
          }));
          handle_li.push(handle);
        }
        for (slot, handle) in handle_li.into_iter().enumerate() {
          assert_eq!(block_on(handle), Ok(idx * burst + slot + 1));
        }
      }
    }));
  }
  for prod in prod_li {
    prod.join().expect("producer");
  }
  assert_eq!(done.load(Ordering::Acquire), round * burst * CORE_CNT);
  assert!(
    core.park_cnt.load(Ordering::Acquire) > 0,
    "no core ever parked, so the sleep edge was never exercised"
  );
  core.finish();
}
