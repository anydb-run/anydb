//! Wake latency and teardown of the blocking disk pool.
#![cfg(all(unix, not(miri)))]

use std::{
  cell::{Cell, OnceCell},
  env,
  fs::{self, File},
  future::Future,
  io::ErrorKind,
  path::Path,
  pin::{Pin, pin},
  process, ptr,
  rc::Rc,
  sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
  thread,
  time::{Duration, Instant},
};

use hio_fsblock::{FsBlockHost, FsOp, FsPool, op::file_open};
use hio_trait::{AuxDrain, IoResult, OpenOpt, PathView, RemoteWake};

/// Wake handle that records a request instead of driving an event loop.
#[derive(Clone)]
struct ProbeWake(Arc<AtomicBool>);

impl RemoteWake for ProbeWake {
  fn wake(&self) -> IoResult<()> {
    self.0.store(true, Ordering::Release);
    Ok(())
  }
}

/// Wake handle of a pool whose teardown is the only measured operation.
#[derive(Clone, Copy)]
struct NopWake;

impl RemoteWake for NopWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

/// Loop state the generic file operations reach through [`FsBlockHost`].
struct TestHost {
  /// Owner shared with the adopted file handles.
  owner: Rc<()>,
  /// Disk pool started on the first operation.
  pool: OnceCell<Rc<FsPool>>,
}

impl FsBlockHost for TestHost {
  type Owner = ();

  fn owner(&self) -> &Rc<Self::Owner> {
    &self.owner
  }

  fn fs_pool_started(&self) -> bool {
    self.pool.get().is_some()
  }

  fn fs_pool(&self) -> IoResult<&Rc<FsPool>> {
    if self.pool.get().is_none() {
      let pool = FsPool::start(NopWake, "hio-fsblock-open-test")?;
      let _ = self.pool.set(pool);
    }
    Ok(self.pool.get().expect("the pool was just stored"))
  }
}

/// Drives one future to completion, draining the pool on every pending poll.
fn block_on<F: Future>(future: F, host: &TestHost) -> F::Output {
  let mut future = pin!(future);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    match future.as_mut().poll(&mut cx) {
      Poll::Ready(out) => return out,
      Poll::Pending => {
        let _ = host.fs_pool().expect("the pool starts").drain();
        thread::yield_now();
      }
    }
  }
}

#[test]
fn no_access_open_rejects_before_starting_the_pool() {
  let host = TestHost {
    owner: Rc::new(()),
    pool: OnceCell::new(),
  };
  let err = block_on(
    file_open(&host, PathView::from(Path::new("unused")), OpenOpt::new()),
    &host,
  )
  .expect_err("an open that grants no access is rejected");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  assert!(
    host.pool.get().is_none(),
    "a rejected open never starts the pool or takes a buffer"
  );
}

#[test]
fn failed_open_never_arms_inline_open() {
  let host = TestHost {
    owner: Rc::new(()),
    pool: OnceCell::new(),
  };
  static SEQ: AtomicUsize = AtomicUsize::new(0);
  let stamp = SEQ.fetch_add(1, Ordering::Relaxed);
  let missing = env::temp_dir().join(format!("hio-fsblock-missing-{}-{stamp}.tmp", process::id()));
  // Remove any leftover from an earlier run that reused this process id.
  let _ = fs::remove_file(&missing);
  let opt = OpenOpt::new().with_read(true);
  let path = PathView::from(missing.as_path());
  let res = block_on(file_open(&host, path, opt), &host);
  assert!(res.is_err(), "opening a missing path must fail");
  // A failed open carries no duration, so the heuristic stays unarmed even if
  // the failure returned immediately from a negative dentry cache.
  assert!(!host.pool.get().expect("started").open_inline_now());
}

#[test]
fn fast_successful_open_arms_inline_open() {
  let host = TestHost {
    owner: Rc::new(()),
    pool: OnceCell::new(),
  };
  static SEQ: AtomicUsize = AtomicUsize::new(0);
  let stamp = SEQ.fetch_add(1, Ordering::Relaxed);
  let path = env::temp_dir().join(format!("hio-fsblock-open-{}-{stamp}.tmp", process::id()));
  File::create(&path).expect("the temporary file is creatable");
  let opt = OpenOpt::new().with_read(true);
  let path_view = PathView::from(path.as_path());
  let file =
    block_on(file_open(&host, path_view, opt), &host).expect("the temporary file is openable");
  drop(file);
  let _ = fs::remove_file(path);
  assert!(host.pool.get().expect("started").open_inline_now());
}

#[test]
fn first_completion_wakes_the_loop_before_the_batch_ends() {
  let woken = Arc::new(AtomicBool::new(false));
  let pool = FsPool::start(ProbeWake(Arc::clone(&woken)), "hio-fsblock-wake-test")
    .expect("the disk pool starts");

  // Both jobs reach the submission ring before the doorbell rings, so the
  // worker pops them in one batch: the no-op first, then the blocking task.
  let mut fut_li = pool
    .submit_batch([
      (FsOp::task(|| Ok(0)), ()),
      (
        FsOp::task(|| {
          thread::sleep(Duration::from_millis(100));
          Ok(0)
        }),
        (),
      ),
    ])
    .into_iter();
  let fast = fut_li.next().expect("the quick job has a future");
  let slow = fut_li.next().expect("the slow job has a future");
  let mut fast = pin!(fast);
  let mut slow = pin!(slow);
  let mut cx = Context::from_waker(Waker::noop());

  // Behave like a real loop: poll, drain only after the pool requested a wake,
  // and never poll the ring directly.
  let start = Instant::now();
  let mut fast_done = None;
  while fast_done.is_none() {
    if fast.as_mut().poll(&mut cx).is_ready() {
      fast_done = Some(start.elapsed());
      break;
    }
    if start.elapsed() > Duration::from_secs(1) {
      break;
    }
    if woken.swap(false, Ordering::AcqRel) {
      let _ = pool.drain();
    } else {
      thread::yield_now();
    }
  }

  // The quick job finished while the same batch still blocks on the slow one.
  assert!(
    slow.as_mut().poll(&mut cx).is_pending(),
    "the batch ended before the quick completion woke the loop"
  );

  // Wait out the slow job so teardown stops a worker that is idle again.
  while slow.as_mut().poll(&mut cx).is_pending() {
    let _ = pool.drain();
    thread::sleep(Duration::from_millis(1));
  }

  let elapsed = fast_done.expect("the quick job completed before the deadline");
  // The slow job holds the worker for 100 ms, so anything near that bound means
  // the quick completion waited for the batch instead of waking on its own.
  assert!(
    elapsed < Duration::from_millis(50),
    "the quick completion waited for the whole batch: {elapsed:?}"
  );
}

#[test]
fn teardown_joins_an_idle_worker_without_a_sleep_poll() {
  // Warm the thread spawn and join paths once.
  drop(FsPool::start(NopWake, "hio-fsblock-join-test").expect("the disk pool starts"));

  // A sleep poll costs at least its 1 ms interval on every teardown, so the
  // fastest of several runs distinguishes it from a wake-based join.
  let mut best = Duration::MAX;
  for _ in 0..32 {
    let pool = FsPool::start(NopWake, "hio-fsblock-join-test").expect("the disk pool starts");
    let start = Instant::now();
    drop(pool);
    best = best.min(start.elapsed());
  }
  assert!(
    best < Duration::from_millis(1),
    "teardown still polls a fixed sleep: fastest of 32 drops took {best:?}"
  );
}

/// Probe whose waker destructor re-enters the pool.
///
/// A staged cancellation frees the slot while the core state is borrowed, so a
/// waker that touches the pool from its `Drop` turns a destructor parked under
/// that borrow into a `BorrowMutError` panic.
struct ReentrantProbe {
  /// Pool the destructor re-enters.
  pool: Rc<FsPool>,
  /// Number of times the raw waker destructor ran.
  drop_cnt: Cell<usize>,
  /// Set once the destructor reached the pool.
  reentered: Cell<bool>,
}

impl ReentrantProbe {
  /// Vtable that counts drops and re-enters the pool from the destructor.
  const VTABLE: RawWakerVTable = RawWakerVTable::new(clone_waker, noop_wake, noop_wake, drop_waker);
}

/// Builds a waker over `probe`, which has to outlive the returned waker.
fn reentrant_waker(probe: &ReentrantProbe) -> Waker {
  let raw = RawWaker::new(ptr::from_ref(probe).cast::<()>(), &ReentrantProbe::VTABLE);
  // SAFETY: `raw` carries a pointer to `probe`, which outlives the waker, and
  // every vtable entry upholds the `RawWaker` contract.
  unsafe { Waker::from_raw(raw) }
}

/// Clones the raw waker without owning another allocation.
unsafe fn clone_waker(data: *const ()) -> RawWaker {
  RawWaker::new(data, &ReentrantProbe::VTABLE)
}

/// Ignores a wake request: the probe only cares about its destructor.
unsafe fn noop_wake(_: *const ()) {}

/// Counts the drop and re-enters the pool from the waker destructor.
unsafe fn drop_waker(data: *const ()) {
  // SAFETY: `data` was created from a `ReentrantProbe` that outlives every
  // waker built from it.
  let probe = unsafe { &*data.cast::<ReentrantProbe>() };
  probe.drop_cnt.set(probe.drop_cnt.get() + 1);
  probe.reentered.set(true);
  // Any live core-state borrow would turn this into `BorrowMutError`.
  let _ = probe.pool.live_slot_cnt();
}

#[test]
fn staged_cancel_drops_its_waker_outside_the_state_borrow() {
  let pool =
    FsPool::start(NopWake, "hio-fsblock-staged-cancel-test").expect("the disk pool starts");
  // Fill the submission ring without draining: a completion only returns its
  // ring slot to the core on `drain`, so the first submission past the ring
  // capacity stays in the staging queue.
  let mut held_li = Vec::new();
  loop {
    let before = pool.in_flight_cnt();
    held_li.push(pool.submit(FsOp::task(|| Ok(0)), ()));
    if pool.in_flight_cnt() == before {
      break;
    }
  }
  let mut staged = held_li.pop().expect("the loop staged one job");
  assert!(
    !held_li.is_empty(),
    "the ring had to be occupied before a job stages"
  );

  let probe = ReentrantProbe {
    pool: Rc::clone(&pool),
    drop_cnt: Cell::new(0),
    reentered: Cell::new(false),
  };
  let waker = reentrant_waker(&probe);
  let mut cx = Context::from_waker(&waker);
  // One poll parks the waker in the slot while the job is still staged.
  assert!(Pin::new(&mut staged).poll(&mut cx).is_pending());
  let dropped_before = probe.drop_cnt.get();

  // Cancelling the staged future frees the slot and must drop its parked waker
  // after the state borrow ends.
  drop(staged);
  assert_eq!(
    probe.drop_cnt.get(),
    dropped_before + 1,
    "the staged cancel must drop the parked waker exactly once"
  );
  assert!(
    probe.reentered.get(),
    "the waker destructor must run and re-enter the pool"
  );

  drop(held_li);
  drop(waker);
  drop(pool);
}

#[test]
fn inline_open_false_routes_opens_to_worker_without_arming() {
  struct CfgHost {
    owner: Rc<()>,
    pool: OnceCell<Rc<FsPool>>,
    inline_open: Cell<bool>,
  }

  impl FsBlockHost for CfgHost {
    type Owner = ();

    fn owner(&self) -> &Rc<Self::Owner> {
      &self.owner
    }

    fn fs_pool_started(&self) -> bool {
      self.pool.get().is_some()
    }

    fn fs_pool(&self) -> IoResult<&Rc<FsPool>> {
      if self.pool.get().is_none() {
        let pool = FsPool::start(NopWake, "hio-fsblock-inline-cfg-test")?;
        let _ = self.pool.set(pool);
      }
      Ok(self.pool.get().expect("the pool was just stored"))
    }

    fn inline_open(&self) -> bool {
      self.inline_open.get()
    }
  }

  static SEQ: AtomicUsize = AtomicUsize::new(0);
  let stamp = SEQ.fetch_add(1, Ordering::Relaxed);
  let path = env::temp_dir().join(format!(
    "hio-fsblock-inline-cfg-{}-{stamp}.tmp",
    process::id()
  ));
  File::create(&path).expect("the temporary file is creatable");
  let opt = OpenOpt::new().with_read(true);

  // 1. With inline_open=false from start, a fast open never arms inline mode.
  let off_host = CfgHost {
    owner: Rc::new(()),
    pool: OnceCell::new(),
    inline_open: Cell::new(false),
  };
  let mut cx = Context::from_waker(Waker::noop());
  {
    let mut open_fut = pin!(file_open(&off_host, PathView::from(path.as_path()), opt));
    loop {
      match open_fut.as_mut().poll(&mut cx) {
        Poll::Ready(res) => {
          drop(res.expect("open with inline_open=false must succeed"));
          break;
        }
        Poll::Pending => {
          let _ = off_host.fs_pool().expect("started").drain();
          thread::yield_now();
        }
      }
    }
  }
  assert!(
    !off_host.pool.get().expect("started").open_inline_now(),
    "inline_open=false must never arm core-thread inline opens"
  );

  // 2. Even on a pre-armed pool, inline_open=false routes file_open to the worker.
  let armed_host = CfgHost {
    owner: Rc::new(()),
    pool: OnceCell::new(),
    inline_open: Cell::new(true),
  };
  {
    let mut warm_fut = pin!(file_open(&armed_host, PathView::from(path.as_path()), opt));
    loop {
      match warm_fut.as_mut().poll(&mut cx) {
        Poll::Ready(res) => {
          drop(res.expect("warmup open must succeed"));
          break;
        }
        Poll::Pending => {
          let _ = armed_host.fs_pool().expect("started").drain();
          thread::yield_now();
        }
      }
    }
  }
  let pool = armed_host.pool.get().expect("started");
  assert!(pool.open_inline_now(), "warmup open must arm inline opens");

  // Park the single worker thread, flip inline_open=false, and prove file_open waits on worker.
  let entered = Arc::new(AtomicBool::new(false));
  let release = Arc::new(AtomicBool::new(false));
  let mut blocker = pin!(pool.run_blocking_unit_with((), {
    let entered = Arc::clone(&entered);
    let release = Arc::clone(&release);
    move || {
      entered.store(true, Ordering::Release);
      while !release.load(Ordering::Acquire) {
        thread::sleep(Duration::from_millis(1));
      }
      Ok(())
    }
  }));
  assert!(blocker.as_mut().poll(&mut cx).is_pending());
  while !entered.load(Ordering::Acquire) {
    thread::yield_now();
  }

  armed_host.inline_open.set(false);
  let mut worker_open = pin!(file_open(&armed_host, PathView::from(path.as_path()), opt));
  assert!(
    worker_open.as_mut().poll(&mut cx).is_pending(),
    "inline_open=false must queue on worker instead of opening inline"
  );
  let _ = pool.drain();
  assert!(
    worker_open.as_mut().poll(&mut cx).is_pending(),
    "worker open cannot finish while single worker thread is blocked"
  );
  assert_eq!(pool.in_flight_cnt(), 2);

  release.store(true, Ordering::Release);
  while blocker.as_mut().poll(&mut cx).is_pending() {
    let _ = pool.drain();
    thread::yield_now();
  }
  loop {
    match worker_open.as_mut().poll(&mut cx) {
      Poll::Ready(res) => {
        drop(res.expect("worker open must finish after worker unblocks"));
        break;
      }
      Poll::Pending => {
        let _ = pool.drain();
        thread::yield_now();
      }
    }
  }
  let _ = fs::remove_file(&path);
}

#[derive(Clone)]
struct FlakyWake {
  attempts: Arc<AtomicUsize>,
  succeeded: Arc<AtomicUsize>,
  fail_first: usize,
}

impl RemoteWake for FlakyWake {
  fn wake(&self) -> IoResult<()> {
    let n = self.attempts.fetch_add(1, Ordering::SeqCst);
    if n < self.fail_first {
      return Err(std::io::Error::new(ErrorKind::WouldBlock, "inject wake full").into());
    }
    self.succeeded.fetch_add(1, Ordering::Release);
    Ok(())
  }
}

#[test]
fn failed_worker_wake_rolls_back_so_next_completion_retries() {
  let attempts = Arc::new(AtomicUsize::new(0));
  let succeeded = Arc::new(AtomicUsize::new(0));
  let pool = FsPool::start(
    FlakyWake {
      attempts: Arc::clone(&attempts),
      succeeded: Arc::clone(&succeeded),
      fail_first: 1,
    },
    "hio-fsblock-flaky-wake",
  )
  .expect("disk pool starts");

  let noop_waker = Waker::noop();
  let mut cx = Context::from_waker(noop_waker);

  let mut first = pin!(pool.submit(FsOp::task(|| Ok(1)), ()));
  assert!(first.as_mut().poll(&mut cx).is_pending());
  let deadline = Instant::now() + Duration::from_secs(2);
  while attempts.load(Ordering::Acquire) < 1 {
    assert!(Instant::now() < deadline, "first wake never attempted");
    thread::sleep(Duration::from_millis(1));
  }
  assert_eq!(pool.wake_err_cnt(), 1);
  assert_eq!(succeeded.load(Ordering::Acquire), 0);

  // Without draining first, submit a second job; because the failed wake
  // rolled back the armed flag, the second completion must issue a retry wake.
  let mut second = pin!(pool.submit(FsOp::task(|| Ok(2)), ()));
  assert!(second.as_mut().poll(&mut cx).is_pending());
  let deadline2 = Instant::now() + Duration::from_secs(2);
  while succeeded.load(Ordering::Acquire) < 1 {
    assert!(
      Instant::now() < deadline2,
      "second completion never retried wake"
    );
    thread::sleep(Duration::from_millis(1));
  }
  assert_eq!(attempts.load(Ordering::Acquire), 2);
  assert_eq!(pool.wake_err_cnt(), 1);

  while pool.in_flight_cnt() > 0 {
    let _ = pool.drain();
    thread::yield_now();
  }
  assert!(matches!(
    first.as_mut().poll(&mut cx),
    Poll::Ready((hio_fsblock::FsOutcome::Ok(1), ()))
  ));
  assert!(matches!(
    second.as_mut().poll(&mut cx),
    Poll::Ready((hio_fsblock::FsOutcome::Ok(2), ()))
  ));
}
