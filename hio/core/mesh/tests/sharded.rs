//! Lifecycle, invoke_on/invoke_on_all/map_reduce, rollback, and shutdown tests
//! for `Sharded<T>`.

#![expect(
  clippy::disallowed_methods,
  reason = "the test parks a blocking poller on a condition variable to observe cross-core wakeups"
)]
use core::{
  cell::Cell,
  future::Future,
  marker::PhantomData,
  pin::{Pin, pin},
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{
  rc::Rc,
  sync::{Arc, Condvar, Mutex},
  task::Wake,
  thread,
  time::Instant,
};

use hio_exec::Executor;
use hio_mesh::{MeshError, Sharded};
use hio_trait::{CoreId, ErrorKind, IoDriver, IoError, IoResult, RemoteWake};

/// Portable wake handle that parks the driver on a condition variable.
#[derive(Clone)]
struct ParkWake {
  state: Arc<(Mutex<bool>, Condvar)>,
}

impl ParkWake {
  fn new() -> Self {
    Self {
      state: Arc::new((Mutex::new(false), Condvar::new())),
    }
  }
}

impl RemoteWake for ParkWake {
  fn wake(&self) -> IoResult<()> {
    let mut guard = self
      .state
      .0
      .lock()
      .unwrap_or_else(|poison| poison.into_inner());
    *guard = true;
    self.state.1.notify_all();
    Ok(())
  }

  fn wake_from_core(&self, _core: CoreId) -> IoResult<()> {
    self.wake()
  }
}

/// Blocking driver that parks until a wake or the requested timeout.
struct ParkDriver {
  wake: ParkWake,
  reclaim_cnt: Arc<AtomicUsize>,
}

impl ParkDriver {
  fn new() -> Self {
    Self {
      wake: ParkWake::new(),
      reclaim_cnt: Arc::new(AtomicUsize::new(0)),
    }
  }
}

impl IoDriver for ParkDriver {
  type Wake = ParkWake;

  fn local_wake(&self) -> Self::Wake {
    self.wake.clone()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    if timeout == Some(Duration::ZERO) {
      let mut guard = self
        .wake
        .state
        .0
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
      *guard = false;
      return Ok(0);
    }
    let mut guard = self
      .wake
      .state
      .0
      .lock()
      .unwrap_or_else(|poison| poison.into_inner());
    if !*guard {
      guard = match timeout {
        Some(dur) => {
          let (guard, _) = self
            .wake
            .state
            .1
            .wait_timeout(guard, dur)
            .unwrap_or_else(|poison| poison.into_inner());
          guard
        }
        None => self
          .wake
          .state
          .1
          .wait(guard)
          .unwrap_or_else(|poison| poison.into_inner()),
      };
    }
    *guard = false;
    Ok(0)
  }

  fn reclaim_idle(&self) {
    self.reclaim_cnt.fetch_add(1, Ordering::Relaxed);
  }
}

/// `!Send` per-shard service holding one thread-local counter.
struct ShardLocalState {
  core: usize,
  local_cnt: Rc<Cell<usize>>,
  drop_cnt: Arc<AtomicUsize>,
  _not_send: PhantomData<Rc<()>>,
}

impl ShardLocalState {
  fn new(core: usize, drop_cnt: Arc<AtomicUsize>) -> Self {
    Self {
      core,
      local_cnt: Rc::new(Cell::new(core * 10)),
      drop_cnt,
      _not_send: PhantomData,
    }
  }

  fn bump(&self, delta: usize) -> usize {
    let next = self.local_cnt.get() + delta;
    self.local_cnt.set(next);
    next
  }
}

impl Drop for ShardLocalState {
  fn drop(&mut self) {
    self.drop_cnt.fetch_add(1, Ordering::SeqCst);
  }
}

/// Runs `fut` on a private single-core executor outside any shard.
fn block_simple<F: Future>(fut: F) -> F::Output {
  let exec = Executor::new(Rc::new(ParkDriver::new()));
  exec.block_on(fut)
}

/// Waker that unparks the thread polling a test future.
struct ThreadWake(thread::Thread);

impl Wake for ThreadWake {
  fn wake(self: Arc<Self>) {
    self.0.unpark();
  }
}

/// Polls `fut` until it settles, failing instead of hanging if it never does.
fn block_bounded<F: Future>(fut: F, timeout: Duration) -> F::Output {
  let waker = Waker::from(Arc::new(ThreadWake(thread::current())));
  let mut cx = Context::from_waker(&waker);
  let mut fut = pin!(fut);
  let deadline = Instant::now() + timeout;
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    let now = Instant::now();
    assert!(now < deadline, "job did not settle before the deadline");
    thread::park_timeout(deadline - now);
  }
}

#[test]
fn sharded_stop_settles_jobs_queued_before_shutdown() {
  let shard_cluster = Sharded::start_with(
    2,
    |_core| Ok(Rc::new(ParkDriver::new())),
    |core| Ok::<_, ()>(ShardLocalState::new(core, Arc::new(AtomicUsize::new(0)))),
  )
  .expect("start 2 shards");

  // Queue a batch whose pushes race the shutdown, then stop immediately. Every
  // handle must settle (its value or `ChannelClosed`), never stay pending in an
  // inbox the worker already left.
  let mut fut_li = Vec::new();
  for n in 0..16 {
    fut_li.push(shard_cluster.invoke_on(n % 2, async |s| s.bump(1)));
  }
  block_simple(shard_cluster.stop()).expect("graceful stop");

  for fut in fut_li {
    let out = block_bounded(fut, Duration::from_secs(10));
    assert!(
      matches!(out, Ok(_) | Err(MeshError::ChannelClosed)),
      "a job queued before stop must settle, got {out:?}"
    );
  }
}

/// A worker publishing `done` while `stop` registers its waker must never
/// leave the stop future parked.
///
/// `done` and the waker slot form a two-variable Dekker pair, so a missing
/// `SeqCst` edge only shows up as a lost wake on weak ordering. The round loop
/// keeps re-entering the stop registration window; a hang fails the bounded
/// wait instead of blocking the test.
#[test]
fn sharded_stop_never_misses_the_done_signal() {
  let round_cnt = if cfg!(miri) { 8 } else { 200 };
  for _ in 0..round_cnt {
    let shard_cluster = Sharded::start_with(
      2,
      |_core| Ok(Rc::new(ParkDriver::new())),
      |core| Ok::<_, ()>(ShardLocalState::new(core, Arc::new(AtomicUsize::new(0)))),
    )
    .expect("start 2 shards");
    block_bounded(shard_cluster.stop(), Duration::from_secs(10)).expect("graceful stop");
  }
}

#[test]
fn sharded_invoke_map_reduce_and_graceful_stop() {
  let drop_cnt = Arc::new(AtomicUsize::new(0));
  let shard_cluster = Sharded::start_with(3, |_core| Ok(Rc::new(ParkDriver::new())), {
    let drop_cnt = Arc::clone(&drop_cnt);
    move |core| Ok::<_, ()>(ShardLocalState::new(core, Arc::clone(&drop_cnt)))
  })
  .expect("start 3 shards");

  assert_eq!(shard_cluster.core_cnt(), 3);

  block_simple(async move {
    let v1 = shard_cluster
      .invoke_on(1, async |s| s.bump(5))
      .await
      .expect("invoke core 1");
    assert_eq!(v1, 15);

    let all_li = shard_cluster
      .invoke_on_all(async |s| {
        let _pinned: Pin<&Cell<usize>> = Pin::new(&*s.local_cnt);
        s.core + s.local_cnt.get()
      })
      .await
      .expect("invoke all");
    assert_eq!(all_li, vec![0, 16, 22]);

    let sum = shard_cluster
      .map_reduce(async |s| s.bump(1), 0_usize, |acc, v| acc + v)
      .await
      .expect("map_reduce");
    assert_eq!(sum, 1 + 16 + 21);

    let out_err = shard_cluster.invoke_on(99, async |s| s.core).await;
    assert!(matches!(out_err, Err(MeshError::InvalidCore { .. })));

    shard_cluster.stop().await.expect("graceful stop");
  });

  assert_eq!(
    drop_cnt.load(Ordering::SeqCst),
    3,
    "all shards must drop cleanly on stop"
  );
}

#[test]
fn sharded_rolls_back_when_shard_init_fails() {
  let create_cnt = Arc::new(AtomicUsize::new(0));
  let drop_cnt = Arc::new(AtomicUsize::new(0));
  let fail_seen = Arc::new(AtomicBool::new(false));

  struct DropProbe(Arc<AtomicUsize>);

  impl Drop for DropProbe {
    fn drop(&mut self) {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
  }

  let res = Sharded::start_with(4, |_core| Ok(Rc::new(ParkDriver::new())), {
    let create_cnt = Arc::clone(&create_cnt);
    let drop_cnt = Arc::clone(&drop_cnt);
    let fail_seen = Arc::clone(&fail_seen);
    move |core| {
      if core == 2 {
        fail_seen.store(true, Ordering::SeqCst);
        Err("boom")
      } else {
        create_cnt.fetch_add(1, Ordering::SeqCst);
        Ok(DropProbe(Arc::clone(&drop_cnt)))
      }
    }
  });

  assert!(matches!(res, Err(MeshError::InitFailed { .. })));
  assert!(fail_seen.load(Ordering::SeqCst));
  assert_eq!(
    drop_cnt.load(Ordering::SeqCst),
    create_cnt.load(Ordering::SeqCst),
    "already-started shards must roll back cleanly"
  );
}

#[test]
fn sharded_rolls_back_when_driver_ctor_fails() {
  let init_cnt = Arc::new(AtomicUsize::new(0));

  let res = Sharded::start_with(
    3,
    |core| {
      if core == 1 {
        // A distinct kind proves it survives into the startup error.
        Err(IoError::from_os(ErrorKind::NotFound, 2))
      } else {
        Ok(Rc::new(ParkDriver::new()))
      }
    },
    {
      let init_cnt = Arc::clone(&init_cnt);
      move |core| {
        init_cnt.fetch_add(1, Ordering::SeqCst);
        Ok::<_, ()>(ShardLocalState::new(core, Arc::new(AtomicUsize::new(0))))
      }
    },
  );

  match res {
    Err(MeshError::InitFailed { kind, source, .. }) => {
      assert_eq!(
        kind,
        ErrorKind::NotFound,
        "the driver failure keeps its kind"
      );
      assert_eq!(
        source.and_then(|err| err.raw_os_error()),
        Some(2),
        "the driver failure stays reachable as the error source"
      );
    }
    Err(other) => panic!("unexpected error: {other}"),
    Ok(_) => panic!("a failed driver constructor must abort startup"),
  }
  assert_eq!(
    init_cnt.load(Ordering::SeqCst),
    0,
    "no shard may enter phase 2 once a driver constructor failed"
  );
}

#[test]
fn sharded_stop_blocking_joins_and_reclaims() {
  let drop_cnt = Arc::new(AtomicUsize::new(0));
  let shard_cluster = Sharded::start_with(3, |_core| Ok(Rc::new(ParkDriver::new())), {
    let drop_cnt = Arc::clone(&drop_cnt);
    move |core| Ok::<_, ()>(ShardLocalState::new(core, Arc::clone(&drop_cnt)))
  })
  .expect("start 3 shards");

  let val = block_simple(shard_cluster.invoke_on(2, async |s| s.bump(1))).expect("invoke core 2");
  assert_eq!(val, 21);

  shard_cluster.stop_blocking();
  assert_eq!(
    drop_cnt.load(Ordering::SeqCst),
    3,
    "stop_blocking must join and reclaim every shard"
  );
}

#[test]
fn sharded_drop_reclaims_without_explicit_stop() {
  let drop_cnt = Arc::new(AtomicUsize::new(0));
  {
    let shard_cluster = Sharded::start_with(3, |_core| Ok(Rc::new(ParkDriver::new())), {
      let drop_cnt = Arc::clone(&drop_cnt);
      move |core| Ok::<_, ()>(ShardLocalState::new(core, Arc::clone(&drop_cnt)))
    })
    .expect("start 3 shards");

    let total =
      block_simple(shard_cluster.map_reduce(async |s| s.core, 0_usize, |acc, core| acc + core))
        .expect("map_reduce");
    assert_eq!(
      total, 3,
      "cores 0..3 must reduce to the sum of their indices"
    );
  }

  assert_eq!(
    drop_cnt.load(Ordering::SeqCst),
    3,
    "Drop must drain and join every shard thread"
  );
}

// Thread-local depth an `EnterProbe` raises on its worker thread.
thread_local! {
  static ENTER_DEPTH: Cell<usize> = const { Cell::new(0) };
}

/// Whether the current thread still holds the shard enter guard.
fn in_enter() -> bool {
  ENTER_DEPTH.with(|depth| depth.get() > 0)
}

/// Guard whose whole lifetime must stay inside the shard worker loop.
struct EnterProbe {
  drop_cnt: Arc<AtomicUsize>,
}

impl EnterProbe {
  fn new(drop_cnt: Arc<AtomicUsize>) -> Self {
    ENTER_DEPTH.with(|depth| depth.set(depth.get() + 1));
    Self { drop_cnt }
  }
}

impl Drop for EnterProbe {
  fn drop(&mut self) {
    ENTER_DEPTH.with(|depth| depth.set(depth.get() - 1));
    self.drop_cnt.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn start_with_enter_keeps_guard_for_whole_shard() {
  let drop_cnt = Arc::new(AtomicUsize::new(0));
  let init_outside = Arc::new(AtomicBool::new(false));
  let shard_cluster = Sharded::start_with_enter(
    vec![(); 3],
    |_core, ()| Ok(Rc::new(ParkDriver::new())),
    {
      let drop_cnt = Arc::clone(&drop_cnt);
      move |_driver| EnterProbe::new(Arc::clone(&drop_cnt))
    },
    {
      let init_outside = Arc::clone(&init_outside);
      move |core| {
        if !in_enter() {
          init_outside.store(true, Ordering::SeqCst);
        }
        Ok::<_, ()>(ShardLocalState::new(core, Arc::new(AtomicUsize::new(0))))
      }
    },
  )
  .expect("start 3 shards with an enter guard");

  assert!(
    !init_outside.load(Ordering::SeqCst),
    "init must run after the enter guard is installed"
  );
  assert_eq!(
    drop_cnt.load(Ordering::SeqCst),
    0,
    "a guard must live as long as its worker"
  );

  block_simple(async {
    for core in 0..shard_cluster.core_cnt() {
      let seen = shard_cluster
        .invoke_on(core, async |_svc| in_enter())
        .await
        .expect("invoke_on");
      assert!(seen, "invoke_on must run inside the enter guard");
    }
    shard_cluster.stop().await.expect("stop");
  });

  assert_eq!(
    drop_cnt.load(Ordering::SeqCst),
    3,
    "stopping every worker must drop its guard"
  );
}

/// Driver that raises a panic from `submit_wait` once armed.
///
/// Startup parks on the rendezvous condition variable rather than this driver,
/// so arming it from a shard job guarantees the panic is raised only after the
/// startup handshake completed.
struct PanicDriver {
  inner: ParkDriver,
  armed: Arc<AtomicBool>,
  parked: Arc<AtomicBool>,
}

impl IoDriver for PanicDriver {
  type Wake = ParkWake;

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    if self.armed.load(Ordering::Acquire) {
      self.parked.store(true, Ordering::Release);
      panic!("shard driver panicked after startup");
    }
    self.inner.submit_wait(timeout)
  }

  fn reclaim_idle(&self) {
    self.inner.reclaim_idle();
  }
}

#[test]
fn sharded_stop_reports_shard_panic() {
  let armed = Arc::new(AtomicBool::new(false));
  let parked = Arc::new(AtomicBool::new(false));

  let shard_cluster = Sharded::start_with(
    2,
    {
      let armed = Arc::clone(&armed);
      let parked = Arc::clone(&parked);
      move |_core| {
        Ok(Rc::new(PanicDriver {
          inner: ParkDriver::new(),
          armed: Arc::clone(&armed),
          parked: Arc::clone(&parked),
        }))
      }
    },
    |core| Ok::<_, ()>(ShardLocalState::new(core, Arc::new(AtomicUsize::new(0)))),
  )
  .expect("start 2 shards");

  // Arm the panic from a shard job: the job runs after the startup handshake,
  // and the loop parks in the driver right after draining it.
  let _handle = shard_cluster.invoke_on(0, {
    let armed = Arc::clone(&armed);
    async move |_svc| armed.store(true, Ordering::SeqCst)
  });

  let deadline = Instant::now() + Duration::from_secs(10);
  while !parked.load(Ordering::Acquire) {
    assert!(
      Instant::now() < deadline,
      "shard never reached its post-startup park"
    );
    thread::sleep(Duration::from_millis(1));
  }

  let res = block_simple(shard_cluster.stop());
  assert!(
    matches!(res, Err(MeshError::TaskPanicked)),
    "a shard that unwound must surface as TaskPanicked, got {res:?}"
  );
}
