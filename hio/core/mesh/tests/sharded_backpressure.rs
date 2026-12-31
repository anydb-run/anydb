//! Backpressure limits on the sharded per-core inbox and cooperative batch
//! dispatching.

#![expect(
  clippy::disallowed_methods,
  reason = "the test parks a blocking poller on a condition variable to observe cross-core wakeups"
)]
use core::{
  future::Future,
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

use hio_mesh::{MeshError, Sharded};
use hio_trait::{CoreId, IoDriver, IoResult, RemoteWake};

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

/// Shared state of a driver that can hold its core parked on demand.
struct HoldState {
  inner: Mutex<HoldInner>,
  cond: Condvar,
}

/// Mutable part of [`HoldState`].
struct HoldInner {
  /// While set, the driver never leaves `submit_wait`.
  held: bool,
  /// Set while the driver is blocked because the core is held.
  parked: bool,
  /// A remote wake is pending.
  wake: bool,
}

impl HoldState {
  fn new() -> Arc<Self> {
    Arc::new(Self {
      inner: Mutex::new(HoldInner {
        held: false,
        parked: false,
        wake: false,
      }),
      cond: Condvar::new(),
    })
  }
}

/// Wake handle paired with [`HoldDriver`].
#[derive(Clone)]
struct HoldWake {
  state: Arc<HoldState>,
}

impl RemoteWake for HoldWake {
  fn wake(&self) -> IoResult<()> {
    let mut guard = self
      .state
      .inner
      .lock()
      .unwrap_or_else(|poison| poison.into_inner());
    guard.wake = true;
    self.state.cond.notify_all();
    Ok(())
  }

  fn wake_from_core(&self, _core: CoreId) -> IoResult<()> {
    self.wake()
  }
}

/// Driver whose `submit_wait` blocks while the test holds the core.
struct HoldDriver {
  state: Arc<HoldState>,
}

impl IoDriver for HoldDriver {
  type Wake = HoldWake;

  fn local_wake(&self) -> Self::Wake {
    HoldWake {
      state: Arc::clone(&self.state),
    }
  }

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    let deadline = timeout.map(|dur| Instant::now() + dur);
    let mut guard = self
      .state
      .inner
      .lock()
      .unwrap_or_else(|poison| poison.into_inner());
    loop {
      if guard.held {
        guard.parked = true;
        self.state.cond.notify_all();
        guard = self
          .state
          .cond
          .wait(guard)
          .unwrap_or_else(|poison| poison.into_inner());
        continue;
      }
      if guard.wake {
        guard.wake = false;
        guard.parked = false;
        return Ok(0);
      }
      if let Some(dl) = deadline {
        let now = Instant::now();
        if now >= dl {
          guard.parked = false;
          return Ok(0);
        }
        let (next, _) = self
          .state
          .cond
          .wait_timeout(guard, dl - now)
          .unwrap_or_else(|poison| poison.into_inner());
        guard = next;
      } else {
        guard = self
          .state
          .cond
          .wait(guard)
          .unwrap_or_else(|poison| poison.into_inner());
      }
    }
  }

  fn reclaim_idle(&self) {}
}

/// Test-side control of a [`HoldDriver`].
#[derive(Clone)]
struct HoldCtrl {
  state: Arc<HoldState>,
}

impl HoldCtrl {
  /// Holds the core in `submit_wait` from the next park onward.
  fn hold(&self) {
    let mut guard = self
      .state
      .inner
      .lock()
      .unwrap_or_else(|poison| poison.into_inner());
    guard.held = true;
    self.state.cond.notify_all();
  }

  /// Waits until the held core actually entered `submit_wait`.
  fn wait_parked(&self) {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut guard = self
      .state
      .inner
      .lock()
      .unwrap_or_else(|poison| poison.into_inner());
    while !guard.parked {
      let now = Instant::now();
      assert!(now < deadline, "held shard core never parked");
      let (next, _) = self
        .state
        .cond
        .wait_timeout(guard, deadline - now)
        .unwrap_or_else(|poison| poison.into_inner());
      guard = next;
    }
  }

  /// Releases a held core so it can drain its inbox again.
  fn release(&self) {
    let mut guard = self
      .state
      .inner
      .lock()
      .unwrap_or_else(|poison| poison.into_inner());
    guard.held = false;
    guard.wake = true;
    self.state.cond.notify_all();
  }
}

#[test]
fn sharded_inbox_limits_inflight_jobs_and_drains_tail_batches() {
  let state = HoldState::new();
  let ctrl = HoldCtrl {
    state: Arc::clone(&state),
  };
  let shard_cluster = Sharded::start_with(
    1,
    {
      let state = Arc::clone(&state);
      move |_core| {
        Ok(Rc::new(HoldDriver {
          state: Arc::clone(&state),
        }))
      }
    },
    |_core| Ok::<_, ()>(7usize),
  )
  .expect("start shard");

  ctrl.hold();
  ctrl.wait_parked();

  let waker = Waker::from(Arc::new(ThreadWake(thread::current())));
  let mut cx = Context::from_waker(&waker);
  type CallFut = Pin<Box<dyn Future<Output = hio_mesh::Result<usize>>>>;
  let mut accepted: Vec<CallFut> = Vec::new();
  let mut full_cnt = 0usize;
  for _ in 0..1000 {
    let mut fut: CallFut = Box::pin(shard_cluster.invoke_on(0, async |svc: &usize| *svc));
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(Err(MeshError::QueueFull { core: 0 })) => full_cnt += 1,
      Poll::Ready(other) => panic!("unexpected immediate result: {other:?}"),
      Poll::Pending => accepted.push(fut),
    }
  }
  assert_eq!(
    accepted.len(),
    64,
    "a paused core must accept at most 64 in-flight jobs"
  );
  assert_eq!(
    full_cnt, 936,
    "every submission past the cap must report QueueFull"
  );

  ctrl.release();
  block_bounded(
    async move {
      for mut fut in accepted {
        let out = fut.as_mut().await.expect("accepted job must settle");
        assert_eq!(out, 7);
      }
    },
    Duration::from_secs(10),
  );

  // Every settled task returned its slot, so another full batch fits while the
  // core is held, and no new submission is needed to drain the tail.
  ctrl.hold();
  ctrl.wait_parked();
  let mut tail: Vec<CallFut> = Vec::new();
  for _ in 0..20 {
    let mut fut: CallFut = Box::pin(shard_cluster.invoke_on(0, async |svc: &usize| *svc));
    match fut.as_mut().poll(&mut cx) {
      Poll::Pending => tail.push(fut),
      Poll::Ready(other) => panic!("expected an accepted job, got {other:?}"),
    }
  }
  assert_eq!(tail.len(), 20, "returned slots must accept a new batch");
  ctrl.release();
  block_bounded(
    async move {
      for mut fut in tail {
        let out = fut.as_mut().await.expect("tail job must settle");
        assert_eq!(out, 7);
      }
    },
    Duration::from_secs(10),
  );

  block_bounded(shard_cluster.stop(), Duration::from_secs(10)).expect("graceful stop");
}

#[test]
fn sharded_probe_progresses_under_continuous_submissions() {
  /// Stops a background flood thread even when the test unwinds.
  struct StopOnDrop(Arc<AtomicBool>);

  impl Drop for StopOnDrop {
    fn drop(&mut self) {
      self.0.store(true, Ordering::Release);
    }
  }

  let shard_cluster = Sharded::start_with(
    1,
    |_core| Ok(Rc::new(ParkDriver::new())),
    |_core| Ok::<_, ()>(()),
  )
  .expect("start shard");

  let stop_flood = Arc::new(AtomicBool::new(false));
  thread::scope(|scope| {
    let stop_guard = StopOnDrop(Arc::clone(&stop_flood));
    let shard_ref = &shard_cluster;
    let flood = {
      let stop_flood = Arc::clone(&stop_flood);
      scope.spawn(move || {
        while !stop_flood.load(Ordering::Acquire) {
          drop(shard_ref.invoke_on(0, async |_svc: &()| ()));
        }
      })
    };

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut probe_cnt = 0usize;
    while probe_cnt < 4 {
      match block_bounded(
        shard_cluster.invoke_on(0, async |_svc: &()| ()),
        Duration::from_secs(5),
      ) {
        Ok(()) => probe_cnt += 1,
        Err(MeshError::QueueFull { core: 0 }) => {
          assert!(
            Instant::now() < deadline,
            "same-core probe starved under continuous submissions"
          );
          thread::yield_now();
        }
        Err(other) => panic!("probe failed: {other}"),
      }
    }

    drop(stop_guard);
    flood.join().expect("flood thread");
  });

  block_bounded(shard_cluster.stop(), Duration::from_secs(10)).expect("graceful stop");
}
