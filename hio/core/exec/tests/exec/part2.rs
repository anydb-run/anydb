use super::*;

/// Clock the test moves by hand, so a turn that skips its clock read leaves the
/// wheel reading behind without waiting on the host clock.
struct ManualClock(Rc<Cell<u64>>);

impl Clock for ManualClock {
  fn now_ns(&self) -> u64 {
    self.0.get()
  }
}

/// Wraps a [`ManualClock`] and counts every reading the loop asks for.
struct CountingClock {
  /// Hand-moved reading.
  clock: ManualClock,
  /// Readings served so far.
  read_cnt: Rc<Cell<usize>>,
}

impl Clock for CountingClock {
  fn now_ns(&self) -> u64 {
    self.read_cnt.set(self.read_cnt.get() + 1);
    self.clock.now_ns()
  }
}

/// Reclaim hook that counts its ticks and wakes the root future.
struct WakeCountHook {
  /// Number of ticks offered so far.
  tick_cnt: Rc<Cell<usize>>,
  /// Waker of the root future, empty until the root registers itself.
  root: Rc<RefCell<Option<Waker>>>,
}

impl ReclaimHook for WakeCountHook {
  fn on_reclaim(&self, _now_ns: u64) {
    self.tick_cnt.set(self.tick_cnt.get() + 1);
    let waker = self.root.borrow().clone();
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

/// Clock readings a due reclaim tick may cost before the loop parks.
///
/// The zero-timeout branch used to read the clock once per skipped turn, so the
/// timer-free stretch of 63 turns cost about 65 readings.
const DUE_TICK_READ_MAX: usize = 8;
/// Reading the counting clock jumps to inside the spawned task, leaving the
/// reclaim tick armed at construction already due.
const DUE_TICK_JUMP_NS: u64 = 2 * RECLAIM_INTERVAL_NS;

#[test]
fn sleep_armed_after_a_timer_free_turn_keeps_its_delay() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let now = Rc::new(Cell::new(0_u64));
  let exec = Executor::with_clock(driver, ManualClock(Rc::clone(&now)));
  let done = Rc::new(Cell::new(false));
  let flag = Rc::clone(&done);
  exec.spawn_boxed(Box::pin(async move {
    // A turn that only yields arms nothing, so the executor skips its clock read
    // and the wheel reading stays at zero.
    yield_now().await;
    sleep(Duration::from_nanos(MANUAL_DELAY_NS)).await;
    flag.set(true);
  }));
  assert_eq!(exec.poll_step(1).expect("yield turn").polled, 1);
  // The clock jumps while the wheel still reads zero, which is what a busy loop
  // or a long park leaves behind.
  now.set(MANUAL_STEP_NS);
  assert_eq!(exec.poll_step(1).expect("arming turn").polled, 1);
  assert!(
    !done.get(),
    "the armed delay must not fire before it is due"
  );
  // A quarter of the delay has passed: a deadline resolved against the stale
  // reading would already have fired here.
  now.set(MANUAL_STEP_NS + MANUAL_DELAY_NS / 4);
  exec.poll_step(1).expect("partial turn");
  assert!(
    !done.get(),
    "a delay armed after a timer-free turn must keep its full length"
  );
  now.set(MANUAL_STEP_NS + MANUAL_DELAY_NS);
  exec.poll_step(1).expect("expiry turn");
  assert!(
    done.get(),
    "the delay must expire on its refreshed deadline"
  );
}

#[test]
fn jump_past_level_zero_keeps_a_relative_delay() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let now = Rc::new(Cell::new(0_u64));
  let exec = Executor::with_clock(driver, ManualClock(Rc::clone(&now)));
  let done = Rc::new(Cell::new(false));
  let flag = Rc::clone(&done);
  exec.spawn_boxed(Box::pin(async move {
    // A turn that only yields arms nothing, so the executor skips its clock read.
    yield_now().await;
    sleep(Duration::from_nanos(LEVEL0_DELAY_NS)).await;
    flag.set(true);
  }));
  assert_eq!(exec.poll_step(1).expect("yield turn").polled, 1);
  // The clock crosses all 64 ticks of Level 0 while the wheel still reads zero.
  // Arming against that stale cursor would place the node in a Level 1 slot whose
  // deadline already passed, so the reported deadline would be behind the clock.
  now.set(LEVEL0_JUMP_NS);
  let armed = exec.poll_step(1).expect("arming turn");
  assert_eq!(armed.polled, 1);
  assert_eq!(
    armed.next_user_deadline_ns,
    Some(LEVEL0_JUMP_NS + LEVEL0_DELAY_NS),
    "the arm must place the node against the jumped cursor"
  );
  assert!(
    !done.get(),
    "the armed delay must not fire before it is due"
  );
  now.set(LEVEL0_JUMP_NS + LEVEL0_DELAY_NS / 4);
  exec.poll_step(1).expect("partial turn");
  assert!(
    !done.get(),
    "a delay armed after a Level 0 jump must keep its full length"
  );
  now.set(LEVEL0_JUMP_NS + LEVEL0_DELAY_NS);
  exec.poll_step(1).expect("expiry turn");
  assert!(done.get(), "the delay must expire on its placed deadline");
}

#[test]
fn block_on_parks_for_a_delay_armed_after_a_level_zero_jump() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  // Apart from the explicit jump above, the backend clock only moves inside
  // `submit_wait`, so the loop reaches the sleep deadline exactly when it parks
  // instead of spinning on a due deadline.
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async {
    // A turn that only yields leaves the wheel reading stale.
    yield_now().await;
    driver.advance_clock(Duration::from_nanos(LEVEL0_JUMP_NS));
    sleep(Duration::from_nanos(LEVEL0_DELAY_NS)).await;
  });
  assert_eq!(
    driver.now_ns(),
    LEVEL0_JUMP_NS + LEVEL0_DELAY_NS,
    "the loop must sleep through the whole delay instead of spinning"
  );
}

#[test]
fn park_advances_to_a_due_reclaim_tick_instead_of_spinning() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let now = Rc::new(Cell::new(0_u64));
  let read_cnt = Rc::new(Cell::new(0_usize));
  let exec = Executor::with_clock(
    driver,
    CountingClock {
      clock: ManualClock(Rc::clone(&now)),
      read_cnt: Rc::clone(&read_cnt),
    },
  );
  let tick_cnt = Rc::new(Cell::new(0_usize));
  let root = Rc::new(RefCell::new(None::<Waker>));
  let id = exec.register_reclaim(Rc::new(WakeCountHook {
    tick_cnt: Rc::clone(&tick_cnt),
    root: Rc::clone(&root),
  }));
  // Registration belongs to the setup; count only the readings the loop issues.
  read_cnt.set(0);
  // The child runs after this turn already sampled the clock, so the wheel keeps
  // its old reading while the context reclaim tick falls due behind it.
  let jump_now = Rc::clone(&now);
  exec.spawn(async move {
    jump_now.set(DUE_TICK_JUMP_NS);
  });
  exec.block_on(poll_fn(|cx| {
    if tick_cnt.get() > 0 {
      return Poll::Ready(());
    }
    *root.borrow_mut() = Some(cx.waker().clone());
    Poll::Pending
  }));
  assert_eq!(
    tick_cnt.get(),
    1,
    "the due reclaim tick must run before the loop parks"
  );
  assert!(
    read_cnt.get() <= DUE_TICK_READ_MAX,
    "a due reclaim tick must not cost one clock read per skipped turn: {} reads",
    read_cnt.get()
  );
  assert!(exec.unregister_reclaim(id));
}

/// A built runtime hands the profile's spin and yield depths to the
/// process-wide backoff that every hot path reads through `Backoff::new`.
#[test]
fn profile_backoff_reaches_the_process_cfg() {
  // A depth no host derives by default, so the lazily probed value cannot make
  // this assertion pass by coincidence.
  let profile = HardwareProfile::default().with_backoff(3, 2);
  // The word is process-wide, so put the previous value back before asserting;
  // the other tests in this binary run in parallel and may build a backoff.
  let saved = active_cfg();
  set_backoff_from_profile(&profile);
  let applied_cfg = active_cfg();
  // The constructor every hot path uses now follows the applied profile.
  let mut applied = Backoff::new();
  let mut expected = Backoff::with_profile(3, 2);
  let mut same = true;
  for _ in 0..6 {
    same &= applied.is_done() == expected.is_done();
    applied.snooze();
    expected.snooze();
  }
  let done = applied.is_done();
  set_cfg(saved);
  // The profile counts two yield steps after three spins, so the sequence ends
  // at step index four.
  assert_eq!(applied_cfg, BackoffCfg::with_profile(3, 2));
  assert!(same, "the applied profile must drive `Backoff::new`");
  assert!(done, "the applied profile must reach its budget");
}

/// Test driver wrapper that injects scripted `submit_wait` errors and clock steps.
struct FaultDriver {
  inner: Rc<MockDriver>,
  err_li: RefCell<VecDeque<ErrorKind>>,
  clock_now: Option<Rc<Cell<u64>>>,
  park_step_ns: Cell<u64>,
  park_wake: RefCell<Option<Waker>>,
}

impl FaultDriver {
  fn new(inner: Rc<MockDriver>) -> Self {
    Self {
      inner,
      err_li: RefCell::new(VecDeque::new()),
      clock_now: None,
      park_step_ns: Cell::new(0),
      park_wake: RefCell::new(None),
    }
  }

  fn with_manual_clock(inner: Rc<MockDriver>, clock_now: Rc<Cell<u64>>) -> Self {
    Self {
      inner,
      err_li: RefCell::new(VecDeque::new()),
      clock_now: Some(clock_now),
      park_step_ns: Cell::new(0),
      park_wake: RefCell::new(None),
    }
  }
}

impl IoDriver for FaultDriver {
  type Wake = MockWake;

  const CAP: Cap = MockDriver::CAP;

  #[inline]
  fn cap(&self) -> Cap {
    self.inner.cap()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    if let Some(kind) = self.err_li.borrow_mut().pop_front() {
      return Err(IoError::new(kind));
    }
    let step = self.park_step_ns.get();
    if step > 0 {
      if let Some(now) = &self.clock_now {
        now.set(now.get().saturating_add(step));
      }
      if let Some(waker) = self.park_wake.borrow_mut().take() {
        waker.wake();
      }
      return Ok(1);
    }
    self.inner.submit_wait(timeout)
  }

  fn reclaim_idle(&self) {
    self.inner.reclaim_idle();
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

/// Fatal driver errors must abort `try_block_on` immediately instead of looping,
/// while `ErrorKind::Interrupted` is retried.
#[test]
fn try_block_on_fails_fast_on_non_interrupted_driver_error() {
  let (mock, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let driver = Rc::new(FaultDriver::new(mock));
  driver.err_li.borrow_mut().push_back(ErrorKind::Interrupted);
  driver.err_li.borrow_mut().push_back(ErrorKind::OutOfMemory);
  let exec = Executor::new(Rc::clone(&driver));
  let res = exec.try_block_on(poll_fn::<(), _>(|_| Poll::Pending));
  assert_eq!(
    res.expect_err("fatal driver error must return Err").kind(),
    ErrorKind::OutOfMemory
  );
  assert!(
    driver.err_li.borrow().is_empty(),
    "Interrupted must be retried and OutOfMemory must stop immediately"
  );
}

/// Consecutive short parks (< 10ms) extrapolate when unpinned, while a single
/// long park (>= 10ms) marks the wall clock stale for host resync.
#[test]
fn wall_clock_skips_resync_on_short_parks_and_resyncs_on_long_park() {
  const SHORT_PARK_NS: u64 = 9_000_000;
  const LONG_PARK_NS: u64 = 12_000_000;
  let (mock, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let now = Rc::new(Cell::new(0_u64));
  let driver = Rc::new(FaultDriver::with_manual_clock(mock, Rc::clone(&now)));
  let exec = Executor::with_clock(Rc::clone(&driver), ManualClock(Rc::clone(&now)));

  exec.block_on(async {
    #[cfg(not(miri))]
    {
      let base_us = wall_clock_us();
      driver.park_step_ns.set(SHORT_PARK_NS);
      for _ in 0..20 {
        let mut parked = false;
        poll_fn(|cx| {
          if parked {
            return Poll::Ready(());
          }
          parked = true;
          *driver.park_wake.borrow_mut() = Some(cx.waker().clone());
          Poll::Pending
        })
        .await;
        assert_eq!(
          wall_clock_us(),
          base_us + now.get() / 1_000,
          "short parks below 10ms must extrapolate without resyncing from SystemTime"
        );
      }

      driver.park_step_ns.set(LONG_PARK_NS);
      let mut parked = false;
      poll_fn(|cx| {
        if parked {
          return Poll::Ready(());
        }
        parked = true;
        *driver.park_wake.borrow_mut() = Some(cx.waker().clone());
        Poll::Pending
      })
      .await;
      assert_ne!(
        wall_clock_us(),
        base_us + now.get() / 1_000,
        "a park >= 10ms must mark an unpinned wall clock stale and resync from SystemTime"
      );
    }
    #[cfg(miri)]
    let _ = (SHORT_PARK_NS, LONG_PARK_NS);
  });
}

/// A timer-free busy loop still refreshes `cached_now_ns()` on the 1/64 sample turn.
#[test]
fn timer_free_busy_loop_refreshes_cached_now_ns() {
  assert_eq!(try_cached_now_ns(), None);
  let (mock, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let now = Rc::new(Cell::new(100_u64));
  let exec = Executor::with_clock(mock, ManualClock(Rc::clone(&now)));
  let max_seen = exec.block_on(async {
    let mut max_ns = cached_now_ns();
    for step in 1..=140_u64 {
      now.set(step * 1_000);
      yield_now().await;
      let cur = cached_now_ns();
      assert!(cur >= max_ns, "cached_now_ns must stay monotonic");
      max_ns = cur;
    }
    max_ns
  });
  assert!(
    max_seen >= 64_000,
    "timer-free busy loop must refresh cached_now_ns at least once per 64 turns, got {max_seen}"
  );
}

/// A root future resumed in the post-drive poll that spawns a task and calls
/// `yield_now` must let the spawned task run before resuming.
#[test]
fn root_post_drive_yield_now_runs_spawned_task() {
  let (mock, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let exec = Executor::with_driver_clock(mock);
  exec.block_on(async {
    // Await a spawned task so the root future resumes in the post-drive poll.
    let primer = exec.spawn(async { 1_u32 });
    assert_eq!(primer.await.expect("primer"), 1);

    let ran = Rc::new(Cell::new(false));
    let flag = Rc::clone(&ran);
    let child = exec.spawn(async move {
      flag.set(true);
    });
    yield_now().await;
    assert!(
      ran.get(),
      "yield_now from post-drive root poll must drive queued tasks first"
    );
    child.await.expect("child");
  });
}

/// A root future that advances the clock and yields from the pre-drive poll
/// must let the next turn refresh time before it resumes.
#[test]
fn root_yield_after_clock_advance_refreshes_time() {
  let (mock, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let now = Rc::new(Cell::new(0_u64));
  let exec = Executor::with_clock(mock, ManualClock(Rc::clone(&now)));
  exec.spawn(async {
    sleep(Duration::from_secs(1)).await;
  });
  exec.ctx().drive_until_idle();
  let observed = exec.block_on(async {
    now.set(15_000_000);
    yield_now().await;
    exec.ctx().now_ns()
  });
  assert_eq!(observed, 15_000_000);
}
