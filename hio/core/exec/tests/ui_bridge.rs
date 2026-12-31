//! Verification tests for non-blocking `Executor::poll_step`, zero-wakeup idle mode, and `UiWakeBridge`.

#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise cross-core wake paths"
)]
use std::{cell::Cell, future::poll_fn, rc::Rc, sync::mpsc, task::Poll, thread, time::Duration};

use hio_exec::{Executor, RECLAIM_INTERVAL_NS, UiWakeBridge, sleep, yield_now};
use hio_mock::MockPlatform;
use hio_trait::{Clock, DriverCfg, Platform, ReclaimHook, RemoteWake};

/// Manual test clock so `poll_step` timer deadlines are deterministic even across Miri.
#[derive(Clone, Default)]
struct ManualClock {
  now_ns: Rc<Cell<u64>>,
}

impl ManualClock {
  fn new() -> Self {
    Self {
      now_ns: Rc::new(Cell::new(0)),
    }
  }

  fn advance(&self, dur: Duration) {
    let delta = dur.as_nanos().min(u128::from(u64::MAX)) as u64;
    self.now_ns.set(self.now_ns.get().saturating_add(delta));
  }
}

impl Clock for ManualClock {
  fn now_ns(&self) -> u64 {
    self.now_ns.get()
  }
}

/// Counting reclaim hook for testing dirty reclamation deadline reporting.
struct DirtyReclaimHook {
  cnt: Rc<Cell<usize>>,
}

impl ReclaimHook for DirtyReclaimHook {
  fn on_reclaim(&self, _now_ns: u64) {
    self.cnt.set(self.cnt.get() + 1);
  }
}

mod mock_ui {
  #![expect(
    clippy::disallowed_types,
    reason = "test adapter counts cross-thread UI wake signals"
  )]

  use core::sync::atomic::{AtomicUsize, Ordering};
  use std::sync::Arc;

  use hio_trait::UiWakeAdapter;

  #[derive(Clone)]
  pub struct TestUiAdapter {
    pub wake_cnt: Arc<AtomicUsize>,
  }

  impl TestUiAdapter {
    pub fn new() -> Self {
      Self {
        wake_cnt: Arc::new(AtomicUsize::new(0)),
      }
    }

    pub fn count(&self) -> usize {
      self.wake_cnt.load(Ordering::Acquire)
    }
  }

  impl UiWakeAdapter for TestUiAdapter {
    fn wake_ui(&self) {
      self.wake_cnt.fetch_add(1, Ordering::AcqRel);
    }
  }
}

use mock_ui::TestUiAdapter;

#[test]
fn poll_step_idle_zero_wakeup_and_budget_throttle() {
  let (driver, _wake) = MockPlatform::new_driver(&DriverCfg::new()).expect("mock driver");
  let clock = ManualClock::new();
  let exec = Executor::with_clock(driver, clock);

  // Idle state: never request periodic 1 Hz wakeups.
  let idle = exec.poll_step(16).expect("idle poll_step");
  assert_eq!(idle.polled, 0);
  assert!(!idle.has_more_work);
  assert_eq!(idle.next_user_deadline_ns, None);
  assert_eq!(idle.next_reclaim_deadline_ns, None);

  // Spawn 10 tasks that each yield once and finish.
  let done_cnt = Rc::new(Cell::new(0usize));
  for _ in 0..10 {
    let done = Rc::clone(&done_cnt);
    exec.spawn(async move {
      yield_now().await;
      done.set(done.get() + 1);
    });
  }

  // Budget = 3 throttles polling and reports `has_more_work = true`.
  let s1 = exec.poll_step(3).expect("step 1");
  assert_eq!(s1.polled, 3);
  assert!(s1.has_more_work);
  assert_eq!(done_cnt.get(), 0);

  // Subsequent bounded steps drain everything cleanly.
  let mut step_cnt = 0usize;
  while done_cnt.get() < 10 && step_cnt < 64 {
    let _ = exec.poll_step(4).expect("drive step");
    step_cnt += 1;
  }
  assert_eq!(done_cnt.get(), 10);

  let after = exec.poll_step(8).expect("post idle");
  assert_eq!(after.polled, 0);
  assert!(!after.has_more_work);
  // The completed tasks left their small cells in the per-core slab, so the
  // next 1 Hz tick owns one reclaim opportunity even without a user hook.
  assert!(after.next_reclaim_deadline_ns.is_some());
}

#[test]
fn poll_step_reports_user_timer_and_dirty_reclaim_deadline() {
  let (driver, _wake) = MockPlatform::new_driver(&DriverCfg::new()).expect("mock driver");
  let clock = ManualClock::new();
  let exec = Executor::with_clock(driver, clock.clone());

  let timer_done = Rc::new(Cell::new(false));
  let flag = Rc::clone(&timer_done);
  exec.spawn(async move {
    sleep(Duration::from_millis(50)).await;
    flag.set(true);
  });

  // First step polls the spawned task once; it registers the timer and suspends.
  let s1 = exec.poll_step(8).expect("arm timer");
  assert_eq!(s1.polled, 1);
  assert!(!timer_done.get());
  let user_due = s1
    .next_user_deadline_ns
    .expect("expected user timer deadline");
  assert!(user_due >= 50_000_000);
  assert_eq!(s1.next_reclaim_deadline_ns, None);

  // Advance clock partway: still pending.
  clock.advance(Duration::from_millis(20));
  let s2 = exec.poll_step(8).expect("before due");
  assert!(!timer_done.get());
  assert_eq!(s2.next_user_deadline_ns, Some(user_due));

  // Advance past deadline: timer fires and task completes.
  clock.advance(Duration::from_millis(35));
  let s3 = exec.poll_step(8).expect("past due");
  assert!(s3.polled >= 1);
  assert!(timer_done.get());
  assert_eq!(s3.next_user_deadline_ns, None);

  // Registering a reclaim hook enables 1 Hz deadline reporting while dirty.
  let reclaim_cnt = Rc::new(Cell::new(0usize));
  let hook_id = exec.register_reclaim(Rc::new(DirtyReclaimHook {
    cnt: Rc::clone(&reclaim_cnt),
  }));
  let s4 = exec.poll_step(8).expect("dirty reclaim");
  let hook_due = clock.now_ns().saturating_add(RECLAIM_INTERVAL_NS);
  // The slab tick was anchored at the context origin, so it may precede the hook.
  let expected_due = hook_due.min(RECLAIM_INTERVAL_NS);
  assert_eq!(s4.next_reclaim_deadline_ns, Some(expected_due));

  clock.advance(Duration::from_nanos(RECLAIM_INTERVAL_NS));
  let _ = exec.poll_step(8).expect("trigger reclaim");
  assert_eq!(reclaim_cnt.get(), 1);

  assert!(exec.unregister_reclaim(hook_id));
  let s5 = exec.poll_step(8).expect("no user hook");
  // The slab still caches the completed task cells, so it keeps a 1 Hz tick.
  assert!(s5.next_reclaim_deadline_ns.is_some());

  // One untouched tick later the slab returns its blocks and the step is clean.
  clock.advance(Duration::from_nanos(RECLAIM_INTERVAL_NS));
  let s6 = exec.poll_step(8).expect("slab released");
  assert_eq!(s6.next_reclaim_deadline_ns, None);
}

#[test]
fn ui_wake_bridge_coalesces_cross_thread_bursts_until_poll_step() {
  let (driver, _wake) = MockPlatform::new_driver(&DriverCfg::new()).expect("mock driver");
  let clock = ManualClock::new();
  let exec = Executor::with_clock(driver, clock);

  let adapter = TestUiAdapter::new();
  let bridge = UiWakeBridge::new(adapter.clone());
  exec.set_ui_wake(bridge.clone());

  assert!(!bridge.is_armed());

  // 100 concurrent wakes before the next `poll_step` coalesce into 1 `wake_ui`.
  let mut handle_li = Vec::new();
  for _ in 0..4 {
    let b = bridge.clone();
    handle_li.push(thread::spawn(move || {
      for _ in 0..25 {
        b.wake().expect("ui wake");
      }
    }));
  }
  for h in handle_li {
    h.join().expect("wake thread");
  }
  assert!(bridge.is_armed());
  assert_eq!(adapter.count(), 1);

  // `poll_step` re-arms the latch, allowing the next edge to notify once again.
  let _ = exec.poll_step(8).expect("rearm step");
  assert!(!bridge.is_armed());

  // Verify executor remote ticket wake path also notifies the UI adapter.
  let (tx, rx) = mpsc::channel();
  let done = Rc::new(Cell::new(false));
  let done_c = Rc::clone(&done);
  exec.spawn(async move {
    let fut = poll_fn(|cx| {
      let _ = tx.send(cx.waker().clone());
      Poll::Pending::<()>
    });
    let _ = fut.await;
    done_c.set(true);
  });
  let _ = exec.poll_step(8).expect("register waker");
  let remote_waker = rx.recv().expect("waker");
  assert_eq!(adapter.count(), 1);

  thread::spawn(move || {
    remote_waker.wake();
  })
  .join()
  .expect("remote wake");
  assert!(bridge.is_armed());
  assert_eq!(adapter.count(), 2);

  // Detaching the bridge stops further UI callbacks.
  exec.clear_ui_wake();
  let _ = exec.poll_step(8).expect("post clear");
  let _ = bridge.wake();
  // Calling bridge directly still toggles bridge itself, while executor remote wakes don't hit UI:
  let count_before = adapter.count();
  bridge.rearm_latch();
  let _ = exec.local_wake().wake();
  assert_eq!(adapter.count(), count_before);
}

#[test]
fn lock_free_wake_inbox_handles_concurrent_wakes_and_drop() {
  let thread_cnt = if cfg!(miri) { 2 } else { 4 };
  let task_per_thread = if cfg!(miri) { 8 } else { 32 };
  let total_task = thread_cnt * task_per_thread;

  let (driver, _wake) = MockPlatform::new_driver(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::new(driver);
  let adapter = TestUiAdapter::new();
  let bridge = UiWakeBridge::new(adapter.clone());
  exec.set_ui_wake(bridge.clone());

  let (tx, rx) = mpsc::channel();
  let completed = Rc::new(Cell::new(0usize));
  for _ in 0..total_task {
    let tx_c = tx.clone();
    let done_c = Rc::clone(&completed);
    exec.spawn(async move {
      let armed = Cell::new(false);
      poll_fn(|cx| {
        if armed.get() {
          Poll::Ready(())
        } else {
          armed.set(true);
          let _ = tx_c.send(cx.waker().clone());
          Poll::Pending
        }
      })
      .await;
      done_c.set(done_c.get() + 1);
    });
  }
  drop(tx);

  let _ = exec.poll_step(total_task * 2).expect("park all tasks");
  let waker_li: Vec<_> = rx.try_iter().collect();
  assert_eq!(waker_li.len(), total_task);

  let mut handle_li = Vec::with_capacity(thread_cnt);
  let mut iter = waker_li.into_iter();
  for _ in 0..thread_cnt {
    let chunk: Vec<_> = iter.by_ref().take(task_per_thread).collect();
    handle_li.push(thread::spawn(move || {
      for w in chunk {
        w.wake();
      }
    }));
  }
  for h in handle_li {
    h.join().expect("wake worker");
  }

  for _ in 0..64 {
    let outcome = exec.poll_step(total_task * 2).expect("drain wakes");
    if completed.get() == total_task && !outcome.has_more_work {
      break;
    }
  }
  assert_eq!(completed.get(), total_task);
  assert!(adapter.count() >= 1);

  // Drop executor while remote threads still race to wake/drop tickets.
  let (driver2, _wake2) = MockPlatform::new_driver(&DriverCfg::new()).expect("mock driver2");
  let exec2 = Executor::new(driver2);
  let (tx2, rx2) = mpsc::channel();
  for _ in 0..total_task {
    let tx_c = tx2.clone();
    exec2.spawn(async move {
      poll_fn(|cx| {
        let _ = tx_c.send(cx.waker().clone());
        Poll::Pending::<()>
      })
      .await;
    });
  }
  drop(tx2);
  let _ = exec2.poll_step(total_task * 2).expect("park exec2");
  let waker2_li: Vec<_> = rx2.try_iter().collect();
  assert_eq!(waker2_li.len(), total_task);

  let mut drop_handle_li = Vec::with_capacity(thread_cnt);
  let mut iter2 = waker2_li.into_iter();
  for _ in 0..thread_cnt {
    let chunk: Vec<_> = iter2.by_ref().take(task_per_thread).collect();
    drop_handle_li.push(thread::spawn(move || {
      for w in chunk {
        w.wake();
      }
    }));
  }
  drop(exec2);
  for h in drop_handle_li {
    h.join().expect("late remote wake");
  }
}
