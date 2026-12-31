//! Verification tests for `CoreState` sleep-edge gating and `TaskWakeRef` zero-atomic direct wake.

#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise the cross-core wake and process path"
)]
use core::{
  cell::{Cell, RefCell},
  future::poll_fn,
  task::{Poll, Waker},
};
use std::{rc::Rc, sync::mpsc, thread, time::Duration};

use hio_exec::{
  CORE_NOTIFIED, CORE_PENDING, CORE_RUNNING, CORE_SLEEPING, Executor, RECLAIM_INTERVAL_NS,
  TaskWakeRef, timeout,
};
use hio_mock::MockPlatform;
use hio_trait::{DriverCfg, IoDriver, IoError, IoResult, Platform, RemoteWake};

/// Driver whose `submit_wait` blocks on a channel like a kernel wait.
struct ParkDriver {
  /// Wake token queue the loop blocks on.
  wake_rx: mpsc::Receiver<()>,
  /// Source of the wake handle returned by `local_wake`.
  wake_tx: mpsc::Sender<()>,
  /// Reports every real park to the test thread.
  park_tx: mpsc::Sender<()>,
}

impl ParkDriver {
  /// Creates a driver and a receiver that reports each real park.
  fn new() -> (Self, mpsc::Receiver<()>) {
    let (wake_tx, wake_rx) = mpsc::channel();
    let (park_tx, park_rx) = mpsc::channel();
    (
      Self {
        wake_rx,
        wake_tx,
        park_tx,
      },
      park_rx,
    )
  }
}

impl IoDriver for ParkDriver {
  type Wake = ParkWake;

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    match timeout {
      // A zero-bounded turn only consumes a wake that already landed.
      Some(dur) if dur.is_zero() => {
        let _ = self.wake_rx.try_recv();
      }
      Some(dur) => {
        let _ = self.park_tx.send(());
        let _ = self.wake_rx.recv_timeout(dur);
      }
      None => {
        let _ = self.park_tx.send(());
        let _ = self.wake_rx.recv();
      }
    }
    Ok(0)
  }

  fn local_wake(&self) -> Self::Wake {
    ParkWake {
      wake_tx: self.wake_tx.clone(),
    }
  }
}

/// Wake handle of [`ParkDriver`].
#[derive(Clone)]
struct ParkWake {
  /// Queue that turns a wake into one blocking-`recv` completion.
  wake_tx: mpsc::Sender<()>,
}

impl RemoteWake for ParkWake {
  fn wake(&self) -> IoResult<()> {
    // An unbounded channel never blocks the producer.
    let _ = self.wake_tx.send(());
    Ok(())
  }
}

/// Driver that records every park deadline and wakes the root future at once.
struct RecDriver {
  /// Every deadline handed to `submit_wait`, in call order.
  timeout_li: Rc<RefCell<Vec<Option<Duration>>>>,
  /// Root waker stored by the future that parks the loop.
  root: Rc<RefCell<Option<Waker>>>,
  /// Value reported by `has_dirty_reclaim`.
  dirty: bool,
}

impl IoDriver for RecDriver {
  type Wake = NoopWake;

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.timeout_li.borrow_mut().push(timeout);
    // Cloning keeps the slot usable for a later turn, and the wake is
    // delivered after the borrow ends.
    let waker = self.root.borrow().clone();
    if let Some(waker) = waker {
      waker.wake();
    }
    Ok(0)
  }

  fn has_dirty_reclaim(&self) -> bool {
    self.dirty
  }

  fn local_wake(&self) -> Self::Wake {
    NoopWake
  }
}

/// Wake handle of [`RecDriver`], which never sleeps and so never signals.
#[derive(Clone)]
struct NoopWake;

impl RemoteWake for NoopWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

/// Parks one `block_on` root exactly once and returns every deadline its
/// driver received before the root future completed.
fn park_timeout_li(dirty: bool) -> Vec<Option<Duration>> {
  let timeout_li = Rc::new(RefCell::new(Vec::new()));
  let root = Rc::new(RefCell::new(None::<Waker>));
  let exec = Executor::new(Rc::new(RecDriver {
    timeout_li: Rc::clone(&timeout_li),
    root: Rc::clone(&root),
    dirty,
  }));
  let slot = Rc::clone(&root);
  let mut polled = false;
  exec.block_on(poll_fn(move |cx| {
    if polled {
      return Poll::Ready(());
    }
    polled = true;
    *slot.borrow_mut() = Some(cx.waker().clone());
    Poll::Pending
  }));
  timeout_li.borrow().clone()
}

#[test]
fn block_on_bounds_park_only_for_dirty_reclaim() {
  // With no armed timer and no reclaimable cache the loop must hand the
  // driver a plain `None`, so it parks without a 1 Hz timeout of its own.
  let idle = park_timeout_li(false);
  assert!(!idle.is_empty(), "the root must have parked at least once");
  assert!(
    idle.iter().all(Option::is_none),
    "an idle driver must park unbounded: {idle:?}"
  );

  // A driver that reports reclaimable caches bounds the park by its next 1 Hz
  // reclaim tick instead.
  let dirty = park_timeout_li(true);
  let [Some(dur), ..] = dirty.as_slice() else {
    panic!("a dirty driver must park with a deadline: {dirty:?}");
  };
  assert!(
    *dur <= Duration::from_nanos(RECLAIM_INTERVAL_NS),
    "the 1 Hz reclaim tick must bound the park: {dur:?}"
  );
  assert!(
    !dur.is_zero(),
    "a zero bound is flushed before parking, so a park deadline is positive"
  );
}

#[test]
fn core_state_edge_transitions_suppress_duplicate_notifies() {
  let (driver, _wake) = MockPlatform::new_driver(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::new(driver);
  let gate = exec.core_state().clone();

  assert_eq!(gate.load(), CORE_RUNNING);
  assert!(gate.try_notify(|| Ok(())).is_none());
  gate.enter_sleep();
  assert_eq!(gate.load(), CORE_SLEEPING);
  let result = gate.try_notify(|| {
    assert_eq!(gate.load(), CORE_PENDING);
    assert!(gate.try_notify(|| Ok(())).is_none());
    Ok(())
  });
  assert!(matches!(result, Some(Ok(()))));
  assert_eq!(gate.load(), CORE_NOTIFIED);
  assert!(gate.try_notify(|| Ok(())).is_none());
  gate.leave_sleep();
  assert_eq!(gate.load(), CORE_RUNNING);

  gate.enter_sleep();
  assert!(matches!(
    gate.try_notify(|| Err(IoError::closed())),
    Some(Err(_))
  ));
  assert_eq!(gate.load(), CORE_SLEEPING);
  gate.leave_sleep();
}

#[test]
fn core_state_shared_flag_and_standalone_remote_ticket_wake() {
  let (driver, park_rx) = ParkDriver::new();
  let exec = Executor::new(Rc::new(driver));

  assert!(
    exec.core_state().is_shared(),
    "a fresh executor shares its single SleepGate with its gated root and remote wake hooks"
  );
  let gate = exec.core_state().clone();
  assert!(gate.is_shared());
  drop(gate);
  assert!(
    exec.core_state().is_shared(),
    "internal wake hooks still share the executor's gate"
  );

  // Even without an external `CoreState` clone, the remote ticket must wake
  // the parked loop through the single `CoreState`-gated wake hook without a
  // lost wakeup. The park is bounded by a deadline so a regression fails
  // instead of hanging.
  let (tx, rx) = mpsc::channel();
  let jh = exec.spawn(async move {
    let armed = Cell::new(false);
    poll_fn(|cx| {
      if armed.get() {
        return Poll::Ready(());
      }
      armed.set(true);
      let twr = TaskWakeRef::try_from_waker(cx.waker()).expect("owner local waker");
      tx.send(twr).expect("send twr");
      Poll::Pending
    })
    .await;
  });
  let remote = thread::spawn(move || {
    let twr = rx.recv().expect("recv twr");
    // Deliver the ticket only once the loop really blocks, so the wake has to
    // come from the ticket path instead of a still-spinning round.
    park_rx
      .recv_timeout(Duration::from_secs(2))
      .expect("the standalone loop must block before the remote wake");
    twr.wake();
    true
  });
  exec.block_on(async move {
    timeout(Duration::from_secs(3), jh)
      .await
      .expect("remote ticket wake must not wait for the deadline")
      .expect("join remotely woken task")
  });
  assert!(remote.join().expect("remote wake thread"));
  assert!(exec.core_state().is_shared());
  assert_eq!(exec.core_state().load(), CORE_RUNNING);
}

#[test]
fn single_sleep_gate_concurrent_wake_stress() {
  let (driver, _wake) = MockPlatform::new_driver(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::new(driver);
  let rounds = 200usize;
  let producers = 4usize;

  exec.block_on(async {
    for _ in 0..rounds {
      let mut handle_li = Vec::with_capacity(producers);
      for _ in 0..producers {
        let (tx, rx) = mpsc::channel();
        let jh = exec.spawn(async move {
          let armed = Cell::new(false);
          poll_fn(|cx| {
            if armed.get() {
              return Poll::Ready(());
            }
            armed.set(true);
            let twr = TaskWakeRef::try_from_waker(cx.waker()).expect("owner local waker");
            tx.send(twr).expect("send twr");
            Poll::Pending
          })
          .await;
        });
        let th = thread::spawn(move || {
          let twr = rx.recv().expect("recv twr");
          twr.wake();
        });
        handle_li.push((jh, th));
      }
      for (jh, th) in handle_li {
        timeout(Duration::from_secs(3), jh)
          .await
          .expect("concurrent remote wake must never hang")
          .expect("join woken task");
        th.join().expect("producer thread joins");
      }
    }
  });
  assert_eq!(exec.core_state().load(), CORE_RUNNING);
}

#[test]
fn task_wake_ref_same_core_direct_wake_cross_core_ticket_and_drop() {
  let (driver, _wake) = MockPlatform::new_driver(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::new(driver);

  // Same-core probe succeeds and wakes via 0-atomic LIFO push.
  let (tx, rx) = mpsc::channel();
  let jh = exec.spawn(async move {
    let armed = Cell::new(false);
    poll_fn(|cx| {
      if armed.get() {
        Poll::Ready(())
      } else {
        armed.set(true);
        let twr = TaskWakeRef::try_from_waker(cx.waker()).expect("owner local waker");
        assert!(twr.will_wake(cx.waker()));
        twr.wake();
        Poll::Pending
      }
    })
    .await;
  });
  exec.block_on(async move {
    jh.await.expect("join same-core task");
  });

  // Cross-core wake + late drop after executor teardown.
  let (driver2, _wake2) = MockPlatform::new_driver(&DriverCfg::new()).expect("mock driver2");
  let exec2 = Executor::new(driver2);
  let done2 = Rc::new(Cell::new(false));
  let done2_c = Rc::clone(&done2);
  exec2.spawn(async move {
    let armed = Cell::new(false);
    poll_fn(|cx| {
      if armed.get() {
        Poll::Ready(())
      } else {
        armed.set(true);
        let twr = TaskWakeRef::try_from_waker(cx.waker()).expect("owner local waker");
        tx.send(twr).expect("send twr");
        Poll::Pending
      }
    })
    .await;
    done2_c.set(true);
  });
  let _ = exec2.poll_step(4).expect("poll step 2");
  let twr = rx.recv().expect("recv twr");
  let h = thread::spawn(move || {
    assert!(TaskWakeRef::try_from_waker(Waker::noop()).is_none());
    twr.wake();
  });
  h.join().expect("cross-core twr wake");
  let _ = exec2.poll_step(4).expect("drain remote twr");
  assert!(done2.get());

  // Drop in-flight `TaskWakeRef` from remote thread while owner executor is live so the ticket frees cleanly.
  let (driver3, _wake3) = MockPlatform::new_driver(&DriverCfg::new()).expect("mock driver3");
  let exec3 = Executor::new(driver3);
  let (tx3, rx3) = mpsc::channel();
  exec3.spawn(async move {
    poll_fn(|cx| {
      let twr = TaskWakeRef::try_from_waker(cx.waker()).expect("owner local waker 3");
      let _ = tx3.send(twr);
      Poll::Pending::<()>
    })
    .await;
  });
  let _ = exec3.poll_step(4).expect("park 3");
  let twr3 = rx3.recv().expect("recv twr3");
  thread::spawn(move || drop(twr3))
    .join()
    .expect("remote drop");
  let _ = exec3.poll_step(4).expect("drain remote drop ticket");
  drop(exec3);
}
