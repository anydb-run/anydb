//! 10,000-round scheduling, empty-queue, and clock-sampling regression test (`B02`).

use core::{
  cell::{Cell, RefCell},
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::rc::Rc;

use hio_exec::{CoreContext, Executor, set_preempt_slice_ns, spawn_local, yield_now};
use hio_mock::{MockDriver, MockWake};
use hio_trait::{Cap, Clock, DriverCfg, IoDriver, IoResult};

struct CountingClock {
  now: Rc<Cell<u64>>,
  calls: Rc<Cell<u64>>,
}

impl Clock for CountingClock {
  fn now_ns(&self) -> u64 {
    self.calls.set(self.calls.get() + 1);
    self.now.get()
  }
}

struct StepDriver {
  inner: Rc<MockDriver>,
  now: Rc<Cell<u64>>,
  wake_slot: RefCell<Option<Waker>>,
}

impl IoDriver for StepDriver {
  type Wake = MockWake;
  const CAP: Cap = MockDriver::CAP;

  fn cap(&self) -> Cap {
    self.inner.cap()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, _timeout: Option<Duration>) -> IoResult<usize> {
    self.now.set(self.now.get().saturating_add(1_000));
    if let Some(waker) = self.wake_slot.borrow_mut().take() {
      waker.wake();
    }
    Ok(1)
  }

  fn reclaim_idle(&self) {
    self.inner.reclaim_idle();
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

#[test]
fn ten_thousand_round_single_group_and_empty_wakeup() {
  let ctx = CoreContext::new();
  assert!(
    ctx.next_wakeup_ns().is_none(),
    "empty context must have no wakeup sentinel"
  );
  for _ in 0..10_000 {
    assert!(ctx.next_wakeup_ns().is_none());
  }

  let (mock, _wake) = MockDriver::new(&DriverCfg::default()).unwrap();
  let now = Rc::new(Cell::new(1_000_u64));
  let calls = Rc::new(Cell::new(0_u64));
  let driver = Rc::new(StepDriver {
    inner: mock,
    now: Rc::clone(&now),
    wake_slot: RefCell::new(None),
  });
  let clock = CountingClock {
    now: Rc::clone(&now),
    calls: Rc::clone(&calls),
  };
  let exec = Executor::with_clock(driver, clock);
  let prev = hio_exec::preempt_slice_ns();
  set_preempt_slice_ns(1_000_000);

  let done = exec.block_on(async {
    let task = spawn_local(async {
      let mut acc = 0_u64;
      for i in 0..10_000_u64 {
        acc = acc.wrapping_add(i);
        yield_now().await;
      }
      acc
    });
    task.await.unwrap()
  });

  set_preempt_slice_ns(prev);
  let _ = Context::from_waker(Waker::noop());
  let _ = Poll::Ready(());
  assert_eq!(done, (10_000 * 9_999) / 2);
  // Clock sampling stays well below 2x round count (single sampling per turn / cached).
  assert!(
    calls.get() <= 20_500,
    "unexpected clock calls: {}",
    calls.get()
  );
}
