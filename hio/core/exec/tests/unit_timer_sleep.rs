//! Sleep, timeout, interval, reclaim-hook and teardown timer tests.

#![cfg(feature = "std")]
#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise TLS teardown order"
)]

use std::{
  cell::{Cell, RefCell},
  future::{Future, pending, poll_fn, ready},
  io,
  mem::forget,
  pin::{Pin, pin},
  ptr::NonNull,
  rc::Rc,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
  thread,
  time::{Duration, Instant},
};

use hio_exec::{
  CoreContext, Deadline, ExecError, NS_PER_TICK, RECLAIM_INTERVAL_NS, ReclaimId, Sleep, TimerNode,
  TimerWheel, interval, register_reclaim, sleep, sleep_until, spawn_local, timeout, timeout_at,
  try_register_reclaim, try_spawn_local, unregister_reclaim,
};
use hio_trait::{IoError, ReclaimHook};

fn wheel_span() -> u64 {
  TimerWheel::new(0).span_ns() / NS_PER_TICK
}

#[cfg(miri)]
const RAND_SLEEP_OP_CNT: usize = 120;
#[cfg(not(miri))]
const RAND_SLEEP_OP_CNT: usize = 1_000;

static TOKEN_ZERO: u8 = 0;
static TOKEN_ONE: u8 = 1;

unsafe fn token_clone(data: *const ()) -> RawWaker {
  RawWaker::new(data, &TOKEN_VTABLE)
}
unsafe fn token_wake(_data: *const ()) {}
unsafe fn token_wake_ref(_data: *const ()) {}
unsafe fn token_drop(_data: *const ()) {}

static TOKEN_VTABLE: RawWakerVTable =
  RawWakerVTable::new(token_clone, token_wake, token_wake_ref, token_drop);

fn token_waker(tag: usize) -> Waker {
  let data = if tag == 0 {
    NonNull::from(&TOKEN_ZERO)
  } else {
    NonNull::from(&TOKEN_ONE)
  };
  // SAFETY: every vtable function ignores the payload and owns no state.
  unsafe {
    Waker::from_raw(RawWaker::new(
      data.cast::<()>().as_ptr().cast_const(),
      &TOKEN_VTABLE,
    ))
  }
}

struct HookState {
  victim: *mut Sleep,
  live: Cell<u32>,
  dropped: Cell<bool>,
}

unsafe fn hook_clone(data: *const ()) -> RawWaker {
  // SAFETY: `data` points to a live `HookState` owned by this test.
  let state = unsafe { &*data.cast::<HookState>() };
  state.live.set(state.live.get() + 1);
  RawWaker::new(data, &HOOK_VTABLE)
}

unsafe fn hook_release(data: *const ()) {
  // SAFETY: `data` points to a live `HookState` owned by this test.
  let state = unsafe { &*data.cast::<HookState>() };
  let next = state.live.get() - 1;
  state.live.set(next);
  if next != 0 {
    return;
  }
  let victim = state.victim;
  // SAFETY: the last reference reclaims the leaked state exactly once.
  let state = unsafe { Box::from_raw(data.cast_mut().cast::<HookState>()) };
  let drop_victim = !state.dropped.replace(true);
  drop(state);
  if drop_victim {
    // SAFETY: `victim` came from `Box::into_raw` and is dropped exactly once.
    drop(unsafe { Box::from_raw(victim) });
  }
}

unsafe fn hook_wake(data: *const ()) {
  // SAFETY: the caller owns one reference, which this wake consumes.
  unsafe { hook_release(data) };
}

unsafe fn hook_wake_ref(_data: *const ()) {}

unsafe fn hook_drop(data: *const ()) {
  // SAFETY: dropping the waker releases one reference.
  unsafe { hook_release(data) };
}

static HOOK_VTABLE: RawWakerVTable =
  RawWakerVTable::new(hook_clone, hook_wake, hook_wake_ref, hook_drop);

fn hook_waker(victim: *mut Sleep) -> Waker {
  let state = Box::into_raw(Box::new(HookState {
    victim,
    live: Cell::new(1),
    dropped: Cell::new(false),
  }));
  // SAFETY: `state` stays live until the last reference releases it.
  unsafe { Waker::from_raw(RawWaker::new(state.cast::<()>().cast_const(), &HOOK_VTABLE)) }
}

fn poll_fut<F: Future>(fut: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
  let mut cx = Context::from_waker(waker);
  fut.poll(&mut cx)
}

fn poll_box(sleep_box: &mut Box<Sleep>, waker: &Waker) -> Poll<()> {
  // SAFETY: the box keeps the sleep at a fixed address for its whole life.
  let mut pinned = unsafe { Pin::new_unchecked(&mut **sleep_box) };
  poll_fut(pinned.as_mut(), waker)
}

fn lcg_next(state: &mut u64) -> u64 {
  *state = state
    .wrapping_mul(6_364_136_223_846_793_005)
    .wrapping_add(1_442_695_040_888_963_407);
  *state
}

#[test]
fn sleep_outlive_ctx_drop() {
  let ctx1 = CoreContext::with_now_ns(0);
  let ctx2 = CoreContext::with_now_ns(0);
  let noop = Waker::noop();
  let mut sleep_fut = pin!(sleep(Duration::from_millis(10)));

  {
    let _guard = ctx1.enter();
    assert!(poll_fut(sleep_fut.as_mut(), noop).is_pending());
    assert!(sleep_fut.node().is_some_and(TimerNode::is_armed));
  }
  drop(ctx1);
  assert!(
    !sleep_fut.node().is_some_and(TimerNode::is_armed),
    "context drop must unlink the surviving node"
  );

  {
    let _guard = ctx2.enter();
    assert!(poll_fut(sleep_fut.as_mut(), noop).is_pending());
    let deadline_ns = ctx2
      .next_deadline_ns()
      .expect("re-armed on the new context");
    ctx2.advance_time(deadline_ns);
    assert!(poll_fut(sleep_fut.as_mut(), noop).is_ready());
  }
}

#[test]
fn sleep_waker_replace_and_zero_dur() {
  let ctx = CoreContext::with_now_ns(0);
  {
    let _guard = ctx.enter();
    let mut zero_fut = pin!(sleep(Duration::ZERO));
    assert!(poll_fut(zero_fut.as_mut(), Waker::noop()).is_ready());
    assert!(!zero_fut.node().is_some_and(TimerNode::is_armed));

    let mut past_fut = pin!(sleep_until(Deadline::Ns(0)));
    assert!(poll_fut(past_fut.as_mut(), Waker::noop()).is_ready());

    let mut wake_fut = pin!(sleep(Duration::from_millis(10)));
    assert!(poll_fut(wake_fut.as_mut(), &token_waker(0)).is_pending());
    assert!(poll_fut(wake_fut.as_mut(), &token_waker(1)).is_pending());
    assert!(wake_fut.node().is_some_and(TimerNode::is_armed));
    assert_eq!(ctx.next_deadline_ns(), Some(10 * NS_PER_TICK));
    ctx.advance_time(10 * NS_PER_TICK);
    assert!(poll_fut(wake_fut.as_mut(), &token_waker(1)).is_ready());
  }

  let past_ctx = CoreContext::with_now_ns(5_000_000);
  {
    let _guard = past_ctx.enter();
    let mut past_fut = pin!(sleep_until(Deadline::Ns(1)));
    assert!(poll_fut(past_fut.as_mut(), Waker::noop()).is_ready());
  }
}

#[test]
fn sleep_node_is_unmaterialized_until_polled() {
  let ctx = CoreContext::with_now_ns(0);
  let _guard = ctx.enter();
  let mut sleep_fut = pin!(sleep(Duration::from_millis(10)));
  assert!(
    sleep_fut.node().is_none(),
    "a sleep that was never polled owns no timer node"
  );
  assert_eq!(ctx.next_deadline_ns(), None);

  let mut ready_fut = pin!(timeout(Duration::from_millis(10), async {}));
  assert!(poll_fut(ready_fut.as_mut(), Waker::noop()).is_ready());
  assert_eq!(ctx.next_deadline_ns(), None);

  assert!(poll_fut(sleep_fut.as_mut(), Waker::noop()).is_pending());
  assert!(sleep_fut.node().is_some());
}

#[test]
fn u64_max_deadline_fire() {
  let ctx = CoreContext::with_now_ns(0);
  let _guard = ctx.enter();
  let mut max_deadline = pin!(sleep_until(Deadline::Ns(u64::MAX)));
  let mut max_dur = pin!(sleep(Duration::MAX));
  assert!(poll_fut(max_deadline.as_mut(), Waker::noop()).is_pending());
  assert!(poll_fut(max_dur.as_mut(), Waker::noop()).is_pending());

  ctx.advance_time(u64::MAX - 1);
  assert!(poll_fut(max_deadline.as_mut(), Waker::noop()).is_pending());
  assert!(poll_fut(max_dur.as_mut(), Waker::noop()).is_pending());

  ctx.advance_time(u64::MAX);
  assert!(poll_fut(max_deadline.as_mut(), Waker::noop()).is_ready());
  assert!(poll_fut(max_dur.as_mut(), Waker::noop()).is_ready());
}

#[test]
fn random_sleep_drop_miri() {
  let span = wheel_span();
  let seed_li = [
    0x2545_f491_4f6c_dd1d_u64,
    0x9e37_79b9_7f4a_7c15,
    0x5851_f42d_4c95_7f2d,
  ];
  for seed in seed_li {
    let ctx = CoreContext::with_now_ns(0);
    {
      let _guard = ctx.enter();
      let mut sleep_li: Vec<Box<Sleep>> = Vec::new();
      let mut state = seed;
      let mut now_ns = 0u64;
      for _ in 0..RAND_SLEEP_OP_CNT {
        match lcg_next(&mut state) % 4 {
          0 => {
            let tick = 1 + lcg_next(&mut state) % (2 * span);
            let mut sleep_box = Box::new(sleep(Duration::from_nanos(tick * NS_PER_TICK)));
            let _ = poll_box(&mut sleep_box, Waker::noop());
            sleep_li.push(sleep_box);
          }
          1 => {
            if let Some(sleep_box) = sleep_li.last_mut() {
              let _ = poll_box(sleep_box, Waker::noop());
            }
          }
          2 => {
            if !sleep_li.is_empty() {
              let idx = (lcg_next(&mut state) as usize) % sleep_li.len();
              drop(sleep_li.swap_remove(idx));
            }
          }
          _ => {
            now_ns = now_ns.saturating_add((1 + lcg_next(&mut state) % span) * NS_PER_TICK);
            ctx.advance_time(now_ns);
          }
        }
      }
      drop(sleep_li);
      assert!(ctx.next_deadline_ns().is_none());
    }
  }
}

#[test]
fn timeout_ready_and_elapsed() {
  let ctx = CoreContext::with_now_ns(0);
  {
    let _guard = ctx.enter();
    let mut fast = pin!(timeout(Duration::from_secs(1), ready(7u32)));
    assert_eq!(poll_fut(fast.as_mut(), Waker::noop()), Poll::Ready(Ok(7)));
    assert!(
      ctx.next_deadline_ns().is_none(),
      "a ready future must not arm the wheel"
    );

    let mut slow = pin!(timeout(Duration::from_millis(10), pending::<u32>()));
    assert!(poll_fut(slow.as_mut(), Waker::noop()).is_pending());
    ctx.advance_time(10 * NS_PER_TICK);
    let out = poll_fut(slow.as_mut(), Waker::noop());
    let Poll::Ready(Err(elapsed)) = out else {
      panic!("the slow future must time out");
    };
    assert_eq!(
      IoError::from(io::Error::from(elapsed)).kind(),
      io::ErrorKind::TimedOut
    );

    let anchor = Instant::now();
    ctx.set_clock_anchor(anchor, 0);
    let target = anchor + Duration::from_millis(20);
    let mut instant_fut = pin!(timeout_at(target, pending::<u32>()));
    assert!(poll_fut(instant_fut.as_mut(), Waker::noop()).is_pending());
    assert_eq!(ctx.next_deadline_ns(), Some(20 * NS_PER_TICK));
    ctx.advance_time(20 * NS_PER_TICK);
    assert!(matches!(
      poll_fut(instant_fut.as_mut(), Waker::noop()),
      Poll::Ready(Err(_))
    ));
  }
}

#[test]
fn timeout_late_ready_disarm() {
  let ctx = CoreContext::with_now_ns(0);
  let _guard = ctx.enter();
  let ready_flag = Rc::new(Cell::new(false));
  let inner = {
    let ready_flag = Rc::clone(&ready_flag);
    poll_fn(move |_| {
      if ready_flag.get() {
        Poll::Ready(7u32)
      } else {
        Poll::Pending
      }
    })
  };
  let mut fut = pin!(timeout(Duration::from_millis(10), inner));
  assert!(poll_fut(fut.as_mut(), Waker::noop()).is_pending());
  assert!(
    ctx.next_deadline_ns().is_some(),
    "the pending inner future arms the sleep"
  );

  ready_flag.set(true);
  assert_eq!(poll_fut(fut.as_mut(), Waker::noop()), Poll::Ready(Ok(7)));
  assert!(
    ctx.next_deadline_ns().is_none(),
    "a late ready must disarm the sleep before the timeout drops",
  );
}

#[test]
fn interval_cadence_and_catchup() {
  let ctx = CoreContext::with_now_ns(0);
  let mut itv = interval(Duration::from_millis(100));
  {
    let _guard = ctx.enter();
    {
      let mut fut = pin!(itv.tick());
      assert!(poll_fut(fut.as_mut(), Waker::noop()).is_pending());
      assert_eq!(ctx.next_deadline_ns(), Some(64 * NS_PER_TICK));
      ctx.advance_time(100 * NS_PER_TICK);
      assert_eq!(
        poll_fut(fut.as_mut(), Waker::noop()),
        Poll::Ready(100 * NS_PER_TICK)
      );
    }
    {
      let mut fut = pin!(itv.tick());
      assert!(poll_fut(fut.as_mut(), Waker::noop()).is_pending());
      assert_eq!(ctx.next_deadline_ns(), Some(192 * NS_PER_TICK));
      ctx.advance_time(200 * NS_PER_TICK);
      assert_eq!(
        poll_fut(fut.as_mut(), Waker::noop()),
        Poll::Ready(200 * NS_PER_TICK)
      );
    }
    {
      let mut fut = pin!(itv.tick());
      assert!(poll_fut(fut.as_mut(), Waker::noop()).is_pending());
      ctx.advance_time(550 * NS_PER_TICK);
      assert_eq!(
        poll_fut(fut.as_mut(), Waker::noop()),
        Poll::Ready(550 * NS_PER_TICK)
      );
    }
    {
      let mut fut = pin!(itv.tick());
      assert!(poll_fut(fut.as_mut(), Waker::noop()).is_pending());
      assert_eq!(ctx.next_deadline_ns(), Some(640 * NS_PER_TICK));
    }
    assert_eq!(ctx.next_deadline_ns(), None, "a cancelled tick must disarm");
  }
  assert_eq!(itv.period(), Duration::from_millis(100));
  itv.reset();
}

#[test]
#[should_panic(expected = "interval period must not be zero")]
fn interval_zero_period_reject() {
  let _itv = interval(Duration::ZERO);
}

struct CountHook {
  cnt: Rc<Cell<usize>>,
}

impl ReclaimHook for CountHook {
  fn on_reclaim(&self, _now_ns: u64) {
    self.cnt.set(self.cnt.get() + 1);
  }
}

struct StageHook {
  a_cnt: Rc<Cell<usize>>,
  b_cnt: Rc<Cell<usize>>,
  b_id: Rc<Cell<Option<ReclaimId>>>,
}

impl ReclaimHook for StageHook {
  fn on_reclaim(&self, _now_ns: u64) {
    let next = self.a_cnt.get() + 1;
    self.a_cnt.set(next);
    if next == 1 {
      let id = register_reclaim(Rc::new(CountHook {
        cnt: Rc::clone(&self.b_cnt),
      }));
      self.b_id.set(Some(id));
    } else if next == 3
      && let Some(id) = self.b_id.get()
    {
      unregister_reclaim(id);
    }
  }
}

#[test]
fn reclaim_1hz_and_reentrant() {
  assert_eq!(
    try_register_reclaim(Rc::new(CountHook {
      cnt: Rc::new(Cell::new(0))
    }))
    .err(),
    Some(ExecError::NoExecutor),
  );

  let ctx = CoreContext::with_now_ns(0);
  let _guard = ctx.enter();
  let a_cnt = Rc::new(Cell::new(0));
  let b_cnt = Rc::new(Cell::new(0));
  let b_id = Rc::new(Cell::new(None));
  let _id = ctx.register_reclaim(Rc::new(StageHook {
    a_cnt: Rc::clone(&a_cnt),
    b_cnt: Rc::clone(&b_cnt),
    b_id: Rc::clone(&b_id),
  }));
  assert_eq!(ctx.next_wakeup_ns(), Some(RECLAIM_INTERVAL_NS));

  let mut sleep_fut = pin!(sleep(Duration::from_millis(50)));
  assert!(poll_fut(sleep_fut.as_mut(), Waker::noop()).is_pending());
  assert_eq!(ctx.next_wakeup_ns(), Some(50 * NS_PER_TICK));
  assert_eq!(ctx.advance_time(50 * NS_PER_TICK).fired, 1);

  assert_eq!(ctx.advance_time(RECLAIM_INTERVAL_NS).reclaimed, 1);
  assert_eq!(a_cnt.get(), 1, "the first hook registered a sibling");
  assert_eq!(b_cnt.get(), 0, "the sibling waits for the next tick");

  assert_eq!(ctx.advance_time(2 * RECLAIM_INTERVAL_NS).reclaimed, 2);
  assert_eq!(a_cnt.get(), 2);
  assert_eq!(b_cnt.get(), 1);

  assert_eq!(
    ctx.advance_time(3 * RECLAIM_INTERVAL_NS).reclaimed,
    1,
    "a sibling unregistered inside a callback is skipped"
  );
  assert_eq!(a_cnt.get(), 3);
  assert_eq!(b_cnt.get(), 1);
}

#[test]
fn waker_drop_disarm_reentrant() {
  {
    let ctx = CoreContext::with_now_ns(0);
    let _guard = ctx.enter();
    let mut victim = Box::new(sleep(Duration::from_millis(100)));
    assert!(poll_box(&mut victim, Waker::noop()).is_pending());
    let victim_raw = Box::into_raw(victim);

    let mut probe = Box::new(sleep(Duration::from_millis(10)));
    let hook = hook_waker(victim_raw);
    assert!(poll_box(&mut probe, &hook).is_pending());
    drop(hook);
    assert_eq!(ctx.next_deadline_ns(), Some(10 * NS_PER_TICK));

    assert_eq!(ctx.advance_time(10 * NS_PER_TICK).fired, 1);
    assert_eq!(
      ctx.next_deadline_ns(),
      None,
      "the victim must be unlinked by the waker drop"
    );
    assert!(poll_box(&mut probe, Waker::noop()).is_ready());
  }

  {
    let ctx = CoreContext::with_now_ns(0);
    let _guard = ctx.enter();
    let mut victim = Box::new(sleep(Duration::from_millis(100)));
    assert!(poll_box(&mut victim, Waker::noop()).is_pending());
    let victim_raw = Box::into_raw(victim);

    let mut probe = Box::new(sleep(Duration::from_millis(10)));
    let hook = hook_waker(victim_raw);
    assert!(poll_box(&mut probe, &hook).is_pending());
    drop(hook);
    drop(probe);
    assert_eq!(ctx.next_deadline_ns(), None);
  }

  {
    let ctx = CoreContext::with_now_ns(0);
    let mut probe = Box::new(sleep(Duration::from_millis(10)));
    {
      let _guard = ctx.enter();
      let mut victim = Box::new(sleep(Duration::from_millis(100)));
      assert!(poll_box(&mut victim, Waker::noop()).is_pending());
      let victim_raw = Box::into_raw(victim);
      let hook = hook_waker(victim_raw);
      assert!(poll_box(&mut probe, &hook).is_pending());
      drop(hook);
    }
    drop(ctx);
    assert!(!probe.node().is_some_and(TimerNode::is_armed));
    drop(probe);
  }
}

#[test]
fn forgotten_guard_context_drop_miri() {
  let ctx = CoreContext::with_now_ns(0);
  forget(ctx.enter());
  let _join = spawn_local(async {});
  let mut sleep_box = Box::new(sleep(Duration::from_millis(10)));
  assert!(poll_box(&mut sleep_box, Waker::noop()).is_pending());
  let _id = ctx.register_reclaim(Rc::new(CountHook {
    cnt: Rc::new(Cell::new(0)),
  }));

  drop(ctx);
  assert_eq!(
    try_spawn_local(async {}).err(),
    Some(ExecError::NoExecutor),
    "a forgotten guard must not keep a dying context entered",
  );
  assert!(!sleep_box.node().is_some_and(TimerNode::is_armed));
  drop(sleep_box);
}

thread_local! {
  static EARLY_CTX: RefCell<Option<CoreContext>> = const { RefCell::new(None) };
  static CTX_SLOT: RefCell<Option<CoreContext>> = const { RefCell::new(None) };
  static SLEEP_SLOT: RefCell<Option<Box<Sleep>>> = const { RefCell::new(None) };
}

fn tls_exit_with_early_ctx() {
  EARLY_CTX.with(|cell| {
    *cell.borrow_mut() = Some(CoreContext::with_now_ns(0));
  });
  EARLY_CTX.with(|cell| {
    let cell = cell.borrow();
    let ctx = cell.as_ref().expect("early context");
    let _guard = ctx.enter();
    let _join = spawn_local(async {
      sleep(Duration::from_millis(10)).await;
    });
    assert_eq!(ctx.drive_budget(1).polled, 1);
    assert!(
      ctx.next_deadline_ns().is_some(),
      "the task must stay suspended with its sleep armed"
    );
  });
}

fn arm_tls_sleep() {
  CTX_SLOT.with(|slot| {
    let cell = slot.borrow();
    let ctx = cell.as_ref().expect("context");
    let _guard = ctx.enter();
    SLEEP_SLOT.with(|slot| {
      *slot.borrow_mut() = Some(Box::new(sleep(Duration::from_millis(10))));
    });
    SLEEP_SLOT.with(|slot| {
      let mut slot = slot.borrow_mut();
      let sleep_box = slot.as_mut().expect("sleep");
      assert!(poll_box(sleep_box, Waker::noop()).is_pending());
    });
    assert!(
      ctx.next_deadline_ns().is_some(),
      "the standalone sleep must arm"
    );
  });
}

fn tls_exit_sleep_before_ctx() {
  SLEEP_SLOT.with(|slot| assert!(slot.borrow().is_none()));
  CTX_SLOT.with(|slot| assert!(slot.borrow().is_none()));
  CTX_SLOT.with(|slot| {
    *slot.borrow_mut() = Some(CoreContext::with_now_ns(0));
  });
  arm_tls_sleep();
}

fn tls_exit_sleep_after_ctx() {
  CTX_SLOT.with(|slot| assert!(slot.borrow().is_none()));
  SLEEP_SLOT.with(|slot| assert!(slot.borrow().is_none()));
  CTX_SLOT.with(|slot| {
    *slot.borrow_mut() = Some(CoreContext::with_now_ns(0));
  });
  arm_tls_sleep();
}

#[test]
fn tls_exit_task_and_standalone_sleep_miri() {
  thread::spawn(tls_exit_with_early_ctx).join().unwrap();
  thread::spawn(tls_exit_sleep_before_ctx).join().unwrap();
  thread::spawn(tls_exit_sleep_after_ctx).join().unwrap();
}
