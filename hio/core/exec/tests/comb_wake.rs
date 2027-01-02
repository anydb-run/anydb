//! Concurrent coalescing wake stress tests for `SlotWake::clear_queued` (`UR6_01`).
#![expect(
  clippy::disallowed_types,
  reason = "cross-thread coalescing Waker stress test requires Arc and AtomicBool"
)]
#![expect(
  clippy::disallowed_methods,
  reason = "cross-thread coalescing Waker stress test requires std::thread::spawn"
)]

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  cell::Cell,
  pin::pin,
  rc::Rc,
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
  task::Wake,
  thread::{self, Thread},
  time::{Duration, Instant},
};

use hio_exec::{
  join_all, join_wave, maybe_yield, need_preempt, noop_waker, preempt_slice_ns,
  set_preempt_slice_ns, try_join_all, yield_now,
};

struct ParkState {
  thread: Thread,
  notified: AtomicBool,
}

impl Wake for ParkState {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.notified.store(true, Ordering::Release);
    self.thread.unpark();
  }
}

fn block_with_deadline<F: Future>(fut: F, label: &str) -> F::Output {
  let state = Arc::new(ParkState {
    thread: thread::current(),
    notified: AtomicBool::new(false),
  });
  let waker = Waker::from(Arc::clone(&state));
  let mut cx = Context::from_waker(&waker);
  let mut fut = pin!(fut);
  let deadline = Instant::now() + Duration::from_secs(10);
  loop {
    state.notified.store(false, Ordering::Release);
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    while !state.notified.load(Ordering::Acquire) {
      let rem = deadline.saturating_duration_since(Instant::now());
      assert!(
        !rem.is_zero(),
        "{label}: timed out waiting for coalesced cross-thread wake"
      );
      thread::park_timeout(rem.min(Duration::from_millis(50)));
    }
  }
}

struct CoalescingWakeFut<T> {
  val: Option<T>,
  ready: Arc<AtomicBool>,
  started: bool,
  handle: Option<thread::JoinHandle<()>>,
}

impl<T> CoalescingWakeFut<T> {
  fn new(val: T) -> Self {
    Self {
      val: Some(val),
      ready: Arc::new(AtomicBool::new(false)),
      started: false,
      handle: None,
    }
  }
}

impl<T: Unpin> Future for CoalescingWakeFut<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
    let this = self.get_mut();
    if this.ready.load(Ordering::Acquire)
      && let Some(val) = this.val.take()
    {
      if let Some(h) = this.handle.take() {
        assert!(h.join().is_ok());
      }
      return Poll::Ready(val);
    }
    if !this.started {
      this.started = true;
      let w = cx.waker().clone();
      let ready = Arc::clone(&this.ready);
      this.handle = Some(thread::spawn(move || {
        // Hammer `wake_by_ref` while the executor drains `pop_ready`/`clear_queued`,
        // then publish `ready` right before the final `wake()` so any missing
        // `AcqRel` edge in `clear_queued` would drop the final signal.
        for step in 0..64_u32 {
          w.wake_by_ref();
          if step % 8 == 0 {
            thread::yield_now();
          }
        }
        ready.store(true, Ordering::Release);
        w.wake();
      }));
    }
    Poll::Pending
  }
}

impl<T> Drop for CoalescingWakeFut<T> {
  fn drop(&mut self) {
    if let Some(h) = self.handle.take() {
      assert!(h.join().is_ok());
    }
  }
}

#[test]
fn ur6_01_clear_queued_acqrel_coalescing_wake_stress() {
  const ROUNDS: usize = 40;
  const SLOTS: usize = 16;

  for round in 0..ROUNDS {
    let expected: Vec<usize> = (0..SLOTS).map(|i| round * SLOTS + i).collect();

    let all_futs = expected.iter().copied().map(CoalescingWakeFut::new);
    assert_eq!(
      block_with_deadline(join_all(all_futs), "join_all"),
      expected
    );

    let wave_futs = expected.iter().copied().map(CoalescingWakeFut::new);
    assert_eq!(
      block_with_deadline(join_wave(wave_futs, 4), "join_wave"),
      expected
    );

    let try_futs = expected
      .iter()
      .copied()
      .map(|v| CoalescingWakeFut::new(Ok::<usize, ()>(v)));
    assert_eq!(
      block_with_deadline(try_join_all(try_futs), "try_join_all"),
      Ok(expected)
    );
  }
}

#[test]
fn yield_now_inside_join_all_interleaves_siblings() {
  let flag = Rc::new(Cell::new(false));
  let flag_wait = Rc::clone(&flag);
  let flag_flip = Rc::clone(&flag);
  let waiter = async move {
    let mut yields = 0_usize;
    while !flag_wait.get() {
      yields += 1;
      assert!(
        yields < 16,
        "yield_now inside join_all spun without yielding"
      );
      yield_now().await;
    }
    yields
  };
  let flipper = async move {
    yield_now().await;
    flag_flip.set(true);
    0_usize
  };
  type BoxFut = Pin<Box<dyn Future<Output = usize>>>;
  let futs: [BoxFut; 2] = [Box::pin(waiter), Box::pin(flipper)];
  let out = block_with_deadline(join_all(futs), "yield_now_join_all");
  // Waiter polls once (false), yields; flipper polls once, yields;
  // waiter polls (false), yields; flipper sets flag true; waiter sees true.
  assert_eq!(out, vec![2, 0]);
  assert!(flag.get());
}

struct SliceGuard(u64);

impl Drop for SliceGuard {
  fn drop(&mut self) {
    set_preempt_slice_ns(self.0);
  }
}

struct FlagWake(AtomicBool);

impl Wake for FlagWake {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.store(true, Ordering::Release);
  }
}

#[test]
fn maybe_yield_inside_join_all_interleaves_siblings() {
  let _guard = SliceGuard(preempt_slice_ns());
  set_preempt_slice_ns(0);

  let flag = Rc::new(Cell::new(false));
  let flag_wait = Rc::clone(&flag);
  let flag_flip = Rc::clone(&flag);
  let waiter = async move {
    let mut yields = 0_usize;
    while !flag_wait.get() {
      yields += 1;
      assert!(
        yields < 16,
        "maybe_yield inside join_all spun without yielding"
      );
      maybe_yield().await;
    }
    yields
  };
  let flipper = async move {
    maybe_yield().await;
    flag_flip.set(true);
    0_usize
  };
  type BoxFut = Pin<Box<dyn Future<Output = usize>>>;
  let futs: [BoxFut; 2] = [Box::pin(waiter), Box::pin(flipper)];
  let out = block_with_deadline(join_all(futs), "maybe_yield_join_all");
  // Waiter polls once (false), yields; flipper polls once, yields;
  // waiter polls (false), yields; flipper sets flag true; waiter sees true.
  assert_eq!(out, vec![2, 0]);
  assert!(flag.get());
}

#[test]
fn maybe_yield_custom_non_noop_waker_yields_once() {
  let _guard = SliceGuard(preempt_slice_ns());
  set_preempt_slice_ns(0);

  let mut fut = pin!(maybe_yield());
  let mut noop_cx = Context::from_waker(noop_waker());
  assert_eq!(fut.as_mut().poll(&mut noop_cx), Poll::Ready(()));
  assert!(
    need_preempt(),
    "polling maybe_yield with Waker::noop() must not consume preemption state"
  );

  let woke = Arc::new(FlagWake(AtomicBool::new(false)));
  let waker = Waker::from(Arc::clone(&woke));
  let mut cx = Context::from_waker(&waker);
  let mut fut = pin!(maybe_yield());
  assert_eq!(fut.as_mut().poll(&mut cx), Poll::Pending);
  assert!(
    woke.0.load(Ordering::Acquire),
    "maybe_yield must wake a custom non-noop waker when yielding"
  );
  assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(()));
}

#[test]
fn null_data_real_waker_is_not_treated_as_noop() {
  use core::{
    ptr,
    task::{RawWaker, RawWakerVTable},
  };

  static WOKE: AtomicBool = AtomicBool::new(false);

  unsafe fn clone_raw(data: *const ()) -> RawWaker {
    RawWaker::new(data, &VTABLE)
  }
  unsafe fn wake_raw(_data: *const ()) {
    WOKE.store(true, Ordering::Release);
  }
  unsafe fn drop_raw(_data: *const ()) {}

  static VTABLE: RawWakerVTable = RawWakerVTable::new(clone_raw, wake_raw, wake_raw, drop_raw);

  // SAFETY: `VTABLE` functions handle the null data pointer without dereferencing it.
  let real_null_waker = unsafe { Waker::from_raw(RawWaker::new(ptr::null(), &VTABLE)) };
  let mut cx = Context::from_waker(&real_null_waker);

  // 1. `yield_now` must yield `Pending` and wake the custom null-data waker.
  WOKE.store(false, Ordering::Release);
  let mut y = pin!(yield_now());
  assert_eq!(y.as_mut().poll(&mut cx), Poll::Pending);
  assert!(WOKE.load(Ordering::Acquire));
  assert_eq!(y.as_mut().poll(&mut cx), Poll::Ready(()));

  // 2. `maybe_yield` must yield `Pending` when the slice expired.
  let _guard = SliceGuard(preempt_slice_ns());
  set_preempt_slice_ns(0);
  WOKE.store(false, Ordering::Release);
  let mut my = pin!(maybe_yield());
  assert_eq!(my.as_mut().poll(&mut cx), Poll::Pending);
  assert!(WOKE.load(Ordering::Acquire));
  assert_eq!(my.as_mut().poll(&mut cx), Poll::Ready(()));

  // 3. `join_all` must not spuriously re-poll unwoken pending slots when no slot woke.
  let poll_cnt = Rc::new(Cell::new(0_usize));
  struct CountPendingFut(Rc<Cell<usize>>);
  impl Future for CountPendingFut {
    type Output = ();
    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
      self.0.set(self.0.get() + 1);
      Poll::Pending
    }
  }
  let mut joined = pin!(join_all([
    CountPendingFut(Rc::clone(&poll_cnt)),
    CountPendingFut(Rc::clone(&poll_cnt)),
  ]));
  assert_eq!(joined.as_mut().poll(&mut cx), Poll::Pending);
  assert_eq!(poll_cnt.get(), 2);
  // Second poll with no slot woken: `is_noop_waker` must be false so slots are not re-polled.
  assert_eq!(joined.as_mut().poll(&mut cx), Poll::Pending);
  assert_eq!(poll_cnt.get(), 2);
}
