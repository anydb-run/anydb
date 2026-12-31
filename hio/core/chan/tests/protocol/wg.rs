//! Tests for packed Futex + async `WaitGroup`, `WaitGuard`, and `InlineWaitGroup`.

#![expect(
  clippy::disallowed_methods,
  reason = "the tests drive real producer, consumer and parker threads across cores"
)]
use core::{
  future::Future,
  pin::pin,
  ptr,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  time::Duration,
};
use std::{
  panic::{AssertUnwindSafe, catch_unwind},
  sync::{Arc, mpsc},
  task::{Context, RawWaker, RawWakerVTable, Waker},
  thread,
};

use hio_chan::{InlineWaitGroup, WaitGroup};

use crate::support::{ThreadWake, block_on};

#[test]
fn inline_and_dynamic_threshold_wait_group_hybrid() {
  let iwg = Arc::new(InlineWaitGroup::<1>::new());
  iwg.add(3);
  assert_eq!(iwg.cnt(), 3);
  assert!(!iwg.wait_timeout(Duration::from_millis(2)));

  let iwg_w = Arc::clone(&iwg);
  let th = thread::spawn(move || {
    iwg_w.done();
    iwg_w.done();
  });
  // `THRESHOLD = 1`: unblocks once active count drops from 3 -> 1.
  iwg.wait();
  assert_eq!(iwg.cnt(), 1);
  th.join().expect("inline wg");

  // Dynamic WaitGroup with shared data + Clone WaitGuard + threshold raise + async wait.
  let wg = WaitGroup::with_data(AtomicUsize::new(0));
  let g1 = wg.guard();
  let g2 = g1.clone();
  assert_eq!(wg.cnt(), 2);

  let wg_a = wg.clone();
  let h_async = thread::spawn(move || {
    block_on(wg_a.wait_async());
    wg_a.data().load(Ordering::Acquire)
  });

  g1.fetch_add(10, Ordering::AcqRel);
  drop(g1);
  g2.fetch_add(20, Ordering::AcqRel);
  drop(g2);
  assert_eq!(h_async.join().expect("async wg"), 30);

  // Dynamic `set_threshold` wakes parked waiter cleanly.
  let wg2 = WaitGroup::with_threshold((), 0);
  let _hold1 = wg2.guard();
  let _hold2 = wg2.guard();
  let wg2_w = wg2.clone();
  let h_block = thread::spawn(move || {
    wg2_w.wait();
  });
  wg2.set_threshold(2);
  h_block.join().expect("dynamic threshold wake");
}

/// A timed-out blocking waiter must not clear the shared futex bit: the peer
/// still parked on the same group has to be woken by the later decrement.
#[test]
fn inline_timeout_waiter_leaves_shared_futex_bit_for_peer() {
  let wg = Arc::new(InlineWaitGroup::<0>::new());
  wg.add(2);
  let short = {
    let wg = Arc::clone(&wg);
    thread::spawn(move || wg.wait_timeout(Duration::from_millis(5)))
  };
  let woken = Arc::new(AtomicBool::new(false));
  let long = {
    let wg = Arc::clone(&wg);
    let woken = Arc::clone(&woken);
    thread::spawn(move || {
      assert!(wg.wait_timeout(Duration::from_secs(5)), "peer must wake");
      woken.store(true, Ordering::Release);
    })
  };
  assert!(!short.join().expect("short waiter timed out"));
  wg.done_many(2);
  long.join().expect("long waiter");
  assert!(woken.load(Ordering::Acquire));
}

/// A peer that reaches readiness after its own registration must wake every
/// other queued async waiter instead of dropping their wakers.
#[test]
fn async_waiters_recheck_wakes_all_queued_tasks() {
  let round_cnt = if cfg!(miri) { 4 } else { 100 };
  for _ in 0..round_cnt {
    let wg = WaitGroup::new();
    let hold = wg.guard();
    let waiter_li: Vec<_> = (0..4)
      .map(|_| {
        let wg = wg.clone();
        thread::spawn(move || block_on(wg.wait_async()))
      })
      .collect();
    // Let the tasks register and park before the count drops.
    thread::sleep(Duration::from_millis(1));
    drop(hold);
    for h in waiter_li {
      h.join().expect("async waiter wakes");
    }
  }
}

/// Dropping a suspended async wait must unlink its waker; a fresh wait still
/// completes after the guard drops.
#[test]
fn cancelled_async_wait_is_unlinked() {
  let wg = WaitGroup::new();
  let hold = wg.guard();
  {
    let wg_same = wg.clone();
    let fut = wg_same.wait_async();
    let state = ThreadWake::current();
    let waker = Waker::from(state);
    let mut cx = Context::from_waker(&waker);
    let mut pinned = pin!(fut);
    assert!(
      pinned.as_mut().poll(&mut cx).is_pending(),
      "guard still held"
    );
    // `pinned` and its wait future drop here, unlinking the stale waker.
  }
  drop(hold);
  block_on(wg.clone().wait_async());
}

/// The last `WaitGuard` may drop on one thread while the sole `WaitGroup`
/// owner wakes on another. The wake path still drains the waiter list and
/// recycles its buffer after waking a parked futex waiter, so it must keep a
/// reference alive until it finishes instead of trusting the owner count.
#[test]
fn last_guard_drop_races_owner_wake() {
  let round_cnt = if cfg!(miri) { 2 } else { 200 };
  for _ in 0..round_cnt {
    let wg = WaitGroup::new();
    let (tx, rx) = mpsc::channel();
    let owner = thread::spawn(move || {
      // Grow the reusable wake buffer with one complete async wait cycle.
      {
        let hold = wg.guard();
        let state = ThreadWake::current();
        let waker = Waker::from(Arc::clone(&state));
        let mut cx = Context::from_waker(&waker);
        let mut fut = pin!(wg.wait_async());
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        drop(hold);
        assert!(fut.as_mut().poll(&mut cx).is_ready());
      }
      // Leave a stale async bit behind with an empty, already recycled buffer.
      let hold = wg.guard();
      {
        let state = ThreadWake::current();
        let waker = Waker::from(state);
        let mut cx = Context::from_waker(&waker);
        let mut fut = pin!(wg.wait_async());
        assert!(fut.as_mut().poll(&mut cx).is_pending());
      }
      tx.send(hold)
        .expect("hand the last guard to the racing thread");
      assert!(wg.wait_timeout(Duration::from_secs(5)));
    });
    let guard = rx.recv().expect("receive the last guard");
    thread::sleep(Duration::from_millis(1));
    drop(guard);
    owner.join().expect("owner wakes");
  }
}

#[test]
#[should_panic(expected = "overflows the packed word")]
fn inline_add_above_packed_capacity_panics() {
  InlineWaitGroup::<0>::new().add(usize::MAX / 4);
}

/// Two in-range adds whose running total exceeds the packed-word capacity must
/// panic instead of wrapping the count into the waiter flag bits.
#[test]
fn inline_add_cumulative_overflow_panics() {
  let wg = InlineWaitGroup::<0>::new();
  wg.add(usize::MAX >> 3);
  catch_unwind(AssertUnwindSafe(|| wg.add(1))).expect_err("cumulative overflow must panic");
}

/// An unmatched `done` must panic instead of wrapping the count to a huge value
/// that never wakes the registered waiters.
#[test]
#[should_panic(expected = "count underflow")]
fn inline_done_without_add_panics() {
  InlineWaitGroup::<0>::new().done();
}

static CLONE_CNT: AtomicUsize = AtomicUsize::new(0);
static DROP_CNT: AtomicUsize = AtomicUsize::new(0);

fn probe_raw() -> RawWaker {
  RawWaker::new(ptr::null(), &PROBE_VTABLE)
}

static PROBE_VTABLE: RawWakerVTable = RawWakerVTable::new(
  |_| {
    CLONE_CNT.fetch_add(1, Ordering::Relaxed);
    probe_raw()
  },
  |_| {},
  |_| {},
  |_| {
    DROP_CNT.fetch_add(1, Ordering::Relaxed);
  },
);

#[test]
fn repoll_of_a_registered_waiter_does_not_clone_the_waker() {
  let wg = InlineWaitGroup::<0>::new();
  wg.add(1);
  // SAFETY: the vtable above only touches the two counters and never dereferences `data`.
  let waker = unsafe { Waker::from_raw(probe_raw()) };
  let mut cx = Context::from_waker(&waker);
  {
    let mut fut = pin!(wg.wait_async());
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    assert_eq!(
      CLONE_CNT.load(Ordering::Relaxed),
      1,
      "a repoll cloned the waker again"
    );
    assert_eq!(
      DROP_CNT.load(Ordering::Relaxed),
      0,
      "a repoll dropped the replaced handle inside the list lock"
    );
  }
  assert_eq!(
    DROP_CNT.load(Ordering::Relaxed),
    1,
    "dropping the waiter releases exactly the one handle it registered"
  );
  wg.done();
}
