//! Single-waiter registry behavioral edge tests.

#![expect(
  clippy::disallowed_methods,
  reason = "cross-round futex interference test spawns a racing waker thread"
)]
use core::{
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{pin::pin, sync::Arc, task::Wake, thread, time::Instant};

use hio_chan::{
  Select, SelectMode, mpsc,
  wait::{SingleWait, WaitReg},
};

struct CountWaker(AtomicUsize);

impl Wake for CountWaker {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }
}

/// After an async registration is woken and cancelled, a subsequent blocking
/// registration must become visible to `has_waiter`, receive `wake_one`, and
/// report completion via `finish_blocking`.
#[test]
fn blocking_registration_works_cleanly_after_async_wake() {
  let reg = SingleWait::new();
  // SAFETY: `BlockNode` stays on this stack frame until the test returns.
  unsafe {
    assert!(reg.reg_async(&(), Waker::noop()));
    assert!(reg.has_waiter());
    assert!(reg.wake_one().is_some());
    assert!(reg.cancel_async(&()));
    assert!(!reg.has_waiter());

    SingleWait::new_block_slot();
    assert!(reg.reg_blocking(&()));
    assert!(reg.has_waiter());
    let _ = reg.wake_one();
    assert!(!reg.has_waiter());
    assert!(reg.finish_blocking(&()));
  }
}

/// A wake landing during the selector arm window must still deliver readiness
/// to `select_async` without losing the wakeup.
#[test]
fn arm_window_wake_preserves_selector_readiness() {
  let (tx, rx) = mpsc::bounded_block::<u64>(4);
  let mut sel = Select::new(SelectMode::Rr);
  let slot = sel.add(&rx).expect("add");
  let wake_cnt = Arc::new(CountWaker(AtomicUsize::new(0)));
  let waker = Waker::from(Arc::clone(&wake_cnt));
  let mut cx = Context::from_waker(&waker);

  let mut fut = pin!(sel.select_async());
  assert!(fut.as_mut().poll(&mut cx).is_pending());
  tx.try_send(42).expect("send after arm");
  assert_eq!(wake_cnt.0.load(Ordering::Relaxed), 1);

  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(Ok(tok)) => {
      assert_eq!(tok.slot_idx(), slot);
      assert_eq!(tok.recv(&rx), 42);
    }
    other => panic!("selector missed arm-window wake: {}", other.is_ready()),
  }
}

/// Rapid blocking timeout/re-park rounds racing with `wake_one` must never
/// allow a previous round's wake to corrupt or skip a later round's futex sleep.
#[test]
fn single_wait_blocking_rounds_do_not_interfere_with_futex_wake() {
  let reg = Arc::new(SingleWait::new());
  let stop = Arc::new(AtomicBool::new(false));
  let rounds = if cfg!(miri) { 30usize } else { 2_000usize };

  let reg_waker = Arc::clone(&reg);
  let stop_waker = Arc::clone(&stop);
  let waker = thread::spawn(move || {
    while !stop_waker.load(Ordering::Acquire) {
      let _ = reg_waker.wake_one();
      thread::yield_now();
    }
  });

  SingleWait::new_block_slot();
  for _ in 0..rounds {
    // SAFETY: `slot` stays pinned on this frame across register, park, and finish.
    unsafe {
      assert!(reg.reg_blocking(&()));
      reg.park_blocking(&(), Some(Duration::from_micros(50)));
      let _ = reg.finish_blocking(&());
    }
  }
  stop.store(true, Ordering::Release);
  waker.join().expect("waker");

  // No stale wake token may survive into an unwoken round after racing rounds.
  // SAFETY: `slot` stays pinned on this frame across register, park, and finish.
  unsafe {
    let before = Instant::now();
    assert!(reg.reg_blocking(&()));
    reg.park_blocking(&(), Some(Duration::from_millis(20)));
    assert!(!reg.finish_blocking(&()), "unwoken round saw stale wake");
    if !cfg!(miri) {
      assert!(
        before.elapsed() >= Duration::from_millis(12),
        "unwoken futex sleep returned prematurely: {:?}",
        before.elapsed()
      );
    }
  }

  // Verify the registry blocks until explicitly woken after entering futex sleep.
  let reg2 = Arc::clone(&reg);
  let armed = Arc::new(AtomicBool::new(false));
  let armed2 = Arc::clone(&armed);
  let waiter = thread::spawn(move || {
    SingleWait::new_block_slot();
    // SAFETY: `slot` stays pinned on this frame.
    unsafe {
      assert!(reg2.reg_blocking(&()));
      armed2.store(true, Ordering::Release);
      reg2.park_blocking(&(), Some(Duration::from_secs(5)));
      assert!(reg2.finish_blocking(&()));
    }
  });
  while !armed.load(Ordering::Acquire) {
    thread::yield_now();
  }
  if !cfg!(miri) {
    thread::sleep(Duration::from_millis(5));
  }
  assert!(
    reg.wake_one().is_some(),
    "parked blocking waiter missed wake"
  );
  waiter.join().expect("waiter");
}
