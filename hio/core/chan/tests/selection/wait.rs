//! Tests for zero-heap wait registries (`SingleWait`, `MultiWait`, `DummyWait`).

#![expect(
  clippy::disallowed_methods,
  reason = "the tests drive real producer and consumer threads across cores"
)]
use core::{
  pin::pin,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  task::Waker,
  time::Duration,
};
use std::{
  sync::Arc,
  task::Wake,
  thread::{self, Thread},
};

use hio_chan::wait::{BlockNode, DummyWait, MultiWait, SingleWait, WaitNode, WaitReg};

struct FlagWake {
  hit: AtomicUsize,
  thread: Thread,
}

impl Wake for FlagWake {
  fn wake(self: Arc<Self>) {
    self.hit.fetch_add(1, Ordering::AcqRel);
    self.thread.unpark();
  }
}

#[test]
fn single_wait_blocking_async_and_close_race() {
  let reg = Arc::new(SingleWait::new());
  assert!(!reg.has_waiter());
  assert!(!reg.is_closed());

  // Async register + wake_one + cancel.
  let wake_rec = Arc::new(FlagWake {
    hit: AtomicUsize::new(0),
    thread: thread::current(),
  });
  let waker = Waker::from(Arc::clone(&wake_rec));
  // SAFETY: unit node requires no heap or pin lifetime across registration and cancel.
  assert!(unsafe { reg.reg_async(&(), &waker) });
  assert!(reg.has_waiter());
  reg.wake_one();
  assert_eq!(wake_rec.hit.load(Ordering::Acquire), 1);
  // Cancelled after wake should report woken (`true`) to allow baton-pass if needed.
  // SAFETY: matches prior `reg_async`.
  assert!(unsafe { reg.cancel_async(&()) });

  // Blocking register -> close wakes parked thread immediately.
  let reg_c = Arc::clone(&reg);
  let ready = Arc::new(AtomicBool::new(false));
  let ready_c = Arc::clone(&ready);
  let h = thread::spawn(move || {
    SingleWait::new_block_slot();
    // SAFETY: `slot` stays pinned on this frame across register, park and finish.
    unsafe {
      if reg_c.reg_blocking(&()) {
        ready_c.store(true, Ordering::Release);
        reg_c.park_blocking(&(), Some(Duration::from_millis(200)));
        let _ = reg_c.finish_blocking(&());
      }
    }
  });
  while !ready.load(Ordering::Acquire) {
    thread::yield_now();
  }
  reg.close();
  h.join().expect("single_wait close wake");
  assert!(reg.is_closed());
}

#[test]
fn multi_wait_baton_pass_cancel_and_concurrent_futex_handoff() {
  let reg = Arc::new(MultiWait::new());
  let w1 = Arc::new(FlagWake {
    hit: AtomicUsize::new(0),
    thread: thread::current(),
  });
  let w2 = Arc::new(FlagWake {
    hit: AtomicUsize::new(0),
    thread: thread::current(),
  });
  let wk1 = Waker::from(Arc::clone(&w1));
  let wk2 = Waker::from(Arc::clone(&w2));

  let n1 = pin!(WaitNode::new_async());
  let n2 = pin!(WaitNode::new_async());
  // SAFETY: `n1` and `n2` stay pinned across registration, wake, and cancel.
  unsafe {
    assert!(reg.reg_async(&n1, &wk1));
    assert!(reg.reg_async(&n2, &wk2));
  }
  // Wake FIFO front (`n1`).
  reg.wake_one();
  assert_eq!(w1.hit.load(Ordering::Acquire), 1);
  assert_eq!(w2.hit.load(Ordering::Acquire), 0);

  // If `n1` cancels after having been woken, caller baton-passes to `n2`.
  // SAFETY: `n1` stays pinned cleanly.
  if unsafe { reg.cancel_async(&n1) } {
    reg.wake_one();
  }
  assert_eq!(w2.hit.load(Ordering::Acquire), 1);
  // SAFETY: `n2` stays pinned cleanly.
  assert!(unsafe { reg.cancel_async(&n2) });

  // Concurrent futex park + timeout + wake handoff under Miri Tree Borrows.
  let rounds = if cfg!(miri) { 8usize } else { 40usize };
  for _ in 0..rounds {
    let r1 = Arc::clone(&reg);
    let r2 = Arc::clone(&reg);
    let t_wait = thread::spawn(move || {
      let node = BlockNode::new();
      // SAFETY: `node` stays pinned on this frame across park and finish.
      unsafe {
        if r1.reg_blocking(&node) {
          r1.park_blocking(&node, Some(Duration::from_millis(1)));
          if r1.finish_blocking(&node) {
            r1.wake_one();
          }
        }
      }
    });
    let t_wake = thread::spawn(move || {
      r2.wake_one();
    });
    t_wait.join().expect("wait");
    t_wake.join().expect("wake");
  }

  let dummy = DummyWait::new();
  assert!(!dummy.has_waiter());
  dummy.wake_one();
  assert!(!dummy.is_closed());
  dummy.close();
  assert!(dummy.is_closed());
}

#[test]
fn single_wait_woken_cancel_needs_no_lock_and_never_leaks_a_token() {
  // Drives the `SW_WOKEN_BIT` fast path of `SingleWait::cancel_async`: a woken
  // waiter cancels without taking the bit lock, and the next registration must
  // not inherit the consumed token. Mutations that drop the token publish, that
  // keep it across `reg_async`, or that skip the `NODE_INIT` store below change
  // one of the four assertions per round.
  let reg = SingleWait::new();
  let rec = Arc::new(FlagWake {
    hit: AtomicUsize::new(0),
    thread: thread::current(),
  });
  let waker = Waker::from(Arc::clone(&rec));

  for round in 0..4 {
    // SAFETY: `SingleWait::AsyncNode = ()` stays valid across each triple.
    unsafe {
      assert!(reg.reg_async(&(), &waker), "round {round}: register");
      assert!(reg.has_waiter(), "round {round}: registration is visible");
      reg.wake_one();
      assert_eq!(
        rec.hit.load(Ordering::Acquire),
        round + 1,
        "round {round}: the wake reached the waker"
      );
      assert!(
        !reg.has_waiter(),
        "round {round}: the wake consumed the waiter"
      );
      // Woken cancel: must report the consumed wake so the caller can pass the
      // baton, and must leave the registration reusable.
      assert!(reg.cancel_async(&()), "round {round}: woken cancel");
      // Nothing is registered any more, so a further wake must not reach the
      // waker a second time: the wake path refuses on the empty kind bits, and
      // dropping that check is what this round catches.
      reg.wake_one();
      assert_eq!(
        rec.hit.load(Ordering::Acquire),
        round + 1,
        "round {round}: no duplicate wake after a woken cancel"
      );

      // A fresh registration that was *not* woken must report `false`. The
      // token is still set from the round above, so this asserts that the
      // kind-bits check, and not a cleared token, is what guards the fast path.
      assert!(reg.reg_async(&(), &waker), "round {round}: re-register");
      assert!(!reg.cancel_async(&()), "round {round}: un-woken cancel");
      assert!(!reg.has_waiter(), "round {round}: nothing stays registered");
    }
  }

  // A close-woken registration still reports `false`: `close` takes the waker
  // without publishing the consumed-wake token, and the channel reports the
  // closed error instead of a baton pass.
  // SAFETY: unit node stays valid across this triple.
  unsafe {
    assert!(reg.reg_async(&(), &waker));
    reg.close();
    assert!(!reg.cancel_async(&()), "close-woken cancel");
  }
}
