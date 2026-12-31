//! `MultiWait` behavioral contract tests: re-entrant waker drop and multi-selector wake preservation.

use core::{
  pin::pin,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  task::{Context, Poll, Waker},
};
use std::{sync::Arc, task::Wake};

use hio_chan::{
  Select, SelectMode, mpmc,
  wait::{MultiWait, WaitReg},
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

struct ReentrantProbe {
  mw: Arc<MultiWait>,
  woken: AtomicBool,
}

impl Wake for ReentrantProbe {
  fn wake(self: Arc<Self>) {
    self.woken.store(true, Ordering::Release);
  }
}

impl Drop for ReentrantProbe {
  fn drop(&mut self) {
    // Re-entering `MultiWait::wake_one` inside `Waker::drop` would deadlock if
    // the replaced handle were dropped while `MultiWait`'s mutex was held.
    let _ = self.mw.wake_one();
  }
}

fn reentrant_waker(mw: Arc<MultiWait>) -> Waker {
  Waker::from(Arc::new(ReentrantProbe {
    mw,
    woken: AtomicBool::new(false),
  }))
}

#[test]
fn replacing_async_wakers_drops_old_handles_outside_the_lock() {
  for use_edge in [false, true] {
    let mw = Arc::new(MultiWait::new());
    let node = MultiWait::new_async_node();
    let a = reentrant_waker(Arc::clone(&mw));
    // SAFETY: `node` stays pinned on this stack for the whole test.
    unsafe {
      if use_edge {
        assert!(mw.reg_async_edge(&node, &a));
        assert!(mw.reg_async_edge(&node, Waker::noop()));
      } else {
        assert!(mw.reg_async(&node, &a));
        assert!(mw.reg_async(&node, Waker::noop()));
      }
      let _ = mw.cancel_async(&node);
    }
  }
}

#[test]
fn multi_selector_arm_window_preserves_wake() {
  let (tx, rx) = mpmc::bounded_block::<u64>(4);
  let mut sel1 = Select::new(SelectMode::Rr);
  let mut sel2 = Select::new(SelectMode::Rr);
  sel1.add(&rx).expect("add sel1");
  sel2.add(&rx).expect("add sel2");

  let w1 = Arc::new(CountWaker(AtomicUsize::new(0)));
  let w2 = Arc::new(CountWaker(AtomicUsize::new(0)));
  let wk1 = Waker::from(Arc::clone(&w1));
  let wk2 = Waker::from(Arc::clone(&w2));
  let mut cx1 = Context::from_waker(&wk1);
  let mut cx2 = Context::from_waker(&wk2);

  {
    let mut fut1 = pin!(sel1.select_async());
    let mut fut2 = pin!(sel2.select_async());
    assert!(fut1.as_mut().poll(&mut cx1).is_pending());
    assert!(fut2.as_mut().poll(&mut cx2).is_pending());

    tx.try_send(11).expect("send 11");
    assert_eq!(w1.0.load(Ordering::Relaxed), 1);
    assert_eq!(w2.0.load(Ordering::Relaxed), 1);

    match fut1.as_mut().poll(&mut cx1) {
      Poll::Ready(Ok(tok)) => assert_eq!(tok.recv(&rx), 11),
      other => panic!("sel1 missed wake: {}", other.is_ready()),
    }
  }

  // Disarming `sel1` must not break later wakes on `sel2`.
  drop(sel1);
  let mut fut2_again = pin!(sel2.select_async());
  assert!(fut2_again.as_mut().poll(&mut cx2).is_pending());
  tx.try_send(22).expect("send 22");
  assert_eq!(w2.0.load(Ordering::Relaxed), 2);
  match fut2_again.as_mut().poll(&mut cx2) {
    Poll::Ready(Ok(tok)) => assert_eq!(tok.recv(&rx), 22),
    other => panic!("sel2 missed wake after sel1 drop: {}", other.is_ready()),
  }
}
