//! Regression coverage for the shared inline wake slot in HG1_34.

use core::{
  future::Future,
  pin::pin,
  sync::atomic::{AtomicUsize, Ordering},
  task::{Context, Poll, Waker},
};
use std::{sync::Arc, task::Wake};

use hio_mesh::inbox_channel;

/// Waker that counts how many times a producer woke it.
struct CountWake(AtomicUsize);

impl Wake for CountWake {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::AcqRel);
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::AcqRel);
  }
}

#[test]
fn inbox_recv_rearms_the_shared_wake_slot_after_every_wake() {
  let (tx, mut rx) = inbox_channel::<u32>();
  let state = Arc::new(CountWake(AtomicUsize::new(0)));
  let waker = Waker::from(Arc::clone(&state));
  let mut cx = Context::from_waker(&waker);

  for round in 0..8_u32 {
    let mut fut = pin!(rx.recv());
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    let before = state.0.load(Ordering::Acquire);
    tx.send(round).expect("inbox send");
    assert_eq!(
      state.0.load(Ordering::Acquire),
      before + 1,
      "round {round} must wake exactly once"
    );
    assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(Some(round)));
  }
  assert_eq!(state.0.load(Ordering::Acquire), 8);

  // Dropping the sender notifies the armed consumer through the same slot.
  let mut fut = pin!(rx.recv());
  assert!(fut.as_mut().poll(&mut cx).is_pending());
  let before = state.0.load(Ordering::Acquire);
  drop(tx);
  assert_eq!(state.0.load(Ordering::Acquire), before + 1);
  assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(None));
}
