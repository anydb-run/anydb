//! Drive cross-thread channel futures using actual wake notifications.
use core::{
  future::Future,
  pin::pin,
  sync::atomic::{AtomicBool, Ordering},
  task::{Context, Poll, Waker},
};
use std::{
  sync::Arc,
  task::Wake,
  thread::{self, Thread},
};

pub(crate) struct ThreadWake {
  thread: Thread,
  pub(crate) woken: AtomicBool,
}

impl ThreadWake {
  pub(crate) fn current() -> Arc<Self> {
    Arc::new(Self {
      thread: thread::current(),
      woken: AtomicBool::new(false),
    })
  }
}

impl Wake for ThreadWake {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.woken.store(true, Ordering::Release);
    self.thread.unpark();
  }
}

pub(crate) fn block_on<F: Future>(fut: F) -> F::Output {
  let state = ThreadWake::current();
  let waker = Waker::from(Arc::clone(&state));
  let mut cx = Context::from_waker(&waker);
  let mut fut = pin!(fut);
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    // A stale park token or a spurious wake must not trigger another poll.
    while !state.woken.swap(false, Ordering::Acquire) {
      thread::park();
    }
  }
}
