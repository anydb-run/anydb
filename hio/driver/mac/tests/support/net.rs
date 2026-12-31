//! Poll socket futures with the same wake and wait path as the macOS loop.
#![expect(
  clippy::disallowed_types,
  reason = "a thread-safe waker must own its wake handle"
)]
use std::{
  future::Future,
  pin::pin,
  sync::Arc,
  task::{Context, Poll, Wake, Waker},
  time::{Duration, Instant},
};

use hio_mac::{MacDriver, MacWake};
use hio_trait::{IoDriver, RemoteWake};

pub(super) const TEST_TIMEOUT: Duration = Duration::from_secs(10);

struct LoopWake(MacWake);

impl Wake for LoopWake {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.wake().expect("wake the macOS loop");
  }
}

pub(super) fn waker(wake: &MacWake) -> Waker {
  Waker::from(Arc::new(LoopWake(wake.clone())))
}

pub(super) fn poll_once<F: Future>(wake: &MacWake, future: F) -> Poll<F::Output> {
  let waker = waker(wake);
  pin!(future).poll(&mut Context::from_waker(&waker))
}

pub(super) fn block_on<F: Future>(driver: &MacDriver, wake: &MacWake, future: F) -> F::Output {
  let waker = waker(wake);
  let mut cx = Context::from_waker(&waker);
  let mut future = pin!(future);
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
      return out;
    }
    let remain = deadline.saturating_duration_since(Instant::now());
    assert!(
      !remain.is_zero(),
      "a socket future exceeded the test deadline"
    );
    driver
      .submit_wait(Some(remain))
      .expect("drive the macOS loop");
  }
}
