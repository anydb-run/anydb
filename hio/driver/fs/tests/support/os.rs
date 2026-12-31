//! Operating-system driver fixture.

use std::{
  future::Future,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use hio_trait::IoDriver;

/// Wall-clock bound of one asynchronous operation.
const OP_TIMEOUT: Duration = Duration::from_secs(10);

/// Wait slice between two pending polls.
const WAIT_SLICE: Duration = Duration::from_millis(20);

/// Drives `fut` to completion on `driver`, parking between polls.
pub fn block_on_os<D: IoDriver, F: Future>(driver: &Rc<D>, fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  let deadline = Instant::now() + OP_TIMEOUT;
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    assert!(Instant::now() < deadline, "operation exceeded the deadline");
    driver
      .submit_wait(Some(WAIT_SLICE))
      .expect("drive the loop");
  }
}
