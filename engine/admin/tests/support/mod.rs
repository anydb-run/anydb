//! Shared async `block_on` helper for R03 admin integration tests.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

pub fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
  }
}
