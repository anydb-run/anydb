//! Cooperative yield contract.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use hio_trait::yield_once;

#[test]
fn yield_once_completes_after_one_pending_poll() {
  let mut fut = pin!(yield_once());
  let mut cx = Context::from_waker(Waker::noop());
  assert_eq!(fut.as_mut().poll(&mut cx), Poll::Pending);
  assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(()));
}
