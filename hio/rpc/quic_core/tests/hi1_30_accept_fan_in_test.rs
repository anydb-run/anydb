use std::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use hio_quic_core::{AcceptFanIn, Error};

fn poll_once<F: Future>(fut: F) -> Option<F::Output> {
  let mut cx = Context::from_waker(Waker::noop());
  let mut fut = pin!(fut);
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(out) => Some(out),
    Poll::Pending => None,
  }
}

#[test]
fn accept_reports_fatal_error_before_draining() {
  let fan = AcceptFanIn::<u32, Error>::new(1, 4);
  fan.begin_drain();
  fan.record_fatal_err(Error::Protocol("fatal"));
  assert!(matches!(
    poll_once(fan.accept()),
    Some(Err(Error::Protocol("fatal")))
  ));
}

#[test]
fn close_now_clears_pending_accept_queue() {
  let fan = AcceptFanIn::<u32, Error>::new(1, 4);
  assert!(poll_once(fan.push_conn(1)).is_some());
  assert!(poll_once(fan.push_conn(2)).is_some());
  assert_eq!(fan.pending_accept_len(), 2);
  fan.close_now();
  assert_eq!(fan.pending_accept_len(), 0);
  assert!(matches!(
    poll_once(fan.accept()),
    Some(Err(Error::Draining))
  ));
}
