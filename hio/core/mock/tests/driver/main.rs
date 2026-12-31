//! Mock driver tests share one deterministic poll/tick loop.
use core::{
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};

use hio_mock::MockDriver;

mod chaos;
mod common;
mod ext_chaos;
mod ext_domain_chaos;
mod fs_contract;
mod fs_open;
mod signal;
mod sock_lifecycle;
mod stream_pool;
mod topo_wake;
mod udp_dgram;

fn poll_once<F: Future>(fut: Pin<&mut F>) -> Poll<F::Output> {
  fut.poll(&mut Context::from_waker(Waker::noop()))
}

fn block_on<F: Future>(driver: &MockDriver, fut: F) -> F::Output {
  let mut fut = pin!(fut);
  loop {
    if let Poll::Ready(out) = poll_once(fut.as_mut()) {
      return out;
    }
    driver.tick();
  }
}
