//! Shared fixtures and a minimal executor of the Valkey server suites.

pub mod snapshot;

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

/// Drives one future that never yields to an external reactor.
pub fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(value) = fut.as_mut().poll(&mut cx) {
      return value;
    }
  }
}

#[test]
fn fixture_plane_build() {
  let _ = snapshot::auth(&[]);
  let _ = snapshot::auth_with_limit(&[], 1);
  let _ = snapshot::auth_two_tenant();
  let _ = snapshot::tenant_snapshot("fixture", 1, 1, "user", &[]);
}
