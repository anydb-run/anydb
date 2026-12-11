//! Shared fixtures and a minimal executor of the Valkey server suites.

pub mod shared;
pub mod snapshot;

use core::{
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
};

use hio::MockRuntime;

/// Drives one future on the deterministic runtime.
///
/// The runtime owns the simulated clock and driver, so a future awaiting a
/// store read or a timer makes progress instead of being repolled in a busy
/// loop with a no-op waker.
pub fn block_on<F: Future>(fut: F) -> F::Output {
  MockRuntime::new()
    .expect("deterministic runtime")
    .block_on(fut)
}

/// Drives two futures concurrently, re-polling both until each completes.
///
/// This lets a regression test interleave two server executions at their
/// await points without depending on a multi-threaded runtime.
pub async fn join2<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
  let mut a = pin!(a);
  let mut b = pin!(b);
  let mut a_out = None;
  let mut b_out = None;
  poll_fn(|cx| {
    if a_out.is_none()
      && let Poll::Ready(value) = a.as_mut().poll(cx)
    {
      a_out = Some(value);
    }
    if b_out.is_none()
      && let Poll::Ready(value) = b.as_mut().poll(cx)
    {
      b_out = Some(value);
    }
    if a_out.is_some() && b_out.is_some() {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;
  (
    a_out.expect("first future completed"),
    b_out.expect("second future completed"),
  )
}

#[test]
fn fixture_plane_build() {
  let shared = shared::SharedMockValkey::new();
  let _ = shared.cluster();
  let _ = shared.data_client("valkey");
  let _ = shared.tenant_store("valkey");
  let _ = snapshot::auth(&[]);
  let _ = snapshot::auth_with_limit(&[], 1);
  let _ = snapshot::auth_two_tenant();
  let _ = snapshot::server();
  let _ = snapshot::server_with_store();
  let (client, keyspace) = snapshot::data_backend("valkey");
  let _ = snapshot::server_data(snapshot::auth(&[]), client, keyspace);
  let _ = snapshot::seeded_auth(4, snapshot::tenant_store(), "anydb", None, 1, 0);
  let _ = snapshot::tenant_snapshot("fixture", 1, 1, "user", &[]);
}

#[test]
fn fixture_async_helpers_drive_to_completion() {
  assert_eq!(block_on(async { 7 }), 7);
  let (first, second) = block_on(join2(async { 1 }, async { 2 }));
  assert_eq!((first, second), (1, 2));
}
