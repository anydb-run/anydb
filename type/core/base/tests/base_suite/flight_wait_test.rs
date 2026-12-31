//! Follower wakeup through the single-flight queue.

use core::task::{Context, Waker};

use hio::{MockRuntime, join};
use hio_ctrl::SingleFlight;

#[test]
fn follower_wakes_when_the_leader_drops() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(Box::pin(async {
    let flight = SingleFlight::new();
    let key = String::from("catalog");
    let lead = flight.enter(key.clone()).expect("leader");
    let ((), ()) = join(flight.wait(&key), async { drop(lead) }).await;
    assert!(!flight.is_leader(&key));
  }));
}

#[test]
fn same_key_cancellation_leaves_one_successor() {
  let flight = SingleFlight::new();
  let key = 7;
  let lead = flight.enter(key).unwrap();
  let mut cx = Context::from_waker(Waker::noop());
  let mut follower_li: Vec<_> = (0..99)
    .map(|_| {
      assert!(flight.enter(key).is_none());
      let mut wait = Box::pin(flight.wait(&key));
      assert!(wait.as_mut().poll(&mut cx).is_pending());
      wait
    })
    .collect();
  // Cancel one follower before releasing the original guard.
  drop(follower_li.pop());
  drop(lead);
  let mut successor = None;
  for mut wait in follower_li {
    assert!(wait.as_mut().poll(&mut cx).is_ready());
    if let Some(guard) = flight.enter(key) {
      assert!(successor.replace(guard).is_none());
    }
  }
  let guard = successor.expect("one successor must win");
  assert!(flight.is_leader(&key));
  drop(guard);
  assert!(!flight.is_leader(&key));
}
