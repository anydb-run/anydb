//! Follower wakeup through the single-flight queue.

use anydb_base::SingleFlight;
use hio::{MockRuntime, join};

#[test]
fn follower_wakes_when_the_leader_drops() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let flight = SingleFlight::new();
    let key = String::from("catalog");
    let lead = flight.enter(key.clone()).expect("leader");
    let ((), ()) = join(flight.wait(&key), async { drop(lead) }).await;
    assert!(!flight.is_leader(&key));
  });
}
