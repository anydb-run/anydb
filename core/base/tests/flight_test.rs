//! Single-flight leader and follower handoff.

use anydb_base::SingleFlight;

#[test]
fn one_leader_per_key_and_drop_releases_followers() {
  let flight = SingleFlight::new();
  let key = String::from("tenant");
  let lead = flight.enter(key.clone()).expect("first caller leads");
  assert!(flight.is_leader(&key));
  assert!(flight.enter(key.clone()).is_none());

  // Another key stays independent.
  let other = flight
    .enter(String::from("other"))
    .expect("other key leads");
  assert!(flight.is_leader(&key));
  assert!(flight.is_leader(&String::from("other")));

  drop(lead);
  assert!(!flight.is_leader(&key));
  assert!(flight.enter(key.clone()).is_some());
  drop(other);
}
