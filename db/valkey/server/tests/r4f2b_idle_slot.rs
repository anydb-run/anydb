//! Idle slot layout and the malformed-CIDR defensive fallback.

use core::mem::size_of;

use anydb_valkey_server::{HostMatcher, ValkeyIdle};

/// The driver parks one idle socket per `IdleParkReq`, so the slot size stays
/// inside the idle overlay budget; the crate also carries the same bound as a
/// compile-time assertion.
#[test]
fn idle_slot_stays_inside_the_driver_budget() {
  const _: () = assert!(size_of::<ValkeyIdle>() <= 112);
  assert!(size_of::<ValkeyIdle>() <= 112);
}

/// A malformed CIDR that slipped past clause validation degrades to a matcher
/// that matches no host, never to a wildcard.
#[test]
fn malformed_cidr_falls_back_to_never() {
  let never = HostMatcher::new("10.0.0.0/999");
  assert!(!never.matches("10.0.0.1"));
  assert!(!never.matches("255.255.255.255"));
  assert!(!never.matches("10.0.0.0/999"));

  // A well-formed network keeps matching, so the fallback never widens.
  let cidr = HostMatcher::new("10.0.0.0/8");
  assert!(cidr.matches("10.1.2.3"));
  assert!(!cidr.matches("11.0.0.1"));
}

/// The same fallback covers the clause-free IP literal and glob shapes.
#[test]
fn host_literal_and_glob_still_match() {
  let literal = HostMatcher::new("10.0.0.1");
  assert!(literal.matches("10.0.0.1"));
  assert!(!literal.matches("10.0.0.2"));

  let glob = HostMatcher::new("*.acme.example");
  assert!(glob.matches("host.acme.example"));
  assert!(!glob.matches("host.globex.example"));
}
