//! Socket helpers shared by the network backends: zero-input hardening.

use hio_trait::gso_window;

#[test]
fn gso_window_zero_segment_or_cap_yields_zero() {
  assert_eq!(gso_window(0, 65_507, 64), 0);
  assert_eq!(gso_window(1200, 65_507, 0), 0);
  assert_eq!(gso_window(0, 0, 0), 0);
}

#[test]
fn gso_window_clamps_the_segment_count() {
  // One segment at least, `seg_cap` at most; a payload budget below one
  // segment still degrades to a single plain datagram.
  assert_eq!(gso_window(1200, 0, 64), 1200);
  assert_eq!(gso_window(1000, 65_507, 4), 4000);
  assert_eq!(gso_window(1000, 65_507, 1000), 65_000);
}
