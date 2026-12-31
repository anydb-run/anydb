//! Batched-send counting: an empty queue reports zero, queued packets without
//! a destination are rejected, and the batch cap applies to every shape.

use hio_trait::{ErrorKind, batch_send_cnt};

#[test]
fn batch_send_cnt_reports_zero_only_for_an_empty_queue() {
  assert_eq!(batch_send_cnt(0, 0, 64).unwrap(), 0);
  assert_eq!(batch_send_cnt(0, 3, 64).unwrap(), 0);
}

#[test]
fn batch_send_cnt_rejects_packets_without_a_destination() {
  let err = batch_send_cnt(2, 0, 64).unwrap_err();
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
}

#[test]
fn batch_send_cnt_broadcasts_and_pairs() {
  // One address broadcasts every packet to it.
  assert_eq!(batch_send_cnt(2, 1, 64).unwrap(), 2);
  // Otherwise the tables pair one to one and the shorter table wins.
  assert_eq!(batch_send_cnt(3, 2, 64).unwrap(), 2);
}

#[test]
fn batch_send_cnt_applies_the_per_call_cap() {
  assert_eq!(batch_send_cnt(70, 70, 64).unwrap(), 64);
  assert_eq!(batch_send_cnt(70, 1, 64).unwrap(), 64);
}
