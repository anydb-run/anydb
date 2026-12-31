//! Inline response write classification used by the parked fast path.

use hio_conn::{InlineAfter, InlineFlush, classify_flush, classify_handled};

#[test]
fn blocked_first_write_closes_instead_of_replaying() {
  // A handled request already ran, so a blocked first write can never replay
  // the drained bytes: it closes the parked connection like a partial write.
  assert_eq!(classify_flush(0, 8, true), InlineFlush::Blocked);
  assert_eq!(classify_flush(0, 8, false), InlineFlush::Partial);
  assert_eq!(classify_flush(3, 8, true), InlineFlush::Partial);
  assert_eq!(classify_flush(3, 8, false), InlineFlush::Partial);
  assert_eq!(classify_flush(8, 8, false), InlineFlush::Sent);
}

#[test]
fn only_a_written_response_keeps_the_parked_connection() {
  assert_eq!(classify_handled(InlineFlush::Sent), InlineAfter::Keep);
  assert_eq!(classify_handled(InlineFlush::Blocked), InlineAfter::Close);
  assert_eq!(classify_handled(InlineFlush::Partial), InlineAfter::Close);
}
