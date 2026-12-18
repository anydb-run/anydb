//! Inline response write classification used by the parked fast path.

use anydb_net::{InlineFlush, classify_flush};

#[test]
fn blocked_first_write_stays_replayable() {
  // A blocked first write sent nothing, so the drained request can be replayed;
  // a partial write or a hard failure must close instead.
  assert_eq!(classify_flush(0, 8, true), InlineFlush::Blocked);
  assert_eq!(classify_flush(0, 8, false), InlineFlush::Partial);
  assert_eq!(classify_flush(3, 8, true), InlineFlush::Partial);
  assert_eq!(classify_flush(3, 8, false), InlineFlush::Partial);
  assert_eq!(classify_flush(8, 8, false), InlineFlush::Sent);
}
