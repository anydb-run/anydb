//! Usage publishable-hour grace regression migrated from inline module.

use anydb_usage::{HOUR_MS, SETTLE_GRACE_MS, settleable_hour_from_ms};

#[test]
fn settleable_hour_waits_for_post_hour_grace() {
  let hour = 1_000_u64;
  let boundary_ms = hour * HOUR_MS;
  // The just-finished hour stays unsealed during the grace window.
  assert_eq!(
    settleable_hour_from_ms(boundary_ms, SETTLE_GRACE_MS),
    hour - 1
  );
  assert_eq!(
    settleable_hour_from_ms(boundary_ms + SETTLE_GRACE_MS - 1, SETTLE_GRACE_MS),
    hour - 1
  );
  // Once the grace window elapses the finished hour becomes sealable.
  assert_eq!(
    settleable_hour_from_ms(boundary_ms + SETTLE_GRACE_MS, SETTLE_GRACE_MS),
    hour
  );
  // The current hour never becomes sealable by advancing inside itself.
  assert_eq!(
    settleable_hour_from_ms(boundary_ms + HOUR_MS - 1, SETTLE_GRACE_MS),
    hour
  );
}
