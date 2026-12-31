//! Absolute startup deadlines and interruptible connection backoff.

use std::time::{Duration, Instant};

use anydb_net::Shutdown;
use hio_exec::{Either, select};

/// A first mount verifies the entire device group before core zero listens.
#[cfg(feature = "role-obj")]
pub(crate) fn mount_deadline(start: Instant, raw_init: bool) -> Instant {
  let seconds = if raw_init { 15 * 60 } else { 30 };
  start + Duration::from_secs(seconds)
}

pub(super) fn attempt_timeout(deadline: Instant, now: Instant) -> Duration {
  deadline
    .saturating_duration_since(now)
    .min(Duration::from_secs(2))
}

pub(crate) async fn sleep_stop(stop: Option<&Shutdown>, dur: Duration) -> bool {
  match stop {
    Some(s) => matches!(
      select(s.wait(), hio_exec::sleep(dur)).await,
      Either::Left(())
    ),
    None => {
      hio_exec::sleep(dur).await;
      false
    }
  }
}
