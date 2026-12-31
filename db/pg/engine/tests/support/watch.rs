use std::{error, time::Duration};

use anydb_cdc::WatchEvent;
use hio::time::sleep;

use crate::support::MockInstance;

/// Pause between empty drain rounds so the simulated clock reaches the CDC
/// poller's idle backoff.
const DRAIN_SLEEP: Duration = Duration::from_millis(10);
/// Consecutive empty rounds tolerated after the first captured batch.
const DRAIN_IDLE_ROUNDS: u32 = 8;
/// Upper bound of drain rounds, covering the 500 ms CDC backoff ceiling.
const DRAIN_MAX_ROUNDS: u32 = 64;

/// Drain each virtual worker in publication order.
pub(super) fn drain_in_order(instance: &MockInstance) -> Vec<(usize, WatchEvent)> {
  let mut out_li = Vec::new();
  for core in 1..instance.core_cnt() {
    out_li.extend(
      instance
        .drain_watch(core)
        .into_iter()
        .map(|event| (core, event)),
    );
  }
  out_li
}

pub(super) async fn drain_after_commit(
  instance: &mut MockInstance,
) -> Result<Vec<(usize, WatchEvent)>, Box<dyn error::Error>> {
  let mut out_li = Vec::new();
  let mut idle = 0_u32;
  for _ in 0..DRAIN_MAX_ROUNDS {
    instance.infra_tick().await?;
    let batch = drain_in_order(instance);
    if batch.is_empty() {
      // Let the CDC poller's idle backoff expire instead of spinning in zero
      // simulated time, which skipped delayed cross-node invalidations.
      sleep(DRAIN_SLEEP).await;
      idle = idle.saturating_add(1);
      // Before the first batch the full window must stay open so a poller
      // parked on a long backoff still delivers its ready changes.
      if !out_li.is_empty() && idle >= DRAIN_IDLE_ROUNDS {
        break;
      }
    } else {
      idle = 0;
      out_li.extend(batch);
    }
  }
  Ok(out_li)
}
