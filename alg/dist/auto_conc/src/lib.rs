#![cfg_attr(docsrs, feature(doc_cfg))]

//! Adaptive per-slot concurrency scheduler with demand-gated linear probing,
//! in-stream anchor backoff, congestion epoch deduplication, and TTFT gradient guard.

mod hub;
mod min_win;
mod queue;
mod slot;
mod slot_set;

use std::{num::NonZeroU16, time::Duration};

pub use hub::{Acquire, Hub, HubSnap, Lease, Outcome};
pub use queue::Prio;
pub use slot::{Phase, SlotSnap};
pub use slot_set::SlotSet;

/// Default maximum global concurrency cap (probing always starts from 1 per slot).
pub const DEFAULT_MAX: NonZeroU16 = NonZeroU16::MIN.saturating_add(4095);

/// Tuning configuration for [`Hub`].
#[derive(Debug, Clone, Copy)]
pub struct Cfg {
  /// Global upper bound on total in-flight requests across all slots.
  pub max_conc: NonZeroU16,
  /// Interval between probe window steps while saturated and healthy.
  pub probe_step: Duration,
  /// Initial cooldown base duration on congestion before exponential backoff and jitter.
  pub base_cool: Duration,
  /// Upper bound for computed cooldown durations (server `Retry-After` may still exceed if needed).
  pub max_cool: Duration,
  /// Minimum pacing interval between consecutive dispatches on the same slot.
  pub pace_gap: Duration,
}

impl Default for Cfg {
  fn default() -> Self {
    Self {
      max_conc: DEFAULT_MAX,
      probe_step: Duration::from_secs(1),
      base_cool: Duration::from_secs(1),
      max_cool: Duration::from_secs(30),
      pace_gap: Duration::from_millis(25),
    }
  }
}
