//! Integer exponentially weighted moving average of a live resource count.
//!
//! [`PagedSlab`](https://docs.rs/hio_slab) and the hio buffer pool both size
//! their reclaim target from the recent high-water mark of live pages or
//! blocks. They share this helper so the smoothing, the peak reset and the
//! reclaim threshold stay identical and allocation free.

/// Default slow window: one second in nanoseconds.
const DEFAULT_WINDOW_NS: u64 = 1_000_000_000;

/// Integer EWMA high-water helper with a fixed one-second slow window.
///
/// A sample taken at least `DEFAULT_WINDOW_NS` after the previous one halves the old
/// estimate, while a sample inside the window keeps three quarters of it. The
/// target adds a quarter of the smoothed peak as headroom, so a burst is served
/// from already mapped memory before a new mapping is requested.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EwmaWatermark {
  /// Smoothed live count.
  ewma: usize,
  /// Largest live count seen since the previous observation.
  peak: usize,
  /// Timestamp of the previous observation, `None` before the first one.
  ///
  /// An `Option` rather than a zero sentinel keeps a clock whose origin is
  /// `now_ns == 0` distinguishable from "never observed", so the first sample
  /// at zero still switches the next in-window sample to the slow step.
  last_ns: Option<u64>,
}

impl EwmaWatermark {
  /// Creates an empty estimate with a one-second slow window.
  #[inline]
  pub const fn new() -> Self {
    Self {
      ewma: 0,
      peak: 0,
      last_ns: None,
    }
  }

  /// Records a live count observed between ticks.
  ///
  /// Keeping the transient high-water mark means a burst that peaks and drains
  /// between two observations still raises the next target.
  #[inline]
  pub fn note(&mut self, live: usize) {
    self.peak = self.peak.max(live);
  }

  /// Folds `live` into the estimate and returns the current target.
  ///
  /// `now_ns` is a monotonic nanosecond reading; only its difference from the
  /// previous call matters, so the origin is irrelevant.
  #[inline]
  pub fn observe(&mut self, live: usize, now_ns: u64) -> usize {
    let sample = self.peak.max(live);
    self.peak = live;
    if self
      .last_ns
      .is_some_and(|last| now_ns.saturating_sub(last) >= DEFAULT_WINDOW_NS)
    {
      // Exact `(ewma + sample) / 2` without the intermediate addition that
      // could overflow near `usize::MAX`.
      self.ewma = (self.ewma >> 1) + (sample >> 1) + ((self.ewma & sample) & 1);
    } else {
      // A `u128` intermediate makes the 3/4 step exact for every input.
      self.ewma = ((self.ewma as u128 * 3 + sample as u128) / 4) as usize;
    }
    self.last_ns = Some(now_ns);
    self.target(live)
  }

  /// Target derived from the current estimate with `live` as the floor.
  #[inline]
  pub fn target(&self, live: usize) -> usize {
    self.ewma.max(live).saturating_add(self.ewma >> 2)
  }

  /// Steady-state target to which [`Self::target`] converges at constant `live`.
  ///
  /// Used by read-only `has_reclaimable()` checks so keeping an intentional
  /// 25% headroom page never leaves a 1 Hz reclaim timer running forever.
  #[inline]
  pub const fn steady_target(&self, live: usize) -> usize {
    let floor = if self.ewma < live { self.ewma } else { live };
    live.saturating_add(floor >> 2)
  }
}

impl Default for EwmaWatermark {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

// Two `usize` states plus the niche-free `Option<u64>` timestamp.
#[cfg(target_pointer_width = "64")]
crate::assert_size!(EwmaWatermark, 32);
