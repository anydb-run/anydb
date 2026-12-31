//! Deterministic test wall clock implementing [`hlc_clock::WallClock`] (`RL1_06`).

use core::cell::Cell;

use hlc_clock::WallClock;

/// Deterministic wall clock for unit and simulation tests.
#[derive(Debug)]
pub struct MockWallClock {
  now_ms: Cell<u64>,
}

impl MockWallClock {
  /// Creates a mock clock initialized to `init_ms`.
  #[inline]
  pub const fn new(init_ms: u64) -> Self {
    Self {
      now_ms: Cell::new(init_ms),
    }
  }

  /// Overwrites the current wall-clock reading.
  #[inline]
  pub fn set_ms(&self, ms: u64) {
    self.now_ms.set(ms);
  }

  /// Moves the wall clock forward by `delta_ms` (saturating).
  #[inline]
  pub fn advance_ms(&self, delta_ms: u64) {
    self.now_ms.set(self.now_ms.get().saturating_add(delta_ms));
  }

  /// Moves the wall clock backward by `delta_ms` (saturating at 0).
  #[inline]
  pub fn rewind_ms(&self, delta_ms: u64) {
    self.now_ms.set(self.now_ms.get().saturating_sub(delta_ms));
  }
}

impl WallClock for MockWallClock {
  #[inline]
  fn now_ms(&self) -> u64 {
    self.now_ms.get()
  }
}
