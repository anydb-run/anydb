//! Test-only deterministic wall clock for `anydb_kv_rpc` integration tests (`RL1_06`).

use core::cell::Cell;

use hlc_clock::WallClock;

/// Deterministic wall clock used when `anydb_mock_kv` is not in `[dev-dependencies]`.
#[derive(Debug)]
pub struct MockWallClock {
  now_ms: Cell<u64>,
}

impl MockWallClock {
  /// Creates a mock clock initialized to `init_ms`.
  pub const fn new(init_ms: u64) -> Self {
    Self {
      now_ms: Cell::new(init_ms),
    }
  }
}

impl WallClock for MockWallClock {
  fn now_ms(&self) -> u64 {
    self.now_ms.get()
  }
}
