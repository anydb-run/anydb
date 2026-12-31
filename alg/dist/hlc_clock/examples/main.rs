use core::{cell::Cell, error::Error as StdError};

use hlc_clock::{DEFAULT_MAX_DRIFT_MS, HlcClock, HlcErr, HlcTs, WallClock};

struct MockWallClock(Cell<u64>);

impl MockWallClock {
  const fn new(init_ms: u64) -> Self {
    Self(Cell::new(init_ms))
  }
}

impl WallClock for MockWallClock {
  fn now_ms(&self) -> u64 {
    self.0.get()
  }
}

fn main() -> Result<(), Box<dyn StdError>> {
  // Create a deterministic HLC backed by MockWallClock.
  let wall = MockWallClock::new(1_000);
  let clock = HlcClock::new(wall, DEFAULT_MAX_DRIFT_MS)?;

  let t1 = clock.now()?;
  let t2 = clock.now()?;
  println!("local monotonic ticks: t1={t1:?}, t2={t2:?}");

  // Merge a remote timestamp within max_drift_ms; logical counter advances beyond remote.
  let remote = HlcTs::new(1_200, 3);
  let merged = clock.observe(remote)?;
  println!("observed remote={remote:?} -> merged={merged:?}");

  // Reject a remote timestamp exceeding max_drift_ms without mutating local clock state.
  let too_far = HlcTs::new(2_000, 0);
  if let Err(HlcErr::ClockDriftExceeded {
    remote_ms,
    local_ms,
    max_drift_ms,
  }) = clock.observe(too_far)
  {
    println!(
      "drift rejected: remote={remote_ms}ms local={local_ms}ms limit={max_drift_ms}ms last={:?}",
      clock.last()
    );
  }

  // Create a system-wall-clock HLC and advance low-level HlcTs values.
  let sys = HlcClock::system(DEFAULT_MAX_DRIFT_MS)?;
  let s1 = sys.now()?;
  let mut raw = s1;
  let s2 = raw.tick(s1.physical_ms)?;
  println!("system ts: s1={s1:?}, raw_tick={s2:?}");

  Ok(())
}
