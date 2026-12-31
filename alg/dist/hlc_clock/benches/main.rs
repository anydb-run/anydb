use core::{cell::Cell, error::Error as StdError, hint::black_box};
use std::time::{Duration, Instant};

use hlc_clock::{DEFAULT_MAX_DRIFT_MS, HlcClock, HlcTs, SysWallClock, WallClock};

const SAMPLE_COUNT: usize = 15;
const WARMUP_DUR: Duration = Duration::from_millis(20);
const SAMPLE_TARGET_DUR: Duration = Duration::from_millis(12);

struct MockWallClock(Cell<u64>);

impl MockWallClock {
  const fn new(init_ms: u64) -> Self {
    Self(Cell::new(init_ms))
  }
}

impl WallClock for MockWallClock {
  #[inline]
  fn now_ms(&self) -> u64 {
    self.0.get()
  }
}

struct AdvancingMock(MockWallClock);

impl WallClock for AdvancingMock {
  #[inline]
  fn now_ms(&self) -> u64 {
    self.0.0.set(self.0.0.get().saturating_add(1));
    self.0.now_ms()
  }
}

fn measure_ns_per_op<S, P, F>(mut setup: S, mut op: F) -> (f64, f64, f64)
where
  S: FnMut() -> P,
  F: FnMut(&mut P, usize),
{
  let mut batch = 4096usize;
  let warm_start = Instant::now();
  while warm_start.elapsed() < WARMUP_DUR {
    let mut state = setup();
    let t0 = Instant::now();
    for i in 0..batch {
      op(&mut state, i);
    }
    let dt = t0.elapsed();
    if dt < Duration::from_millis(2) && batch < (1 << 20) {
      batch *= 2;
    }
  }

  let mut state = setup();
  let probe_t0 = Instant::now();
  for i in 0..batch {
    op(&mut state, i);
  }
  let probe_ns = probe_t0.elapsed().as_nanos() as f64;
  if probe_ns > 0.0 {
    let target_ns = SAMPLE_TARGET_DUR.as_nanos() as f64;
    let scaled = ((batch as f64) * (target_ns / probe_ns)) as usize;
    batch = scaled.clamp(1024, 1 << 20);
  }

  let mut sample_li = Vec::with_capacity(SAMPLE_COUNT);
  for _ in 0..SAMPLE_COUNT {
    let mut state = setup();
    let t0 = Instant::now();
    for i in 0..batch {
      op(&mut state, i);
    }
    let elapsed_ns = t0.elapsed().as_nanos() as f64;
    sample_li.push(elapsed_ns / (batch as f64));
  }
  sample_li.sort_by(f64::total_cmp);
  let median = sample_li[sample_li.len() / 2];
  let p99_idx = ((sample_li.len() * 99) / 100).min(sample_li.len() - 1);
  let p99 = sample_li[p99_idx];
  let mops = if median > 0.0 { 1000.0 / median } else { 0.0 };
  (median, p99, mops)
}

fn main() -> Result<(), Box<dyn StdError>> {
  println!("hlc_clock benchmark (median ns/op | p99 ns/op | M ops/s)");

  let (med, p99, mops) = measure_ns_per_op(
    || HlcClock::new(MockWallClock::new(1_000_000), DEFAULT_MAX_DRIFT_MS),
    |res, _| {
      if let Ok(clock) = res {
        let _ = black_box(clock.now());
      }
    },
  );
  println!(
    "HlcClock<Mock>::now (same ms)            : {med:7.2} ns | p99 {p99:7.2} ns | {mops:7.2} M/s"
  );

  let (med, p99, mops) = measure_ns_per_op(
    || {
      HlcClock::new(
        AdvancingMock(MockWallClock::new(1_000_000)),
        DEFAULT_MAX_DRIFT_MS,
      )
    },
    |res, _| {
      if let Ok(clock) = res {
        let _ = black_box(clock.now());
      }
    },
  );
  println!(
    "HlcClock<Mock>::now (advancing ms)       : {med:7.2} ns | p99 {p99:7.2} ns | {mops:7.2} M/s"
  );

  let (med, p99, mops) = measure_ns_per_op(
    || HlcClock::new(MockWallClock::new(1_000_000), DEFAULT_MAX_DRIFT_MS),
    |res, i| {
      if let Ok(clock) = res {
        let remote = HlcTs::new(1_000_000, (i as u32) & 1023);
        let _ = black_box(clock.observe(black_box(remote)));
      }
    },
  );
  println!(
    "HlcClock<Mock>::observe (same ms)        : {med:7.2} ns | p99 {p99:7.2} ns | {mops:7.2} M/s"
  );

  let (med, p99, mops) = measure_ns_per_op(
    || HlcClock::new(MockWallClock::new(1_000_000), DEFAULT_MAX_DRIFT_MS),
    |res, _| {
      if let Ok(clock) = res {
        let remote = HlcTs::new(1_000_100, 7);
        let _ = black_box(clock.observe(black_box(remote)));
      }
    },
  );
  println!(
    "HlcClock<Mock>::observe (remote ahead)   : {med:7.2} ns | p99 {p99:7.2} ns | {mops:7.2} M/s"
  );

  let (med, p99, mops) = measure_ns_per_op(
    || {
      HlcClock::new(
        AdvancingMock(MockWallClock::new(1_000_000)),
        DEFAULT_MAX_DRIFT_MS,
      )
    },
    |res, _| {
      if let Ok(clock) = res {
        let remote = HlcTs::new(1_000_000, 1);
        let _ = black_box(clock.observe(black_box(remote)));
      }
    },
  );
  println!(
    "HlcClock<Mock>::observe (wall ahead)     : {med:7.2} ns | p99 {p99:7.2} ns | {mops:7.2} M/s"
  );

  let (med, p99, mops) = measure_ns_per_op(
    || HlcClock::system(DEFAULT_MAX_DRIFT_MS),
    |res, _| {
      if let Ok(clock) = res {
        let _ = black_box(clock.now());
      }
    },
  );
  println!(
    "HlcClock<Sys>::now                       : {med:7.2} ns | p99 {p99:7.2} ns | {mops:7.2} M/s"
  );

  let base_ms = SysWallClock.now_ms();
  let (med, p99, mops) = measure_ns_per_op(
    || HlcClock::system(DEFAULT_MAX_DRIFT_MS),
    |res, _| {
      if let Ok(clock) = res {
        let remote = HlcTs::new(base_ms, 1);
        let _ = black_box(clock.observe(black_box(remote)));
      }
    },
  );
  println!(
    "HlcClock<Sys>::observe                   : {med:7.2} ns | p99 {p99:7.2} ns | {mops:7.2} M/s"
  );

  let (med, p99, mops) = measure_ns_per_op(
    || HlcTs::new(1_000_000, 0),
    |ts, i| {
      let _ = black_box(ts.tick(black_box(1_000_000 + ((i as u64) & 1))));
    },
  );
  println!(
    "HlcTs::tick                              : {med:7.2} ns | p99 {p99:7.2} ns | {mops:7.2} M/s"
  );

  let (med, p99, mops) = measure_ns_per_op(
    || HlcTs::new(1_000_000, 0),
    |ts, i| {
      let remote = HlcTs::new(1_000_000, (i as u32) & 1023);
      let _ = black_box(ts.merge(black_box(remote), black_box(1_000_000)));
    },
  );
  println!(
    "HlcTs::merge                             : {med:7.2} ns | p99 {p99:7.2} ns | {mops:7.2} M/s"
  );

  Ok(())
}
