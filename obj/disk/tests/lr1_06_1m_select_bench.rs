//! Ignored 1,000,000-segment selection latency benchmark for LR1_06 ordered indexes.

use core::hint::black_box;
use std::{
  error::Error,
  io::{Write, stdout},
  time::Instant,
};

use anydb_obj_disk::{SegIndexCheck, SegPinTable};

const TOTAL_SEGS: usize = 1_000_000;
const ACTIVE_SEG_ID: u32 = (TOTAL_SEGS - 1) as u32;
const FREE_SEGS: usize = 1_000;
const PINNED_FREE: usize = 16;
const DRAINING_SEGS: u32 = 4;
const EVACUATING_SEGS: u32 = 4;
const DEAD_SEALED_SEGS: u32 = 8;
const PINNED_LOW_LIVE: u32 = 16;
const EXPECTED_VICTIM_ID: u32 =
  DRAINING_SEGS + EVACUATING_SEGS + DEAD_SEALED_SEGS + PINNED_LOW_LIVE;
const WARMUP_ITERS: usize = 100;
const SAMPLE_ITERS: usize = 10_000;
const MAX_ALLOWED_NS: u64 = 50_000;

struct XorShift64(u64);

impl XorShift64 {
  const fn new(seed: u64) -> Self {
    Self(seed)
  }

  fn next_u64(&mut self) -> u64 {
    let mut x = self.0;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    self.0 = x;
    x
  }

  fn next_range(&mut self, upper: u64) -> u64 {
    self.next_u64() % upper
  }
}

#[test]
#[ignore = "1M-segment benchmark; run with --release -- --ignored --nocapture"]
fn bench_1m_segments_select_free_and_victim_under_50us() -> Result<(), Box<dyn Error>> {
  let total_u64 = TOTAL_SEGS as u64;
  let active_u64 = u64::from(ACTIVE_SEG_ID);
  let mut idx = SegIndexCheck::new();
  idx.set_usable_segs(total_u64);
  let pin_table = SegPinTable::new();
  let mut guards = Vec::with_capacity(
    PINNED_FREE + (DRAINING_SEGS + EVACUATING_SEGS + DEAD_SEALED_SEGS + PINNED_LOW_LIVE) as usize,
  );
  let mut rng = XorShift64::new(0x9e37_79b9_7f4a_7c15);

  let build_start = Instant::now();
  // Rank 0: draining (all pinned).
  for sid in 0..DRAINING_SEGS {
    idx.open(sid, 0, 64)?;
    idx.seal(sid, 0, 64)?;
    assert!(idx.mark_draining(sid));
    guards.push(pin_table.pin(sid, 0));
  }
  // Rank 1: evacuating (all pinned).
  let evac_end = DRAINING_SEGS + EVACUATING_SEGS;
  for sid in DRAINING_SEGS..evac_end {
    idx.open(sid, 0, 64)?;
    idx.publish(sid, 128, 64);
    idx.seal(sid, 0, 128)?;
    assert!(idx.mark_evacuating(sid));
    guards.push(pin_table.pin(sid, 0));
  }
  // Rank 2: zero-live dead sealed (all pinned).
  let dead_end = evac_end + DEAD_SEALED_SEGS;
  for sid in evac_end..dead_end {
    idx.open(sid, 0, 64)?;
    idx.seal(sid, 0, 64)?;
    guards.push(pin_table.pin(sid, 0));
  }
  // Rank 3: lowest 16 live_bytes sealed (all pinned).
  for sid in dead_end..EXPECTED_VICTIM_ID {
    let live = u64::from(sid - dead_end + 1);
    idx.open(sid, 0, 64)?;
    idx.publish(sid, 64 + live, live);
    idx.seal(sid, 0, 64 + live)?;
    guards.push(pin_table.pin(sid, 0));
  }
  // Rank 3: 17th lowest live_bytes sealed (expected unpinned victim).
  idx.open(EXPECTED_VICTIM_ID, 0, 64)?;
  idx.publish(EXPECTED_VICTIM_ID, 64 + 17, 17);
  idx.seal(EXPECTED_VICTIM_ID, 0, 64 + 17)?;

  // Remaining sealed + free segments up to ACTIVE_SEG_ID.
  let mut free_created = 0_usize;
  let mut expected_free_id = None;
  for sid in (EXPECTED_VICTIM_ID + 1)..ACTIVE_SEG_ID {
    if free_created < FREE_SEGS && sid % 997 == 0 {
      idx.open(sid, 0, 64)?;
      idx.reclaim(sid, 1)?;
      if free_created < PINNED_FREE {
        guards.push(pin_table.pin(sid, 1));
      } else if free_created == PINNED_FREE {
        expected_free_id = Some(sid);
      }
      free_created += 1;
    } else {
      let live = 64 + rng.next_range(16 * 1024 * 1024);
      idx.open(sid, 0, 64)?;
      idx.publish(sid, 64 + live, live);
      idx.seal(sid, 0, 64 + live)?;
    }
  }
  idx.open(ACTIVE_SEG_ID, 0, 64)?;
  let build_ms = build_start.elapsed().as_millis();

  let expected_free_id = expected_free_id.ok_or("missing expected unpinned free segment")?;
  assert_eq!(free_created, FREE_SEGS);
  assert_eq!(idx.free_count_within(total_u64), FREE_SEGS);
  assert_eq!(
    idx.select_free_seg(active_u64, total_u64, total_u64, &pin_table),
    Some((expected_free_id, 1))
  );
  assert_eq!(
    idx.select_next_victim(active_u64, total_u64, &pin_table),
    Some((EXPECTED_VICTIM_ID, true))
  );

  for _ in 0..WARMUP_ITERS {
    let free = idx.select_free_seg(
      black_box(active_u64),
      black_box(total_u64),
      black_box(total_u64),
      &pin_table,
    );
    let victim = idx.select_next_victim(black_box(active_u64), black_box(total_u64), &pin_table);
    black_box((free, victim));
  }

  let mut samples = Vec::with_capacity(SAMPLE_ITERS);
  for _ in 0..SAMPLE_ITERS {
    let start = Instant::now();
    let free = idx.select_free_seg(
      black_box(active_u64),
      black_box(total_u64),
      black_box(total_u64),
      &pin_table,
    );
    let victim = idx.select_next_victim(black_box(active_u64), black_box(total_u64), &pin_table);
    let elapsed_ns = start.elapsed().as_nanos();
    black_box((free, victim));
    samples.push(u64::try_from(elapsed_ns).unwrap_or(u64::MAX));
  }

  drop(guards);

  let total_ns: u128 = samples.iter().map(|&v| u128::from(v)).sum();
  let mean_ns = (total_ns / samples.len() as u128) as u64;
  samples.sort_unstable();
  let p50_ns = samples[samples.len() * 50 / 100];
  let p95_ns = samples[samples.len() * 95 / 100];
  let p99_ns = samples[samples.len() * 99 / 100];
  let max_ns = samples.last().copied().unwrap_or(0);

  writeln!(
    stdout(),
    "[lr1_06_1m_select_bench] segs={TOTAL_SEGS} free={FREE_SEGS} pinned_free={PINNED_FREE} \
     pinned_victims={} build_ms={build_ms} samples={SAMPLE_ITERS} mean_ns={mean_ns} \
     p50_ns={p50_ns} p95_ns={p95_ns} p99_ns={p99_ns} max_ns={max_ns}",
    DRAINING_SEGS + EVACUATING_SEGS + DEAD_SEALED_SEGS + PINNED_LOW_LIVE
  )?;

  assert!(
    mean_ns < MAX_ALLOWED_NS,
    "mean selection latency {mean_ns}ns >= {MAX_ALLOWED_NS}ns"
  );
  assert!(
    p99_ns < MAX_ALLOWED_NS,
    "p99 selection latency {p99_ns}ns >= {MAX_ALLOWED_NS}ns"
  );
  Ok(())
}
