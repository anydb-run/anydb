use core::{error::Error as StdError, hint::black_box};
use std::time::{Duration, Instant};

use heavy_keeper::HeavyKeeper;

const TOP_K: usize = 64;
const WIDTH: usize = 1024;
const DEPTH: usize = 4;
const HASH_POOL_LEN: usize = 4_096;
const SAMPLE_COUNT: usize = 15;
const WARMUP_DUR: Duration = Duration::from_millis(20);
const SAMPLE_TARGET_DUR: Duration = Duration::from_millis(12);

struct SplitMix64(u64);

impl SplitMix64 {
  fn next_u64(&mut self) -> u64 {
    self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.0;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }
}

fn build_skewed_hash_li(seed: u64, len: usize) -> Vec<u64> {
  let mut rng = SplitMix64(seed);
  let mut out_li = Vec::with_capacity(len);
  for _ in 0..len {
    let r = rng.next_u64();
    // 70% hot working set of 64 keys, 30% cold churn.
    let key = if (r % 10) < 7 { r & 63 } else { 64 + (r >> 8) };
    out_li.push(ihash::hash64(&key.to_le_bytes()));
  }
  out_li
}

fn measure_ns_per_op<F>(unit_per_iter: usize, mut op: F) -> (f64, f64, f64)
where
  F: FnMut(usize),
{
  let mut iter = 64usize;
  let warm_start = Instant::now();
  while warm_start.elapsed() < WARMUP_DUR {
    let t0 = Instant::now();
    for i in 0..iter {
      op(i);
    }
    let dt = t0.elapsed();
    if dt < Duration::from_millis(2) && iter < (1 << 20) {
      iter *= 2;
    }
  }

  let probe_t0 = Instant::now();
  for i in 0..iter {
    op(i);
  }
  let probe_ns = probe_t0.elapsed().as_nanos() as f64;
  if probe_ns > 0.0 {
    let target_ns = SAMPLE_TARGET_DUR.as_nanos() as f64;
    let scaled = ((iter as f64) * (target_ns / probe_ns)) as usize;
    iter = scaled.clamp(16, 1 << 20);
  }

  let mut sample_li = Vec::with_capacity(SAMPLE_COUNT);
  for _ in 0..SAMPLE_COUNT {
    let t0 = Instant::now();
    for i in 0..iter {
      op(i);
    }
    let elapsed_ns = t0.elapsed().as_nanos() as f64;
    let total_op = (iter as f64) * (unit_per_iter as f64);
    sample_li.push(elapsed_ns / total_op);
  }

  sample_li.sort_by(f64::total_cmp);
  let median = sample_li[sample_li.len() / 2];
  let p99_idx = ((sample_li.len() * 99) / 100).min(sample_li.len() - 1);
  let p99 = sample_li[p99_idx];
  let mops = if median > 0.0 { 1000.0 / median } else { 0.0 };
  (median, p99, mops)
}

fn main() -> Result<(), Box<dyn StdError>> {
  let hash_li = build_skewed_hash_li(0xDEAD_BEEF_CAFE_BABE, HASH_POOL_LEN);
  let mask = HASH_POOL_LEN - 1;
  let mut tracker = HeavyKeeper::new(TOP_K, WIDTH, DEPTH);
  let memory_bytes = tracker.memory_bytes();

  for &h in &hash_li {
    tracker.record_hash(h);
  }

  println!(
    "heavy_keeper benchmark (k={TOP_K}, width={WIDTH}, depth={DEPTH}, mem={memory_bytes} B)"
  );

  let mut parity = 0u64;
  let (med, p99, mops) = measure_ns_per_op(1, |i| {
    let h = hash_li[i & mask];
    let c = tracker.record_hash(black_box(h));
    parity = parity.wrapping_add(u64::from(c));
    black_box(c);
  });
  println!("record_hash         : {med:7.2} ns/op | p99 {p99:7.2} ns | {mops:7.2} M op/s");

  let (med, p99, mops) = measure_ns_per_op(1, |i| {
    let h = hash_li[i & mask];
    let c = tracker.estimate_hash(black_box(h));
    parity = parity.wrapping_add(u64::from(c));
    black_box(c);
  });
  println!("estimate_hash       : {med:7.2} ns/op | p99 {p99:7.2} ns | {mops:7.2} M op/s");

  let mut out_li = vec![0u32; HASH_POOL_LEN];
  let (med, p99, mops) = measure_ns_per_op(HASH_POOL_LEN, |_| {
    tracker.estimate_batch(black_box(&hash_li), black_box(&mut out_li));
    parity = parity.wrapping_add(u64::from(out_li[0]));
  });
  println!("estimate_batch      : {med:7.2} ns/op | p99 {p99:7.2} ns | {mops:7.2} M op/s");

  let mut simd_hk = HeavyKeeper::new(TOP_K, WIDTH, DEPTH);
  let mut scalar_hk = HeavyKeeper::new(TOP_K, WIDTH, DEPTH);
  for _ in 0..64 {
    for &h in &hash_li {
      simd_hk.record_hash(h);
      scalar_hk.record_hash(h);
    }
  }
  let mut simd_seed = simd_hk.clone();
  let mut scalar_seed = scalar_hk.clone();

  let slot_count = WIDTH * DEPTH;
  let (med, p99, mops) = measure_ns_per_op(slot_count, |i| {
    if (i & 31) == 0 {
      simd_hk = simd_seed.clone();
    }
    simd_hk.decay_all();
    black_box(&simd_hk);
  });
  println!("decay_all(simd)     : {med:7.2} ns/slot | p99 {p99:7.2} ns | {mops:7.2} M op/s");

  let (med, p99, mops) = measure_ns_per_op(slot_count, |i| {
    if (i & 31) == 0 {
      scalar_hk = scalar_seed.clone();
    }
    scalar_hk.decay_all_scalar();
    black_box(&scalar_hk);
  });
  println!("decay_all(scalar)   : {med:7.2} ns/slot | p99 {p99:7.2} ns | {mops:7.2} M op/s");

  simd_seed.decay_all();
  scalar_seed.decay_all_scalar();
  let mut simd_est = vec![0u32; HASH_POOL_LEN];
  let mut scalar_est = vec![0u32; HASH_POOL_LEN];
  simd_seed.estimate_batch(&hash_li, &mut simd_est);
  scalar_seed.estimate_batch(&hash_li, &mut scalar_est);
  assert_eq!(simd_est, scalar_est, "decay_all SIMD vs scalar mismatch");
  let decay_checksum: u64 = simd_est.iter().fold(0u64, |acc, &v| {
    acc.wrapping_mul(131).wrapping_add(u64::from(v))
  });
  parity ^= decay_checksum;

  println!("parity={parity:#018x} mem={memory_bytes}");
  Ok(())
}
