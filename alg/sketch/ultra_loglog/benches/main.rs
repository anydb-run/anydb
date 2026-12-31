use std::{hint::black_box, time::Instant};

use ultra_loglog::{UltraLogLog, merge_bytes, merge_bytes_scalar};

fn splitmix64(state: &mut u64) -> u64 {
  *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
  let mut z = *state;
  z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
  z ^ (z >> 31)
}

fn measure_merge(p: u8) {
  let len = 1usize << p;
  let mut seed = 0xDEAD_BEEF_1234_5678u64 ^ p as u64;
  let mut ull_a = UltraLogLog::new(p).expect("valid p");
  let mut ull_b = UltraLogLog::new(p).expect("valid p");
  for _ in 0..(len * 16) {
    ull_a.add_hash(splitmix64(&mut seed));
    ull_b.add_hash(splitmix64(&mut seed));
  }
  let base_a = ull_a.as_bytes().to_vec();
  let src = ull_b.as_bytes().to_vec();

  let iters: usize = match p {
    10 => 200_000,
    12 => 50_000,
    _ => 12_000,
  };

  let mut dst = base_a.clone();
  let t0 = Instant::now();
  for _ in 0..iters {
    merge_bytes(black_box(&mut dst), black_box(&src));
  }
  let simd_ns = t0.elapsed().as_nanos() as f64 / iters as f64;
  let simd_check = dst.iter().fold(0u64, |acc, &b| acc.wrapping_add(b as u64));

  let mut dst_s = base_a;
  let t0 = Instant::now();
  for _ in 0..iters {
    merge_bytes_scalar(black_box(&mut dst_s), black_box(&src));
  }
  let scalar_ns = t0.elapsed().as_nanos() as f64 / iters as f64;
  let scalar_check = dst_s
    .iter()
    .fold(0u64, |acc, &b| acc.wrapping_add(b as u64));
  assert_eq!(dst, dst_s);
  assert_eq!(simd_check, scalar_check);

  let speedup = scalar_ns / simd_ns;
  let simd_gbs = (len as f64) / simd_ns;
  println!(
    "merge p={p} bytes={len}: simd={simd_ns:.1}ns ({simd_gbs:.2} GB/s) scalar={scalar_ns:.1}ns speedup={speedup:.2}x"
  );
}

fn measure_add_hash(p: u8) {
  let n = 1_000_000usize;
  let mut seed = 0x2468_ACE0_1357_9BDFu64 ^ p as u64;
  let hash_li: Vec<u64> = (0..n).map(|_| splitmix64(&mut seed)).collect();

  let mut ull = UltraLogLog::new(p).expect("valid p");
  let t0 = Instant::now();
  for &h in &hash_li {
    ull.add_hash(black_box(h));
  }
  let single_ns = t0.elapsed().as_nanos() as f64 / n as f64;

  let mut ull_batch = UltraLogLog::new(p).expect("valid p");
  let t0 = Instant::now();
  ull_batch.add_hash_batch(black_box(&hash_li));
  let batch_ns = t0.elapsed().as_nanos() as f64 / n as f64;

  assert_eq!(ull, ull_batch);
  println!(
    "add_hash p={p} n={n}: single={single_ns:.2}ns/op ({:.1} M/s) batch4={batch_ns:.2}ns/op ({:.1} M/s)",
    1000.0 / single_ns,
    1000.0 / batch_ns
  );
}

fn measure_rse(p: u8) {
  let m = 1usize << p;
  let trials = 256usize;
  let actual = 100_000usize;
  let mut sum_rel = 0.0;
  let mut sum_sq = 0.0;
  for t in 0..trials {
    let mut ull = UltraLogLog::new(p).expect("valid p");
    let mut seed = 0xF00D_CAFE_0000_0000u64
      .wrapping_add((p as u64) << 32)
      .wrapping_add(t as u64);
    for _ in 0..actual {
      ull.add_hash(splitmix64(&mut seed));
    }
    let rel = (ull.estimate() - actual as f64) / actual as f64;
    sum_rel += rel;
    sum_sq += rel * rel;
  }
  let bias = (sum_rel / trials as f64) * 100.0;
  let rse = (sum_sq / trials as f64).sqrt() * 100.0;
  let theo = (0.611_893_149_697_843_7f64 / m as f64).sqrt() * 100.0;
  let hll_rse = (1.04f64 / (m as f64).sqrt()) * 100.0;
  println!(
    "accuracy p={p} mem={m}B n={actual} trials={trials}: bias={bias:+.3}% empirical_rse={rse:.3}% theoretical_rse={theo:.3}% hll_rse={hll_rse:.3}%"
  );
}

fn main() {
  for p in [10u8, 12, 14] {
    measure_merge(p);
  }
  for p in [10u8, 12, 14] {
    measure_add_hash(p);
  }
  for p in [10u8, 12] {
    measure_rse(p);
  }
}
