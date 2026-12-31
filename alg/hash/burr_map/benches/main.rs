use std::{hint::black_box, time::Instant};

use burr_map::BurrMap;

const N: usize = 100_000;
const ROUND_N: usize = 10;

fn splitmix64(state: &mut u64) -> u64 {
  *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
  let mut z = *state;
  z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
  z ^ (z >> 31)
}

fn gen_pair_li(bits: u8) -> Vec<(u64, u64)> {
  let mask = if bits >= 64 {
    u64::MAX
  } else {
    (1u64 << bits) - 1
  };
  let mut rng = 0x51A7_E9C3_1234_5678u64 ^ u64::from(bits);
  let mut out = Vec::with_capacity(N);
  for _ in 0..N {
    out.push((splitmix64(&mut rng), splitmix64(&mut rng) & mask));
  }
  out
}

fn bench_width(bits: u8) {
  let pair_li = gen_pair_li(bits);
  let hash_li: Vec<u64> = pair_li.iter().map(|&(h, _)| h).collect();

  let t0 = Instant::now();
  let map = BurrMap::from_pairs(&pair_li, bits).expect("build map");
  let build_ms = t0.elapsed().as_secs_f64() * 1e3;

  let bits_per_key = (map.bytes() * 8) as f64 / N as f64;
  let overhead = map.overhead_ratio();

  // Single-key SIMD vs scalar.
  let t1 = Instant::now();
  let mut sum_simd = 0u64;
  for _ in 0..ROUND_N {
    for &h in &hash_li {
      sum_simd = sum_simd.wrapping_add(map.get_hash(black_box(h)));
    }
  }
  let get_simd_mops = (N * ROUND_N) as f64 / t1.elapsed().as_secs_f64() / 1e6;

  let t2 = Instant::now();
  let mut sum_scalar = 0u64;
  for _ in 0..ROUND_N {
    for &h in &hash_li {
      sum_scalar = sum_scalar.wrapping_add(map.get_hash_scalar(black_box(h)));
    }
  }
  let get_scalar_mops = (N * ROUND_N) as f64 / t2.elapsed().as_secs_f64() / 1e6;

  // Batch SIMD vs scalar.
  let mut out_simd = vec![0u64; N];
  let mut out_scalar = vec![0u64; N];

  let t3 = Instant::now();
  for _ in 0..ROUND_N {
    map.get_batch(black_box(&hash_li), &mut out_simd);
    black_box(&out_simd);
  }
  let batch_simd_mops = (N * ROUND_N) as f64 / t3.elapsed().as_secs_f64() / 1e6;

  let t4 = Instant::now();
  for _ in 0..ROUND_N {
    map.get_batch_scalar(black_box(&hash_li), &mut out_scalar);
    black_box(&out_scalar);
  }
  let batch_scalar_mops = (N * ROUND_N) as f64 / t4.elapsed().as_secs_f64() / 1e6;

  let parity = sum_simd == sum_scalar && out_simd == out_scalar;
  assert!(parity, "SIMD and scalar parity mismatch for bits={bits}");

  println!(
    "bits={bits} n={N} build_ms={build_ms:.2} bits_per_key={bits_per_key:.4} overhead_ratio={overhead:.5} get_simd_mops={get_simd_mops:.2} get_scalar_mops={get_scalar_mops:.2} batch_simd_mops={batch_simd_mops:.2} batch_scalar_mops={batch_scalar_mops:.2} parity={parity}"
  );
}

fn main() {
  bench_width(8);
  bench_width(32);
}
