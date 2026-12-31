use std::{hint::black_box, time::Instant};

use tinylfu::{TinyLfu, halve_nibbles_scalar, halve_nibbles_simd};

const ITEM_N: usize = 65_536;
const OP_N: usize = 2_000_000;
const BATCH_LEN: usize = 1024;
const RESET_ITER_N: usize = 5_000;
const WARMUP_N: usize = 200_000;

#[inline]
fn next_hash(state: &mut u64) -> u64 {
  *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
  let mut z = *state;
  z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
  z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
  z ^ (z >> 31)
}

fn report(name: &str, op_n: usize, elapsed_ns: u128, checksum: u64) {
  let ns_per_op = elapsed_ns as f64 / op_n as f64;
  let mops = 1_000.0 / ns_per_op;
  println!("{name:<18} {ns_per_op:>8.2} ns/op  {mops:>8.2} M op/s  checksum={checksum:#018x}");
}

fn main() {
  let mut filter = TinyLfu::new(ITEM_N);
  println!(
    "tinylfu bench (items={ITEM_N}, memory_bytes={})",
    filter.memory_bytes()
  );

  let mut rng = 0x1234_5678_9abc_def0u64;
  let hash_li: Vec<u64> = (0..BATCH_LEN).map(|_| next_hash(&mut rng)).collect();

  // Warmup
  for i in 0..WARMUP_N {
    black_box(filter.record_hash(hash_li[i & (BATCH_LEN - 1)]));
  }

  // record_hash
  let mut sum = 0u64;
  let t0 = Instant::now();
  for i in 0..OP_N {
    let h = hash_li[i & (BATCH_LEN - 1)] ^ ((i as u64) & 0x3fff);
    sum = sum.wrapping_add(u64::from(filter.record_hash(black_box(h))));
  }
  report("record_hash", OP_N, t0.elapsed().as_nanos(), sum);

  // estimate_hash
  let mut sum = 0u64;
  let t0 = Instant::now();
  for i in 0..OP_N {
    let h = hash_li[i & (BATCH_LEN - 1)] ^ ((i as u64) & 0x3fff);
    sum = sum.wrapping_add(u64::from(filter.estimate_hash(black_box(h))));
  }
  report("estimate_hash", OP_N, t0.elapsed().as_nanos(), sum);

  // admit_hash
  let mut sum = 0u64;
  let t0 = Instant::now();
  for i in 0..OP_N {
    let c = hash_li[i & (BATCH_LEN - 1)];
    let v = hash_li[(i + 17) & (BATCH_LEN - 1)];
    sum = sum.wrapping_add(u64::from(filter.admit_hash(black_box(c), black_box(v))));
  }
  report("admit_hash", OP_N, t0.elapsed().as_nanos(), sum);

  // estimate_batch
  let mut out = vec![0u8; BATCH_LEN];
  let round_n = OP_N / BATCH_LEN;
  let mut sum = 0u64;
  let t0 = Instant::now();
  for _ in 0..round_n {
    filter.estimate_batch(black_box(&hash_li), black_box(&mut out));
    sum = sum.wrapping_add(u64::from(out[0]));
  }
  report(
    "estimate_batch",
    round_n * BATCH_LEN,
    t0.elapsed().as_nanos(),
    sum,
  );

  // reset SIMD vs scalar on TinyLfu instance
  let mut simd_filter = filter.clone();
  let mut scalar_filter = filter.clone();
  simd_filter.reset();
  scalar_filter.reset_scalar();
  let mut simd_check = 0u64;
  let mut scalar_check = 0u64;
  for &h in &hash_li {
    simd_check = simd_check
      .wrapping_mul(31)
      .wrapping_add(u64::from(simd_filter.estimate_hash(h)));
    scalar_check = scalar_check
      .wrapping_mul(31)
      .wrapping_add(u64::from(scalar_filter.estimate_hash(h)));
  }
  assert_eq!(simd_check, scalar_check, "reset parity mismatch");

  let buf_len = filter.memory_bytes();
  let init_buf: Vec<u8> = (0..buf_len)
    .map(|i| (i.wrapping_mul(37) & 0xff) as u8)
    .collect();
  let mut simd_buf = init_buf.clone();
  let mut scalar_buf = init_buf.clone();

  // Warmup
  for _ in 0..32 {
    halve_nibbles_simd(black_box(&mut simd_buf));
    halve_nibbles_scalar(black_box(&mut scalar_buf));
  }

  // Verify exact parity on a fresh copy before timing the branchless kernels.
  let mut parity_simd = init_buf.clone();
  let mut parity_scalar = init_buf.clone();
  halve_nibbles_simd(&mut parity_simd);
  halve_nibbles_scalar(&mut parity_scalar);
  assert_eq!(parity_simd, parity_scalar, "halve nibble parity mismatch");
  let parity_sum: u64 = parity_simd.iter().map(|&b| u64::from(b)).sum();

  let t0 = Instant::now();
  for _ in 0..RESET_ITER_N {
    halve_nibbles_simd(black_box(&mut simd_buf));
  }
  let simd_ns = t0.elapsed().as_nanos();

  let t0 = Instant::now();
  for _ in 0..RESET_ITER_N {
    halve_nibbles_scalar(black_box(&mut scalar_buf));
  }
  let scalar_ns = t0.elapsed().as_nanos();

  report("reset_simd", RESET_ITER_N, simd_ns, parity_sum);
  report("reset_scalar", RESET_ITER_N, scalar_ns, parity_sum);
  println!("parity={simd_check:#018x}");
}
