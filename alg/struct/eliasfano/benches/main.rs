use std::{hint::black_box, time::Instant};

use eliasfano::EliasFano;

const N: usize = 65_536;
const QUERIES: usize = 16_384;
const ITERS: usize = 200;

fn make_offsets() -> Vec<u64> {
  let mut out = Vec::with_capacity(N);
  let mut cur = 0u64;
  let mut x = 0x517C_C1B7_2722_0A95u64;
  for _ in 0..N {
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    cur += 4 + (x & 31);
    out.push(cur);
  }
  out
}

fn make_indices() -> Vec<usize> {
  let mut out = Vec::with_capacity(QUERIES);
  let mut x = 0x9E37_79B9_7F4A_7C15u64;
  for _ in 0..QUERIES {
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    out.push((x as usize) % N);
  }
  out
}

fn main() {
  let offset_li = make_offsets();
  let idx_li = make_indices();
  let target_li: Vec<u64> = idx_li
    .iter()
    .map(|&i| offset_li[i].saturating_sub(1))
    .collect();

  // from_sorted (SIMD)
  let t0 = Instant::now();
  let mut ef = EliasFano::from_sorted(&offset_li).expect("simd encode");
  for _ in 1..ITERS {
    ef = black_box(EliasFano::from_sorted(black_box(&offset_li)).expect("simd encode"));
  }
  let enc_simd_ns = t0.elapsed().as_nanos() as f64 / (ITERS * N) as f64;

  // from_sorted (scalar)
  let t0 = Instant::now();
  let mut ef_scalar = EliasFano::from_sorted_scalar(&offset_li).expect("scalar encode");
  for _ in 1..ITERS {
    ef_scalar =
      black_box(EliasFano::from_sorted_scalar(black_box(&offset_li)).expect("scalar encode"));
  }
  let enc_scalar_ns = t0.elapsed().as_nanos() as f64 / (ITERS * N) as f64;
  assert_eq!(ef, ef_scalar);

  let mut parity = 0u64;

  // get
  let t0 = Instant::now();
  for _ in 0..ITERS {
    for &idx in &idx_li {
      parity = parity.wrapping_add(black_box(ef.get(idx)).unwrap_or(0));
    }
  }
  let get_ns = t0.elapsed().as_nanos() as f64 / (ITERS * QUERIES) as f64;

  // get_batch
  let mut batch_out = vec![None; QUERIES];
  let t0 = Instant::now();
  for _ in 0..ITERS {
    ef.get_batch(black_box(&idx_li), black_box(&mut batch_out));
    for v in &batch_out {
      parity = parity.wrapping_add(v.unwrap_or(0));
    }
  }
  let batch_ns = t0.elapsed().as_nanos() as f64 / (ITERS * QUERIES) as f64;

  // next_geq
  let t0 = Instant::now();
  for _ in 0..ITERS {
    for &target in &target_li {
      parity = parity.wrapping_add(black_box(ef.next_geq(target)).map_or(0, |(_, v)| v));
    }
  }
  let next_geq_ns = t0.elapsed().as_nanos() as f64 / (ITERS * QUERIES) as f64;

  // iter
  let t0 = Instant::now();
  for _ in 0..ITERS {
    for v in ef.iter() {
      parity = parity.wrapping_add(v);
    }
  }
  let iter_ns = t0.elapsed().as_nanos() as f64 / (ITERS * N) as f64;

  println!("bits_per_entry: {:.2}", ef.bits_per_entry());
  println!("encode_simd_ns_per_item: {enc_simd_ns:.2}");
  println!("encode_scalar_ns_per_item: {enc_scalar_ns:.2}");
  println!("get_ns_per_op: {get_ns:.2}");
  println!("get_batch_ns_per_op: {batch_ns:.2}");
  println!("next_geq_ns_per_op: {next_geq_ns:.2}");
  println!("iter_ns_per_item: {iter_ns:.2}");
  println!("parity: {parity:#018x}");
}
