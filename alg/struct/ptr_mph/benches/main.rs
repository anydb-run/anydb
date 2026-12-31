use std::{hint::black_box, time::Instant};

use ptr_mph::{PtrMph, PtrMphRef};

const N: usize = 1_000_000;
const QUERIES: usize = 65_536;
const BUILD_ITERS: usize = 3;
const QUERY_ITERS: usize = 50;

fn make_hashes(count: usize) -> Vec<u64> {
  let mut out = Vec::with_capacity(count);
  let mut x = 0x517C_C1B7_2722_0A95u64;
  for i in 0..count {
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    out.push(x.wrapping_add(i as u64));
  }
  out
}

fn make_query_hashes(src: &[u64], count: usize) -> Vec<u64> {
  let mut out = Vec::with_capacity(count);
  let mut x = 0x9E37_79B9_7F4A_7C15u64;
  for _ in 0..count {
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    out.push(src[(x as usize) % src.len()]);
  }
  out
}

fn main() {
  let hash_li = make_hashes(N);
  let query_li = make_query_hashes(&hash_li, QUERIES);

  // build
  let t0 = Instant::now();
  let mut mph = PtrMph::from_hashes(&hash_li).expect("build ptr_mph");
  for _ in 1..BUILD_ITERS {
    mph = black_box(PtrMph::from_hashes(black_box(&hash_li)).expect("build ptr_mph"));
  }
  let build_ms = t0.elapsed().as_secs_f64() * 1000.0 / (BUILD_ITERS as f64);

  let raw = mph.to_bytes();
  let view = PtrMphRef::from_bytes(&raw).expect("decode view");

  let mut parity = 0u64;

  // index_hash
  let t0 = Instant::now();
  for _ in 0..QUERY_ITERS {
    for &h in &query_li {
      parity = parity.wrapping_add(black_box(mph.index_hash(h)) as u64);
    }
  }
  let index_hash_ns = t0.elapsed().as_nanos() as f64 / (QUERY_ITERS * QUERIES) as f64;

  // index_batch (window 16, default)
  let mut out_w16 = vec![0usize; QUERIES];
  let t0 = Instant::now();
  for _ in 0..QUERY_ITERS {
    mph.index_batch(black_box(&query_li), black_box(&mut out_w16));
    for &v in &out_w16 {
      parity = parity.wrapping_add(v as u64);
    }
  }
  let batch_w16_ns = t0.elapsed().as_nanos() as f64 / (QUERY_ITERS * QUERIES) as f64;

  // index_batch_window::<32>
  let mut out_w32 = vec![0usize; QUERIES];
  let t0 = Instant::now();
  for _ in 0..QUERY_ITERS {
    mph.index_batch_window::<32>(black_box(&query_li), black_box(&mut out_w32));
    for &v in &out_w32 {
      parity = parity.wrapping_add(v as u64);
    }
  }
  let batch_w32_ns = t0.elapsed().as_nanos() as f64 / (QUERY_ITERS * QUERIES) as f64;
  assert_eq!(out_w16, out_w32);

  // index_stream (window 32, continuous prefetch ring)
  let t0 = Instant::now();
  let mut stream_acc = 0u64;
  for _ in 0..QUERY_ITERS {
    for v in view.index_stream(black_box(&query_li).iter().copied()) {
      stream_acc = stream_acc.wrapping_add(black_box(v) as u64);
    }
  }
  let stream_w32_ns = t0.elapsed().as_nanos() as f64 / (QUERY_ITERS * QUERIES) as f64;
  parity = parity.wrapping_add(stream_acc);

  // PtrMphRef::index_hash
  let t0 = Instant::now();
  for _ in 0..QUERY_ITERS {
    for &h in &query_li {
      parity = parity.wrapping_add(black_box(view.index_hash(h)) as u64);
    }
  }
  let ref_index_hash_ns = t0.elapsed().as_nanos() as f64 / (QUERY_ITERS * QUERIES) as f64;

  println!("bits_per_key: {:.3}", mph.bits_per_key());
  println!("build_ms: {build_ms:.2}");
  println!("index_hash_ns_per_op: {index_hash_ns:.2}");
  println!("index_batch_w16_ns_per_op: {batch_w16_ns:.2}");
  println!("index_batch_w32_ns_per_op: {batch_w32_ns:.2}");
  println!("index_stream_w32_ns_per_op: {stream_w32_ns:.2}");
  println!("ref_index_hash_ns_per_op: {ref_index_hash_ns:.2}");
  println!("parity: {parity:#018x}");
}
