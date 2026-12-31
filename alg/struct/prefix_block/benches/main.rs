use std::{hint::black_box, time::Instant};

use prefix_block::{BlockBuilder, BlockRef, common_prefix_len, common_prefix_len_scalar};

const N: usize = 4_096;
const QUERIES: usize = 4_096;
const ITERS: usize = 200;

type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

fn make_pairs() -> (PairLi, usize) {
  let mut pair_li = Vec::with_capacity(N);
  let mut raw_len = 0usize;
  for idx in 0..N {
    let tenant = idx / 64;
    let bucket = (idx / 16) % 4;
    let key = format!(
      "org/region-ap-east-1/tenant-{tenant:04}/bucket-prod-{bucket}/2026/12/22/shard-03/object-{idx:06}.bin"
    )
    .into_bytes();
    let val = format!("oid:{idx:08x};sz={}", 512 + (idx * 97) % 16384).into_bytes();
    raw_len += key.len() + val.len();
    pair_li.push((key, val));
  }
  (pair_li, raw_len)
}

fn make_query_idx() -> Vec<usize> {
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
  let (pair_li, raw_len) = make_pairs();
  let query_idx = make_query_idx();

  // build
  let t0 = Instant::now();
  let mut encoded = Vec::new();
  for _ in 0..ITERS {
    let mut builder = BlockBuilder::new();
    for (k, v) in &pair_li {
      builder.push(black_box(k), black_box(v)).expect("sorted");
    }
    encoded = black_box(builder.finish().expect("valid restart layout"));
  }
  let build_ns = t0.elapsed().as_nanos() as f64 / (ITERS * N) as f64;
  let ratio = raw_len as f64 / encoded.len() as f64;

  let block = BlockRef::from_bytes(&encoded).expect("valid block");
  let mut parity = 0u64;

  // get
  let t0 = Instant::now();
  for _ in 0..ITERS {
    for &idx in &query_idx {
      let v = black_box(block.get(black_box(&pair_li[idx].0))).unwrap_or(&[]);
      parity = parity.wrapping_add(v.len() as u64 ^ v.first().copied().unwrap_or(0) as u64);
    }
  }
  let get_ns = t0.elapsed().as_nanos() as f64 / (ITERS * QUERIES) as f64;

  // seek
  let t0 = Instant::now();
  for _ in 0..ITERS {
    for &idx in &query_idx {
      let cur = black_box(block.seek(black_box(&pair_li[idx].0)));
      let v = cur.val().unwrap_or(&[]);
      parity = parity.wrapping_add(v.len() as u64 ^ v.first().copied().unwrap_or(0) as u64);
    }
  }
  let seek_ns = t0.elapsed().as_nanos() as f64 / (ITERS * QUERIES) as f64;

  // iter forward
  let t0 = Instant::now();
  for _ in 0..ITERS {
    let mut cur = block.iter();
    while cur.valid() {
      let k = cur.key().unwrap_or(&[]);
      let v = cur.val().unwrap_or(&[]);
      parity = parity.wrapping_add(k.len() as u64 + v.len() as u64);
      cur.advance();
    }
  }
  let iter_ns = t0.elapsed().as_nanos() as f64 / (ITERS * N) as f64;

  // common_prefix_len: SIMD vs scalar on 256-byte keys with mismatch near end.
  let a = vec![b'x'; 256];
  let mut b = a.clone();
  b[240] = b'y';
  let cpl_iters = ITERS * 500;

  let mut simd_sum = 0usize;
  let t0 = Instant::now();
  for _ in 0..cpl_iters {
    simd_sum = simd_sum.wrapping_add(black_box(common_prefix_len(black_box(&a), black_box(&b))));
  }
  let cpl_simd_ns = t0.elapsed().as_nanos() as f64 / cpl_iters as f64;

  let mut scalar_sum = 0usize;
  let t0 = Instant::now();
  for _ in 0..cpl_iters {
    scalar_sum = scalar_sum.wrapping_add(black_box(common_prefix_len_scalar(
      black_box(&a),
      black_box(&b),
    )));
  }
  let cpl_scalar_ns = t0.elapsed().as_nanos() as f64 / cpl_iters as f64;
  assert_eq!(simd_sum, scalar_sum);
  parity = parity.wrapping_add(simd_sum as u64);

  println!("raw_bytes: {raw_len}");
  println!("encoded_bytes: {}", encoded.len());
  println!("compression_ratio: {ratio:.2}x");
  println!("build_ns_per_entry: {build_ns:.2}");
  println!("get_ns_per_op: {get_ns:.2}");
  println!("seek_ns_per_op: {seek_ns:.2}");
  println!("iter_ns_per_entry: {iter_ns:.2}");
  println!("cpl_simd_ns_per_op: {cpl_simd_ns:.2}");
  println!("cpl_scalar_ns_per_op: {cpl_scalar_ns:.2}");
  println!("parity: {parity:#018x}");
}
