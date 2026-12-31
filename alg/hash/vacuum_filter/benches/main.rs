use std::{hint::black_box, time::Instant};

use vacuum_filter::{ScalarProbe, Vf8, Vf16};

const ITEM_N: usize = 200_000;
const PROBE_N: usize = 200_000;
const ROUND_N: usize = 5;

fn gen_hash_li(prefix: u64, n: usize) -> Vec<u64> {
  let mut out = Vec::with_capacity(n);
  let mut buf = [0u8; 16];
  buf[..8].copy_from_slice(&prefix.to_le_bytes());
  for idx in 0..n {
    buf[8..].copy_from_slice(&(idx as u64).to_le_bytes());
    out.push(ihash::hash64(&buf));
  }
  out
}

fn mops(op_n: usize, ns: u128) -> f64 {
  if ns == 0 {
    0.0
  } else {
    op_n as f64 / (ns as f64 / 1_000.0)
  }
}

fn checksum(out: &[bool]) -> u64 {
  let mut acc = 0u64;
  for (idx, &v) in out.iter().enumerate() {
    if v {
      acc ^= (idx as u64)
        .wrapping_mul(0x9e37_79b9_7f4a_7c15)
        .wrapping_add(1);
    }
  }
  acc
}

fn bench_vf8(insert_li: &[u64], probe_li: &[u64]) {
  let mut best_insert = u128::MAX;
  let mut filter = Vf8::with_capacity(insert_li.len());
  for _ in 0..ROUND_N {
    filter.clear();
    let t0 = Instant::now();
    for &h in insert_li {
      let _ = black_box(filter.insert_hash(black_box(h)));
    }
    best_insert = best_insert.min(t0.elapsed().as_nanos());
  }

  let mut best_query_simd = u128::MAX;
  let mut best_query_scalar = u128::MAX;
  let mut hit_simd = 0u64;
  let mut hit_scalar = 0u64;
  for _ in 0..ROUND_N {
    let t0 = Instant::now();
    let mut sum = 0u64;
    for &h in probe_li {
      sum += u64::from(filter.contains_hash(black_box(h)));
    }
    best_query_simd = best_query_simd.min(t0.elapsed().as_nanos());
    hit_simd = sum;

    let t1 = Instant::now();
    let mut sum_s = 0u64;
    for &h in probe_li {
      sum_s += u64::from(filter.contains_hash_scalar(black_box(h)));
    }
    best_query_scalar = best_query_scalar.min(t1.elapsed().as_nanos());
    hit_scalar = sum_s;
  }

  let mut out_simd = vec![false; probe_li.len()];
  let mut out_scalar = vec![false; probe_li.len()];
  let mut best_batch_simd = u128::MAX;
  let mut best_batch_scalar = u128::MAX;
  for _ in 0..ROUND_N {
    let t0 = Instant::now();
    filter.contains_batch(black_box(probe_li), &mut out_simd);
    best_batch_simd = best_batch_simd.min(t0.elapsed().as_nanos());

    let t1 = Instant::now();
    filter.contains_batch_scalar(black_box(probe_li), &mut out_scalar);
    best_batch_scalar = best_batch_scalar.min(t1.elapsed().as_nanos());
  }
  let parity_ok = hit_simd == hit_scalar && out_simd == out_scalar;
  let parity = checksum(&out_simd);

  let mut best_delete = u128::MAX;
  let mut del_n = 0usize;
  for round in 0..ROUND_N {
    if round > 0 {
      filter.clear();
      for &h in insert_li {
        let _ = filter.insert_hash(h);
      }
    }
    let t0 = Instant::now();
    let mut count = 0usize;
    for &h in insert_li {
      count += usize::from(filter.delete_hash(black_box(h)));
    }
    best_delete = best_delete.min(t0.elapsed().as_nanos());
    del_n = count;
  }

  let bytes_per_key = filter.bytes() as f64 / insert_li.len() as f64;
  // Re-insert once to print loaded factor.
  filter.clear();
  for &h in insert_li {
    let _ = filter.insert_hash(h);
  }
  println!(
    "vf8  n={} load={:.4} bytes_per_key={:.3} parity={:#x} ok={} del={}",
    insert_li.len(),
    filter.load_factor(),
    bytes_per_key,
    parity,
    parity_ok,
    del_n
  );
  println!(
    "  insert={:.2} M/s  contains_simd={:.2} M/s  contains_scalar={:.2} M/s  batch_simd={:.2} M/s  batch_scalar={:.2} M/s  delete={:.2} M/s",
    mops(insert_li.len(), best_insert),
    mops(probe_li.len(), best_query_simd),
    mops(probe_li.len(), best_query_scalar),
    mops(probe_li.len(), best_batch_simd),
    mops(probe_li.len(), best_batch_scalar),
    mops(insert_li.len(), best_delete),
  );
}

fn bench_vf16(insert_li: &[u64], probe_li: &[u64]) {
  let mut best_insert = u128::MAX;
  let mut filter = Vf16::with_capacity(insert_li.len());
  for _ in 0..ROUND_N {
    filter.clear();
    let t0 = Instant::now();
    for &h in insert_li {
      let _ = black_box(filter.insert_hash(black_box(h)));
    }
    best_insert = best_insert.min(t0.elapsed().as_nanos());
  }

  let mut best_query_simd = u128::MAX;
  let mut best_query_scalar = u128::MAX;
  let mut hit_simd = 0u64;
  let mut hit_scalar = 0u64;
  for _ in 0..ROUND_N {
    let t0 = Instant::now();
    let mut sum = 0u64;
    for &h in probe_li {
      sum += u64::from(filter.contains_hash(black_box(h)));
    }
    best_query_simd = best_query_simd.min(t0.elapsed().as_nanos());
    hit_simd = sum;

    let t1 = Instant::now();
    let mut sum_s = 0u64;
    for &h in probe_li {
      sum_s += u64::from(filter.contains_hash_scalar(black_box(h)));
    }
    best_query_scalar = best_query_scalar.min(t1.elapsed().as_nanos());
    hit_scalar = sum_s;
  }

  let mut out_simd = vec![false; probe_li.len()];
  let mut out_scalar = vec![false; probe_li.len()];
  let mut best_batch_simd = u128::MAX;
  let mut best_batch_scalar = u128::MAX;
  for _ in 0..ROUND_N {
    let t0 = Instant::now();
    filter.contains_batch(black_box(probe_li), &mut out_simd);
    best_batch_simd = best_batch_simd.min(t0.elapsed().as_nanos());

    let t1 = Instant::now();
    filter.contains_batch_scalar(black_box(probe_li), &mut out_scalar);
    best_batch_scalar = best_batch_scalar.min(t1.elapsed().as_nanos());
  }
  let parity_ok = hit_simd == hit_scalar && out_simd == out_scalar;
  let parity = checksum(&out_simd);

  let mut best_delete = u128::MAX;
  let mut del_n = 0usize;
  for round in 0..ROUND_N {
    if round > 0 {
      filter.clear();
      for &h in insert_li {
        let _ = filter.insert_hash(h);
      }
    }
    let t0 = Instant::now();
    let mut count = 0usize;
    for &h in insert_li {
      count += usize::from(filter.delete_hash(black_box(h)));
    }
    best_delete = best_delete.min(t0.elapsed().as_nanos());
    del_n = count;
  }

  let bytes_per_key = filter.bytes() as f64 / insert_li.len() as f64;
  filter.clear();
  for &h in insert_li {
    let _ = filter.insert_hash(h);
  }
  println!(
    "vf16 n={} load={:.4} bytes_per_key={:.3} parity={:#x} ok={} del={}",
    insert_li.len(),
    filter.load_factor(),
    bytes_per_key,
    parity,
    parity_ok,
    del_n
  );
  println!(
    "  insert={:.2} M/s  contains_simd={:.2} M/s  contains_scalar={:.2} M/s  batch_simd={:.2} M/s  batch_scalar={:.2} M/s  delete={:.2} M/s",
    mops(insert_li.len(), best_insert),
    mops(probe_li.len(), best_query_simd),
    mops(probe_li.len(), best_query_scalar),
    mops(probe_li.len(), best_batch_simd),
    mops(probe_li.len(), best_batch_scalar),
    mops(insert_li.len(), best_delete),
  );
}

fn main() {
  let insert_li = gen_hash_li(1, ITEM_N);
  let mut probe_li = insert_li[..PROBE_N / 2].to_vec();
  probe_li.extend(gen_hash_li(2, PROBE_N / 2));

  bench_vf8(&insert_li, &probe_li);
  bench_vf16(&insert_li, &probe_li);
}
