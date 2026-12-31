use std::{hint::black_box, mem, time::Instant};

use myers_dist::{
  common_prefix_len, common_prefix_len_scalar, dp_bytes_scalar, edit_bytes, try_edit_chars,
  try_edit_str,
};

fn make_ascii_pair(len: usize) -> (Vec<u8>, Vec<u8>) {
  let mut a = Vec::with_capacity(len);
  let mut b = Vec::with_capacity(len);
  for idx in 0..len {
    let ch = b'a' + (idx % 26) as u8;
    a.push(ch);
    let mut cb = ch;
    if idx % 13 == 5 {
      cb = b'A' + ((idx + 7) % 26) as u8;
    }
    b.push(cb);
  }
  (a, b)
}

fn make_unicode_pair(len: usize) -> (Vec<char>, Vec<char>, String, String) {
  const POOL: &[char] = &[
    '中', '文', '测', '试', '算', '法', '并', '行', '位', '图', '编', '辑', '距', '离', '字', '符',
  ];
  let mut ca = Vec::with_capacity(len);
  let mut cb = Vec::with_capacity(len);
  for idx in 0..len {
    let ch = POOL[idx % POOL.len()];
    ca.push(ch);
    if idx % 11 == 4 {
      cb.push(POOL[(idx + 5) % POOL.len()]);
    } else {
      cb.push(ch);
    }
  }
  let sa: String = ca.iter().collect();
  let sb: String = cb.iter().collect();
  (ca, cb, sa, sb)
}

fn dp_chars_scalar(left: &[char], right: &[char]) -> usize {
  let cols = right.len();
  let mut prev: Vec<usize> = (0..=cols).collect();
  let mut curr = vec![0usize; cols + 1];
  for (row, &lc) in left.iter().enumerate() {
    curr[0] = row + 1;
    for (col, &rc) in right.iter().enumerate() {
      let sub = usize::from(lc != rc);
      curr[col + 1] = (prev[col] + sub).min(prev[col + 1] + 1).min(curr[col] + 1);
    }
    mem::swap(&mut prev, &mut curr);
  }
  prev[cols]
}

fn main() {
  let mut parity = 0usize;

  println!("=== ASCII edit distance (Myers bit-parallel vs scalar full DP) ===");
  for (len, iters) in [
    (16usize, 200_000usize),
    (64, 100_000),
    (128, 30_000),
    (255, 10_000),
  ] {
    let (a, b) = make_ascii_pair(len);

    let t0 = Instant::now();
    let mut sum_m = 0usize;
    for _ in 0..iters {
      sum_m = sum_m.wrapping_add(black_box(edit_bytes(black_box(&a), black_box(&b))));
    }
    let myers_ns = t0.elapsed().as_nanos() as f64 / iters as f64;

    let t0 = Instant::now();
    let mut sum_d = 0usize;
    for _ in 0..iters {
      sum_d = sum_d.wrapping_add(black_box(dp_bytes_scalar(black_box(&a), black_box(&b))));
    }
    let dp_ns = t0.elapsed().as_nanos() as f64 / iters as f64;

    assert_eq!(sum_m, sum_d);
    parity = parity.wrapping_add(sum_m);
    println!(
      "ascii len={len:>3}  myers={myers_ns:>8.2} ns  dp={dp_ns:>10.2} ns  speedup={:.2}x",
      dp_ns / myers_ns
    );
  }

  println!("=== Unicode edit distance (Myers bit-parallel vs scalar full DP) ===");
  for (len, iters) in [
    (16usize, 100_000usize),
    (64, 40_000),
    (128, 12_000),
    (255, 4_000),
  ] {
    let (ca, cb, sa, sb) = make_unicode_pair(len);

    let t0 = Instant::now();
    let mut sum_m = 0usize;
    for _ in 0..iters {
      sum_m = sum_m.wrapping_add(black_box(
        try_edit_chars(black_box(&ca), black_box(&cb)).expect("valid"),
      ));
    }
    let myers_ns = t0.elapsed().as_nanos() as f64 / iters as f64;

    let t0 = Instant::now();
    let mut sum_s = 0usize;
    for _ in 0..iters {
      sum_s = sum_s.wrapping_add(black_box(
        try_edit_str(black_box(&sa), black_box(&sb)).expect("valid"),
      ));
    }
    let str_ns = t0.elapsed().as_nanos() as f64 / iters as f64;

    let t0 = Instant::now();
    let mut sum_d = 0usize;
    for _ in 0..iters {
      sum_d = sum_d.wrapping_add(black_box(dp_chars_scalar(black_box(&ca), black_box(&cb))));
    }
    let dp_ns = t0.elapsed().as_nanos() as f64 / iters as f64;

    assert_eq!(sum_m, sum_d);
    assert_eq!(sum_s, sum_d);
    parity = parity.wrapping_add(sum_m);
    println!(
      "unicode len={len:>3}  chars={myers_ns:>8.2} ns  str={str_ns:>8.2} ns  dp={dp_ns:>10.2} ns  speedup={:.2}x",
      dp_ns / myers_ns
    );
  }

  println!("=== common_prefix_len (SIMD vs scalar, 256 B mismatch at 240) ===");
  let a = vec![b'x'; 256];
  let mut b = a.clone();
  b[240] = b'y';
  let cpl_iters = 500_000usize;

  let t0 = Instant::now();
  let mut sum_simd = 0usize;
  for _ in 0..cpl_iters {
    sum_simd = sum_simd.wrapping_add(black_box(common_prefix_len(black_box(&a), black_box(&b))));
  }
  let simd_ns = t0.elapsed().as_nanos() as f64 / cpl_iters as f64;

  let t0 = Instant::now();
  let mut sum_scalar = 0usize;
  for _ in 0..cpl_iters {
    sum_scalar = sum_scalar.wrapping_add(black_box(common_prefix_len_scalar(
      black_box(&a),
      black_box(&b),
    )));
  }
  let scalar_ns = t0.elapsed().as_nanos() as f64 / cpl_iters as f64;

  assert_eq!(sum_simd, sum_scalar);
  parity = parity.wrapping_add(sum_simd);
  println!(
    "cpl 256B  simd={simd_ns:>6.2} ns  scalar={scalar_ns:>6.2} ns  speedup={:.2}x",
    scalar_ns / simd_ns
  );
  println!("parity: {parity:#018x}");
}
