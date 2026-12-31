use std::{hint::black_box, time::Instant};

use ordkey::{
  encode_bytes, first_byte, first_byte_scalar, invert_copy, invert_copy_scalar, last_non_byte,
  last_non_byte_scalar,
};

fn main() {
  let payload = vec![b'x'; 256];
  let ff_payload = vec![0xFFu8; 256];
  let rounds = 200_000;

  let t0 = Instant::now();
  for _ in 0..rounds {
    black_box(first_byte(black_box(&payload), 0));
  }
  let simd_scan = t0.elapsed();

  let t1 = Instant::now();
  for _ in 0..rounds {
    black_box(first_byte_scalar(black_box(&payload), 0));
  }
  let scalar_scan = t1.elapsed();

  let t_l0 = Instant::now();
  for _ in 0..rounds {
    black_box(last_non_byte(black_box(&ff_payload), 0xFF));
  }
  let simd_last = t_l0.elapsed();

  let t_l1 = Instant::now();
  for _ in 0..rounds {
    black_box(last_non_byte_scalar(black_box(&ff_payload), 0xFF));
  }
  let scalar_last = t_l1.elapsed();

  let mut dst = vec![0u8; 256];
  let t2 = Instant::now();
  for _ in 0..rounds {
    invert_copy(black_box(&payload), black_box(&mut dst));
  }
  let simd_inv = t2.elapsed();

  let t3 = Instant::now();
  for _ in 0..rounds {
    invert_copy_scalar(black_box(&payload), black_box(&mut dst));
  }
  let scalar_inv = t3.elapsed();

  let payload_4k = vec![b'x'; 4096];
  let mut dst_4k = vec![0u8; 4096];
  let rounds_4k = 50_000;
  let t3b = Instant::now();
  for _ in 0..rounds_4k {
    invert_copy(black_box(&payload_4k), black_box(&mut dst_4k));
  }
  let simd_inv_4k = t3b.elapsed();

  let t3c = Instant::now();
  for _ in 0..rounds_4k {
    invert_copy_scalar(black_box(&payload_4k), black_box(&mut dst_4k));
  }
  let scalar_inv_4k = t3c.elapsed();

  let mut out = Vec::with_capacity(260);
  let t4 = Instant::now();
  for _ in 0..rounds {
    out.clear();
    encode_bytes(black_box(&payload), &mut out);
  }
  let enc = t4.elapsed();

  println!("first_byte(256B): simd={simd_scan:?} scalar={scalar_scan:?}");
  println!("last_non_byte(256B): simd={simd_last:?} scalar={scalar_last:?}");
  println!("invert_copy(256B): simd={simd_inv:?} scalar={scalar_inv:?}");
  println!("invert_copy(4096B): simd={simd_inv_4k:?} scalar={scalar_inv_4k:?}");
  println!("encode_bytes(256B): {enc:?}");
}
