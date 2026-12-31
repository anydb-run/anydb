use std::{hint::black_box, time::Instant};

use crc32c_simd::{crc32c, crc32c_slicing8};

fn main() {
  let len = 64 * 1024 * 1024;
  let data: Vec<u8> = (0..len).map(|i| (i & 0xff) as u8).collect();
  let iters = 16_u32;

  let t0 = Instant::now();
  let mut acc_hw = 0_u32;
  for _ in 0..iters {
    acc_hw ^= crc32c(black_box(&data));
  }
  let hw_dt = t0.elapsed();

  let t1 = Instant::now();
  let mut acc_s8 = 0_u32;
  for _ in 0..iters {
    acc_s8 ^= crc32c_slicing8(0, black_box(&data));
  }
  let s8_dt = t1.elapsed();

  assert_eq!(acc_hw, acc_s8);
  let total_gb = (len as f64 * f64::from(iters)) / (1024.0 * 1024.0 * 1024.0);
  let hw_gbps = total_gb / hw_dt.as_secs_f64();
  let s8_gbps = total_gb / s8_dt.as_secs_f64();
  println!(
    "crc32c_simd (64 MiB x {iters}): hw={hw_gbps:.2} GiB/s ({hw_dt:?}), slicing8={s8_gbps:.2} GiB/s ({s8_dt:?}), speedup={:.2}x",
    s8_dt.as_secs_f64() / hw_dt.as_secs_f64()
  );
}
