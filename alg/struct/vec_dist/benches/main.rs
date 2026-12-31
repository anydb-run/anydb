use std::{hint::black_box, time::Instant};

use vec_dist::{BinaryQuantizer, dot_f32, dot_f32_scalar, l2_sq_f32, l2_sq_f32_scalar};

fn main() {
  let dim = 1536usize;
  let a: Vec<f32> = (0..dim).map(|i| ((i * 17 % 97) as f32) * 0.01).collect();
  let b: Vec<f32> = (0..dim).map(|i| ((i * 31 % 89) as f32) * 0.01).collect();
  let rounds = 100_000usize;

  let t0 = Instant::now();
  for _ in 0..rounds {
    black_box(l2_sq_f32(black_box(&a), black_box(&b)).expect("l2"));
  }
  let l2_simd = t0.elapsed();

  let t1 = Instant::now();
  for _ in 0..rounds {
    black_box(l2_sq_f32_scalar(black_box(&a), black_box(&b)));
  }
  let l2_scalar = t1.elapsed();

  let t2 = Instant::now();
  for _ in 0..rounds {
    black_box(dot_f32(black_box(&a), black_box(&b)).expect("dot"));
  }
  let dot_simd = t2.elapsed();

  let t3 = Instant::now();
  for _ in 0..rounds {
    black_box(dot_f32_scalar(black_box(&a), black_box(&b)));
  }
  let dot_scalar = t3.elapsed();

  let quant = BinaryQuantizer::new(dim, 42).expect("quant");
  let code = quant.encode(&b).expect("encode");
  let rot_q = quant.rotate(&a).expect("rotate");
  let t4 = Instant::now();
  for _ in 0..rounds {
    black_box(
      quant
        .estimate_dot_rotated(black_box(&rot_q), black_box(&code))
        .expect("est"),
    );
  }
  let bq_elapsed = t4.elapsed();

  println!("dim={dim} rounds={rounds}");
  println!("l2_sq: simd={l2_simd:?} scalar={l2_scalar:?}");
  println!("dot: simd={dot_simd:?} scalar={dot_scalar:?}");
  println!("binary_est_dot: {bq_elapsed:?}");
}
