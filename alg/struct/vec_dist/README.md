[![crates.io](https://img.shields.io/crates/v/vec_dist.svg)](https://crates.io/crates/vec_dist) [![docs.rs](https://img.shields.io/docsrs/vec_dist)](https://docs.rs/vec_dist) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

[![English](https://fastly.jsdelivr.net/npm/@i18n.site/svg@2.2.2/en.svg)](https://atomgit.com/anydb/alg-struct/blob/main/vec_dist/i18n/en/README.md) [![简体中文](https://fastly.jsdelivr.net/npm/@i18n.site/svg@2.2.2/zh.svg)](https://atomgit.com/anydb/alg-struct/blob/main/vec_dist/i18n/zh/README.md)

# vec_dist

A cross-platform vectorized operator library for vector retrieval and database distance computation, implemented in safe Rust with `no_std` support. Leverages [fearless_simd](https://crates.io/crates/fearless_simd) to accelerate floating-point and zero-copy little-endian byte-slice distance kernels, and provides a matrix-free fast Walsh-Hadamard transform and one-bit binary quantization estimators.

- [Features](#features)
- [Usage](#usage)
- [API](#api)

## Features

- Distance kernels: covers Manhattan distance, squared Euclidean distance, Euclidean distance, dot product, cosine distance, and L2 norm, with zero-copy variants that read directly from little-endian byte slices
- Matrix-free orthogonal rotation: `fwht_in_place` performs a normalized fast Walsh-Hadamard transform in place using vectorized butterfly operations
- One-bit binary quantization: `BinaryQuantizer` paired with `BinaryCode` compresses high-dimensional vectors via deterministic sign flipping and orthogonal rotation, providing unbiased estimates of dot product and squared Euclidean distance
- Zero `unsafe` blocks; supports `no_std` with `alloc`

## Usage

```rust
use vec_dist::{BinaryQuantizer, cosine_f32, dot_f32, l2_sq_f32, l2_sq_f32_le};

fn main() {
  let a = [1.0f32, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0];
  let b = [2.0f32, 1.0, 4.0, 3.0, 6.0, 5.0, 8.0, 7.0];

  let l2_sq = l2_sq_f32(&a, &b).expect("l2_sq");
  let dot = dot_f32(&a, &b).expect("dot");
  let cos = cosine_f32(&a, &b).expect("cosine");

  let a_le: Vec<u8> = a.iter().flat_map(|v| v.to_le_bytes()).collect();
  let b_le: Vec<u8> = b.iter().flat_map(|v| v.to_le_bytes()).collect();
  let l2_sq_bytes = l2_sq_f32_le(&a_le, &b_le).expect("l2_sq_le");
  assert!((l2_sq - l2_sq_bytes).abs() < 1e-5);

  // One-bit binary quantization estimate based on a matrix-free orthogonal rotation.
  let quant = BinaryQuantizer::new(a.len(), 0x1234_5678).expect("quantizer");
  let code = quant.encode(&b).expect("encode");
  let rot_q = quant.rotate(&a).expect("rotate query");
  let est_dot = quant.estimate_dot_rotated(&rot_q, &code).expect("estimate");

  println!("l2_sq={l2_sq:.4} dot={dot:.4} est_dot={est_dot:.4} cos={cos:.6}");
}
```

## API

- `l1_f32`, `l2_sq_f32`, `l2_f32`, `dot_f32`, `cosine_f32`, `l2_norm_f32`: slice-based vector distance functions
- `l1_f32_le`, `l2_sq_f32_le`, `dot_f32_le`, `cosine_f32_le`, `l2_norm_f32_le`: zero-copy distance functions operating on little-endian raw byte slices
- `fwht_in_place`: in-place normalized fast Walsh-Hadamard transform
- `BinaryQuantizer` and `BinaryCode`: one-bit quantization encoding and estimation interfaces
- `Error`: error enum for dimension mismatch, invalid byte length, and empty vectors

