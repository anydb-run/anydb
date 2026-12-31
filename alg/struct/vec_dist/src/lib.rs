//! Portable SIMD vector distance kernels and 1-bit RaBitQ-style binary quantization.
//!
//! Uses `fearless_simd` for safe cross-platform vectorization over both `&[f32]`
//! slices and zero-copy little-endian packed byte buffers.

#![no_std]

extern crate alloc;

mod error;
mod quant;
mod simd;

pub use error::Error;
pub use quant::{BinaryCode, BinaryQuantizer, fwht_in_place};
pub use simd::{
  cosine_f32, cosine_f32_le, dot_f32, dot_f32_le, dot_f32_scalar, l1_f32, l1_f32_le, l2_f32,
  l2_norm_f32, l2_norm_f32_le, l2_sq_f32, l2_sq_f32_le, l2_sq_f32_scalar,
};
