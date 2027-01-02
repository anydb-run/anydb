//! High-speed systematic Cauchy Reed-Solomon erasure coding over GF(2^8).
//!
//! The normalized Cauchy coefficient at parity row `i` and data column `j` is
//! `z / (i XOR z)`, with `z = parity_cnt + j` and field polynomial `0x11d`.
//! Row zero is XOR. Parity from the original unscaled format must be regenerated.
//! Verify source integrity separately and flag corrupt shards as missing.
//!
//! Uses `fearless_simd` split-nibble in-block shuffles so kernels dispatch safely
//! to AVX2, AVX-512, ARM NEON, Wasm SIMD128, or scalar fallback with zero `unsafe`.

#![forbid(unsafe_code)]

mod codec;
mod error;
mod fused;
mod fused4;
mod gf;
mod range;
mod simd;
mod stripe;

pub use codec::Codec;
pub use error::{EcErr, EcResult, Error, Result};
pub use range::{ByteRange, ShardSlice, StripePlan, map_range};
pub use simd::{mul_add_slice, mul_slice, xor_slice};
pub use stripe::{EcCodec, EcProfile};
