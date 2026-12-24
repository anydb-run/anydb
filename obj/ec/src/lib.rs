//! Reed-Solomon erasure coding and exact byte-range stripe planning.
//!
//! Uses `ec_simd` systematic Cauchy Reed-Solomon coding over GF(2^8),
//! guaranteeing every square submatrix is invertible for any `data_cnt + parity_cnt <= 255`
//! layout (4+2, 8+4, 12+4, etc.).

#![forbid(unsafe_code)]

mod codec;
mod error;
mod range;

pub use codec::{EcCodec, EcProfile};
pub use error::{EcErr, EcResult};
pub use range::{ShardSlice, StripePlan, map_range};
