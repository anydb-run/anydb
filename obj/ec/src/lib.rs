//! Reed-Solomon erasure coding and exact byte-range stripe planning.
//!
//! Uses a systematic Cauchy coding matrix over GF(2^8) with polynomial `0x11d`,
//! guaranteeing every square submatrix is invertible for any `data_cnt + parity_cnt <= 255`
//! layout (4+2, 8+4, 12+4, etc.).

mod codec;
mod error;
mod gf;
mod range;

pub use codec::{EcCodec, EcProfile};
pub use error::{EcErr, EcResult};
pub use range::{ShardSlice, StripePlan, map_range};
