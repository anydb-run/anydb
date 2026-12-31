//! Static Binary Fuse filters for database use.
//!
//! The caller hashes each key to `u64` and the filter answers "definitely
//! absent" or "probably present" with no false negatives. The layout is immutable,
//! and exposes its descriptor and raw fingerprint array so the storage layer
//! can own framing, checksums and endianness.
//!
//! # Example
//!
//! ```
//! use xor_filter::{Bf8, Bf8Ref};
//!
//! let key_li: [&[u8]; 4] = [b"alpha", b"beta", b"gamma", b"delta"];
//! let filter = Bf8::from_keys(&key_li).unwrap();
//! assert!(filter.contains_key(b"beta"));
//! assert!(!filter.contains_key(b"epsilon"));
//!
//! let desc = filter.desc();
//! let borrowed = Bf8Ref::from_parts(
//!   filter.len() as u32,
//!   desc.seed,
//!   desc.seg_len,
//!   desc.seg_count_len,
//!   filter.fingerprint_li(),
//! )
//! .unwrap();
//! assert!(borrowed.contains_key(b"beta"));
//! ```

#![cfg_attr(docsrs, feature(doc_cfg))]
#![no_std]

extern crate alloc;

#[cfg(feature = "std")]
extern crate std;

mod build;
mod desc;
mod error;
mod fast_bloom;
mod filter;
mod hash;
mod query;
mod range;
mod ribbon;
mod scratch;
mod simd;

pub use desc::{Desc, Probe};
pub use error::{Error, Result};
pub use fast_bloom::{
  BLOCK_BITS, BLOCK_BYTES, DEFAULT_BITS_PER_KEY, FastLocalBloom, FastLocalBloomBuilder,
  FastLocalBloomRef, LocalDesc, LocalProbe, MAX_BLOCK_N, PROBE_N, test_block,
};
pub use filter::{Bf8, Bf8Ref, Bf16, Bf16Ref, Filter, Fingerprint, Ref};
pub use hash::{fast_range, mix64};
pub use range::{
  DEFAULT_MAX_LEN, RangeDigest, RangeDigestRef, push_prefix_hash, push_prefix_hash_after,
};
pub use ribbon::{BAND_BITS, DEFAULT_RESULT_BITS, Ribbon, RibbonDesc, RibbonProbe, RibbonRef};
#[doc(hidden)]
pub use ribbon::{dot8_scalar, dot8_simd};
pub use scratch::Scratch;
