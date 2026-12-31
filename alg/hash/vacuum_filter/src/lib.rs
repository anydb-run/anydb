#![no_std]

//! Dynamic Vacuum Filter supporting high-load inserts, lookups, deletes, and portable SIMD.
//!
//! Based on Wang & Zhou (VLDB 2020), using 4-slot buckets, Alternate Range (AR)
//! involution addressing, exact rollback on eviction failure, and safe `fearless_simd` kernels.

extern crate alloc;

mod error;
mod hash;
mod simd;
mod vf;

pub use error::Error;
#[cfg(feature = "test-support")]
pub use vf::ScalarProbe;
pub use vf::{Vf8, Vf16};
