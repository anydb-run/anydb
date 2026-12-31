//! SwissTable-style SIMD flat hash multi-map and group table.
//!
//! Uses 16-slot control-byte groups scanned via `fearless_simd` with 7-bit H2
//! fingerprints and an 87.5% max load factor for high cache density in SQL
//! hash joins, hash aggregations, and `DISTINCT` operators.

#![no_std]

extern crate alloc;

mod error;
mod group;
mod layout;
mod multi;
mod simd;

pub use error::Error;
pub use group::FlatGroupTable;
pub use multi::{CHAIN_END, ChainCursor, ChainIter, FlatMultiMap};
pub use simd::{match_byte, match_byte_scalar};
