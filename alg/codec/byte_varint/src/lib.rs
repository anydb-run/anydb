//! Dependency-free `no_std` canonical LEB128 and zigzag varint primitives.
//!
//! Re-exports the canonical implementation from [`anydb_alg_base::varint`].

#![no_std]
#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub use anydb_alg_base::varint::*;
