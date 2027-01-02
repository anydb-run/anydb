//! Hardware-accelerated Castagnoli CRC32C (`0x82F63B78`) and IEEE 802.3 CRC32 (`0xEDB88320`).
//!
//! Re-exports the canonical implementation from [`anydb_alg_base::crc32c`].

#![no_std]
#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub use anydb_alg_base::crc32c::*;
