//! Leaf `#![no_std]` primitives shared across AnyDB algorithm workspaces.

#![no_std]
#![deny(missing_docs)]

#[cfg(feature = "alloc")]
extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

pub mod byte_cursor;
pub mod checksum;
pub mod common_prefix;
pub mod crc32c;
pub mod percent_codec;
pub mod pg_text;
pub mod varint;
