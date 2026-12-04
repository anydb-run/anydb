//! Checksums for record and page integrity.

use crc32fast::hash;

/// IEEE CRC-32 of `raw`.
#[inline]
pub fn crc32(raw: &[u8]) -> u32 {
  hash(raw)
}
