//! Checksums for record and page integrity.

use crc32fast::{Hasher, hash};

/// IEEE CRC-32 of `raw`.
#[inline]
pub fn crc32(raw: &[u8]) -> u32 {
  hash(raw)
}

/// Streaming IEEE CRC-32 hasher shared by every record format.
#[derive(Debug, Default)]
pub struct Crc32(Hasher);

impl Crc32 {
  /// Creates an empty hasher.
  #[inline]
  pub fn new() -> Self {
    Self(Hasher::new())
  }

  /// Feeds another chunk into the running checksum.
  #[inline]
  pub fn update(&mut self, raw: &[u8]) {
    self.0.update(raw);
  }

  /// Finishes the checksum.
  #[inline]
  pub fn finalize(self) -> u32 {
    self.0.finalize()
  }
}
