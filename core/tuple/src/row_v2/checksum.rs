//! Row v2 CRC32 trailer.

use anydb_base::Crc32;
use zerocopy::FromBytes;

use super::{RowV2, RowV2ChecksumTrailer, RowV2ChecksumTrailerExtra};
use crate::error::{Error, Result};

/// Streaming CRC32 sink passed to canonicalizers in
/// [`encode_row_with_checksum_stream`](super::encode_row_with_checksum_stream)
/// and [`RowV2::verify_checksum_stream`].
pub struct ChecksumSink<'a>(pub(super) &'a mut Crc32);

impl ChecksumSink<'_> {
  /// Feeds canonical column bytes straight into the active CRC32 hasher.
  #[inline]
  pub fn update(&mut self, raw: &[u8]) {
    self.0.update(raw);
  }
}

impl RowV2<'_> {
  /// Recomputes the CRC32 trailer by streaming canonical bytes without
  /// intermediate allocations.
  ///
  /// Returns `Ok(())` when the row carries no checksum. `canonical` must append
  /// the same type-specific bytes the writer used.
  pub fn verify_checksum_stream<F>(&self, mut canonical: F) -> Result<()>
  where
    F: FnMut(i64, &[u8], &mut ChecksumSink<'_>) -> Result<()>,
  {
    let Some(stored) = self.checksum else {
      return Ok(());
    };
    let mut hasher = Crc32::new();
    let mut sink = ChecksumSink(&mut hasher);
    for index in 0..self.non_null_cnt {
      canonical(self.id_at(index), self.value_at(index)?, &mut sink)?;
    }
    let computed = hasher.finalize();
    if computed == stored {
      Ok(())
    } else {
      Err(Error::ChecksumMismatch { stored, computed })
    }
  }
}

/// Parses a five- or nine-byte checksum trailer, returning its CRC32 value and
/// the optional extra metadata word.
pub(super) fn parse_checksum(trailer: &[u8]) -> Result<(u32, Option<u32>)> {
  match trailer.len() {
    5 => {
      let parsed = RowV2ChecksumTrailer::ref_from_bytes(trailer)
        .map_err(|_| Error::ChecksumLength(trailer.len()))?;
      if parsed.header & !0b1111 != 0 {
        return Err(Error::ChecksumHeader(parsed.header));
      }
      if parsed.header & 0b1000 != 0 {
        return Err(Error::ChecksumHeader(parsed.header));
      }
      Ok((parsed.crc.get(), None))
    }
    9 => {
      let parsed = RowV2ChecksumTrailerExtra::ref_from_bytes(trailer)
        .map_err(|_| Error::ChecksumLength(trailer.len()))?;
      if parsed.header & !0b1111 != 0 {
        return Err(Error::ChecksumHeader(parsed.header));
      }
      if parsed.header & 0b1000 == 0 {
        return Err(Error::ChecksumHeader(parsed.header));
      }
      Ok((parsed.crc.get(), Some(parsed.extra.get())))
    }
    len => Err(Error::ChecksumLength(len)),
  }
}
