//! Row v2 CRC32 trailer.

use anydb_base::Crc32;

use super::RowV2;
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
  if trailer.len() != 5 && trailer.len() != 9 {
    return Err(Error::ChecksumLength(trailer.len()));
  }
  let header = trailer[0];
  if header & !0b1111 != 0 {
    return Err(Error::ChecksumHeader(header));
  }
  let has_extra = header & 0b1000 != 0;
  if has_extra != (trailer.len() == 9) {
    return Err(Error::ChecksumHeader(header));
  }
  let crc = u32::from_le_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]);
  let extra = trailer
    .get(5..9)
    .and_then(|raw| <[u8; 4]>::try_from(raw).ok())
    .map(u32::from_le_bytes);
  Ok((crc, extra))
}
