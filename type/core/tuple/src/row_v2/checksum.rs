//! Whole-frame CRC32C trailer for persistent compact row frames.

use anydb_spi_type::{RowChecksumErr, verify_row_checksum_trailer, write_row_checksum_trailer};

use super::RowKeyAad;
use crate::error::{Error, Result};

fn map_checksum_err(err: RowChecksumErr) -> Error {
  match err {
    RowChecksumErr::Length(len) => Error::ChecksumLength(len),
    RowChecksumErr::Header(header) => Error::ChecksumHeader(header),
    RowChecksumErr::Mismatch { stored, computed } => Error::ChecksumMismatch { stored, computed },
    RowChecksumErr::KeyLenOverflow => Error::OffsetOverflow,
  }
}

/// Writes the fixed 13-byte trailer at `trailer_pos` and populates its AAD-bound CRC32C.
pub(super) fn write_checksum_trailer(
  frame: &mut [u8],
  trailer_pos: usize,
  xmin: u64,
  aad: RowKeyAad<'_>,
) -> Result<()> {
  write_row_checksum_trailer(frame, trailer_pos, xmin, aad).map_err(map_checksum_err)
}

/// Validates the fixed 13-byte trailer against `aad` and returns its 64-bit `xmin`.
pub(super) fn verify_checksum_trailer(
  frame: &[u8],
  trailer_pos: usize,
  aad: RowKeyAad<'_>,
) -> Result<u64> {
  verify_row_checksum_trailer(frame, trailer_pos, aad).map_err(map_checksum_err)
}
