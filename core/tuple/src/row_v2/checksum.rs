//! Whole-frame CRC32 trailer for persistent row v2 frames.

use anydb_base::Crc32;
use zerocopy::{FromBytes, IntoBytes};

use super::{CHECKSUM_HEADER, CHECKSUM_TRAILER_LEN, RowV2ChecksumTrailer};
use crate::error::{Error, Result};

/// Computes IEEE CRC32 over every byte of `frame` outside `frame[crc_pos..crc_pos + 4]`.
///
/// Writers and readers share this helper so the authenticated byte spans can
/// never drift apart.
#[inline]
pub(super) fn frame_crc32(frame: &[u8], crc_pos: usize) -> Result<u32> {
  let (head, rest) = frame
    .split_at_checked(crc_pos)
    .ok_or(Error::ChecksumLength(frame.len()))?;
  let tail = rest
    .get(4..)
    .ok_or(Error::ChecksumLength(frame.len()))?;
  let mut hasher = Crc32::new();
  hasher.update(head);
  hasher.update(tail);
  Ok(hasher.finalize())
}

/// Writes the fixed nine-byte trailer at `trailer_pos` and populates its CRC32.
///
/// The caller must already have sized `frame` to `trailer_pos + CHECKSUM_TRAILER_LEN`
/// and filled every preceding byte.
pub(super) fn write_checksum_trailer(
  frame: &mut [u8],
  trailer_pos: usize,
  xmin: u32,
) -> Result<()> {
  let frame_len = frame.len();
  let end = trailer_pos
    .checked_add(CHECKSUM_TRAILER_LEN)
    .ok_or(Error::OffsetOverflow)?;
  let trailer_slot = frame
    .get_mut(trailer_pos..end)
    .ok_or(Error::ChecksumLength(frame_len))?;
  let init = RowV2ChecksumTrailer {
    header: CHECKSUM_HEADER,
    crc: 0.into(),
    extra: xmin.into(),
  };
  trailer_slot.copy_from_slice(init.as_bytes());
  let crc_pos = trailer_pos + 1;
  let crc = frame_crc32(frame, crc_pos)?;
  let crc_slot = frame
    .get_mut(crc_pos..crc_pos + 4)
    .ok_or(Error::ChecksumLength(frame_len))?;
  crc_slot.copy_from_slice(&crc.to_le_bytes());
  Ok(())
}

/// Validates the fixed nine-byte trailer and returns its `xmin` word.
pub(super) fn verify_checksum_trailer(frame: &[u8], trailer_pos: usize) -> Result<u32> {
  let trailer = frame
    .get(trailer_pos..)
    .ok_or(Error::ChecksumLength(0))?;
  if trailer.len() != CHECKSUM_TRAILER_LEN {
    return Err(Error::ChecksumLength(trailer.len()));
  }
  let parsed = RowV2ChecksumTrailer::ref_from_bytes(trailer)
    .map_err(|_| Error::ChecksumLength(trailer.len()))?;
  if parsed.header != CHECKSUM_HEADER {
    return Err(Error::ChecksumHeader(parsed.header));
  }
  let stored = parsed.crc.get();
  let computed = frame_crc32(frame, trailer_pos + 1)?;
  if computed != stored {
    return Err(Error::ChecksumMismatch { stored, computed });
  }
  Ok(parsed.extra.get())
}
