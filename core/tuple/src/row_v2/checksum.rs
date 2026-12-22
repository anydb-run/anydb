//! Whole-frame CRC32 trailer for persistent row v2 frames.

use crc32fast::Hasher as Crc32;
use zerocopy::{FromBytes, IntoBytes};

use super::{CHECKSUM_HEADER, CHECKSUM_TRAILER_LEN, RowKeyAad, RowV2ChecksumTrailer};
use crate::error::{Error, Result};

/// Computes IEEE CRC32 over every byte of `frame` outside `frame[crc_pos..crc_pos + 4]`
/// together with `aad` (`api_v2_prefix | row_key | row_key_len_u32_le`).
///
/// Writers and readers share this helper so the authenticated byte spans and
/// bound row identity can never drift apart. The nine-byte trailer format stays
/// unchanged for TiKV compatibility.
#[inline]
pub(super) fn frame_crc32(frame: &[u8], crc_pos: usize, aad: RowKeyAad<'_>) -> Result<u32> {
  let (head, rest) = frame
    .split_at_checked(crc_pos)
    .ok_or(Error::ChecksumLength(frame.len()))?;
  let tail = rest
    .get(4..)
    .ok_or(Error::ChecksumLength(frame.len()))?;
  let key_len = u32::try_from(aad.row_key.len()).map_err(|_| Error::OffsetOverflow)?;
  let mut hasher = Crc32::new();
  hasher.update(head);
  hasher.update(tail);
  hasher.update(&aad.keyspace_id.api_v2_prefix());
  hasher.update(aad.row_key);
  hasher.update(&key_len.to_le_bytes());
  Ok(hasher.finalize())
}

/// Writes the fixed nine-byte trailer at `trailer_pos` and populates its AAD-bound CRC32.
///
/// The caller must already have sized `frame` to `trailer_pos + CHECKSUM_TRAILER_LEN`
/// and filled every preceding byte.
pub(super) fn write_checksum_trailer(
  frame: &mut [u8],
  trailer_pos: usize,
  xmin: u32,
  aad: RowKeyAad<'_>,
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
  let crc = frame_crc32(frame, crc_pos, aad)?;
  let crc_slot = frame
    .get_mut(crc_pos..crc_pos + 4)
    .ok_or(Error::ChecksumLength(frame_len))?;
  crc_slot.copy_from_slice(&crc.to_le_bytes());
  Ok(())
}

/// Validates the fixed nine-byte trailer against `aad` and returns its `xmin` word.
pub(super) fn verify_checksum_trailer(
  frame: &[u8],
  trailer_pos: usize,
  aad: RowKeyAad<'_>,
) -> Result<u32> {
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
  let computed = frame_crc32(frame, trailer_pos + 1, aad)?;
  if computed != stored {
    return Err(Error::ChecksumMismatch { stored, computed });
  }
  Ok(parsed.extra.get())
}
