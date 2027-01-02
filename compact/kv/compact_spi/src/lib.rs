//! Optimistic CAS `.compactions` store, binary framing, and subcompaction coordination.

mod codec;
mod codec_decode;
mod store;
mod store_subtask;
mod subtask;

use anydb_spi_compact::CompactErr;
pub use anyframe::{
  ANYFRAME_HDR_LEN, AnyFrameHdr, AnyFrameRef, Error as FrameError, FrameSpec,
  INCOMPAT_CANONICAL_STRICT, INCOMPAT_COMPRESSED, INCOMPAT_DETACHED_PAYLOAD, INCOMPAT_ENCRYPTED,
  INCOMPAT_HAS_EXT_HDR, INCOMPAT_HAS_TLV_TAIL, INCOMPAT_KNOWN_MASK,
};
pub use codec::{
  AcmpCorruptKind, COMPACTIONS_MAGIC, COMPACTIONS_VER, CheckpointWire, CompactionsBodyWire,
  CompactionsRecord, HEADER_LEN, JobExtWire, JobWire, KeyRangeWire, LevelSstWire,
  OutputSstStatsMeta, OutputSstStatsWire, TierSpecWire, decode_record, decode_record_detailed,
  decode_state, encode_record, encode_state,
};
pub use store::{ClaimedJob, CompactionsStore, map_obj_err};
pub use store_subtask::PlanJobOpts;
pub use subtask::{
  CompactionRange, JobExtMeta, JobTierSpec, SubcompactionCheckpoint, SubcompactionPlanSpec,
};

/// Encodes an uncompressed, unencrypted `AnyFrame v1` frame (`24 B hdr || payload`) with
/// `INCOMPAT_CANONICAL_STRICT` and CRC32C checksums for both payload and header.
pub fn encode_anyframe(
  magic: [u8; 4],
  format_ver: u16,
  payload: &[u8],
) -> Result<Vec<u8>, FrameError> {
  let mut spec = FrameSpec::raw(magic, format_ver);
  spec.incompat_flags = INCOMPAT_CANONICAL_STRICT;
  anyframe::encode_frame(spec, payload)
}

/// Decodes and verifies a complete `AnyFrame v1` frame (`24 B hdr || payload`) via [`anyframe`],
/// enforcing `INCOMPAT_CANONICAL_STRICT`, raw-only algorithm bytes, `magic`, and `format_ver`.
pub fn decode_anyframe<'a>(
  raw: &'a [u8],
  expected_magic: [u8; 4],
  expected_ver: u16,
  supported_incompat: u16,
  max_payload_len: usize,
) -> Result<AnyFrameRef<'a>, FrameError> {
  let frame = anyframe::decode_frame(
    raw,
    Some(expected_magic),
    supported_incompat,
    max_payload_len,
  )?;
  if frame.hdr.comp_and_checksum != 0
    || frame.hdr.enc_alg != 0
    || (frame.hdr.incompat_flags
      & (INCOMPAT_COMPRESSED
        | INCOMPAT_ENCRYPTED
        | INCOMPAT_HAS_EXT_HDR
        | INCOMPAT_HAS_TLV_TAIL
        | INCOMPAT_DETACHED_PAYLOAD))
      != 0
    || !frame.hdr.has_incompat(INCOMPAT_CANONICAL_STRICT)
  {
    return Err(FrameError::InvalidHeader);
  }
  if frame.hdr.format_ver != expected_ver {
    return Err(FrameError::InvalidHeader);
  }
  Ok(frame)
}

/// Maps a shared [`anyframe::Error`] into [`CompactErr::CorruptFormat`].
#[inline]
pub const fn map_frame_err_compact(_err: FrameError) -> CompactErr {
  CompactErr::CorruptFormat
}
