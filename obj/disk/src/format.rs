//! Segment disk store constants and metadata bit-packing helpers.

use anydb_spi_obj::{ChecksumAlg, CodecKind, ObjErr, ObjResult, StreamClass};
use crc32c_simd::crc32c;
use tier_codec::{CodecKind as TierCodecKind, TierProfile};

use crate::seg_proto::{
  BITROT_BLOCK_BYTES, FRAME_FLAG_BLOCK_CRC32C, FRAME_FLAG_HIGH_ENTROPY, FrameHeader, FrameMeta,
};

/// Prepared frame metadata and optional block CRC trailer ready for segment append.
pub(crate) struct PreparedFrame {
  pub(crate) hdr: FrameHeader,
  pub(crate) trailer: Vec<u8>,
  pub(crate) stored_len: u32,
}

/// Validates raw/stored bounds and builds the 32-byte frame header plus optional 128 KiB CRC trailer.
pub(crate) fn prepare_frame_write(
  key_bytes: &[u8],
  raw_len: usize,
  stored_slice: &[u8],
  codec: CodecKind,
  stream_class: StreamClass,
  high_entropy: bool,
) -> ObjResult<PreparedFrame> {
  let trailer = if codec == CodecKind::Raw {
    build_raw_bitrot_trailer(stored_slice)
  } else {
    Vec::new()
  };
  let total_stored = stored_slice.len().saturating_add(trailer.len());
  let stored_len = u32::try_from(total_stored).map_err(|_| ObjErr::PayloadTooLarge {
    limit: u32::MAX as usize,
    actual: total_stored,
  })?;
  let key_len =
    u16::try_from(key_bytes.len()).map_err(|_| ObjErr::InvalidArg("key too long".into()))?;
  let raw_len_u32 = u32::try_from(raw_len).map_err(|_| ObjErr::PayloadTooLarge {
    limit: u32::MAX as usize,
    actual: raw_len,
  })?;
  let mut flags = u32::from(high_entropy) * FRAME_FLAG_HIGH_ENTROPY;
  if !trailer.is_empty() {
    flags |= FRAME_FLAG_BLOCK_CRC32C;
  }
  let hdr = FrameHeader::new_with_trailer(
    FrameMeta {
      key_len,
      codec,
      stream_class,
      tier_id: 0,
      dict_id: 0,
      flags,
      raw_len: raw_len_u32,
    },
    key_bytes,
    stored_slice,
    &trailer,
  );
  Ok(PreparedFrame {
    hdr,
    trailer,
    stored_len,
  })
}

pub(crate) fn tier_profile_for_codec(codec: CodecKind) -> TierProfile {
  match codec {
    CodecKind::Raw | CodecKind::Lz4Fast => TierProfile::Hot,
    CodecKind::MzstdFrame => TierProfile::Warm,
    CodecKind::MzstdSolidSubBlock => TierProfile::Cold,
  }
}

pub(crate) fn to_tier_codec(codec: CodecKind) -> TierCodecKind {
  match codec {
    CodecKind::Raw => TierCodecKind::Raw,
    CodecKind::Lz4Fast => TierCodecKind::Lz4Fast,
    CodecKind::MzstdFrame => TierCodecKind::MzstdFrame,
    CodecKind::MzstdSolidSubBlock => TierCodecKind::MzstdSolidSubBlock,
  }
}

pub(crate) fn from_tier_codec(codec: TierCodecKind) -> CodecKind {
  match codec {
    TierCodecKind::Raw => CodecKind::Raw,
    TierCodecKind::Lz4Fast => CodecKind::Lz4Fast,
    TierCodecKind::MzstdFrame => CodecKind::MzstdFrame,
    TierCodecKind::MzstdSolidSubBlock => CodecKind::MzstdSolidSubBlock,
  }
}

/// Builds per-128 KiB 4-byte LE CRC32C trailer when a raw payload exceeds one block.
pub(crate) fn build_raw_bitrot_trailer(data: &[u8]) -> Vec<u8> {
  if data.len() <= BITROT_BLOCK_BYTES {
    return Vec::new();
  }
  let block_cnt = data.len().div_ceil(BITROT_BLOCK_BYTES);
  let mut out = Vec::with_capacity(block_cnt * 4);
  for block in data.chunks(BITROT_BLOCK_BYTES) {
    out.extend_from_slice(&crc32c(block).to_le_bytes());
  }
  out
}

/// Computes expected `stored_len` for a raw frame of `size_byte` bytes.
#[inline]
pub(crate) fn raw_expected_stored_len(size_byte: u64, has_block_crc: bool) -> u64 {
  if has_block_crc && size_byte > 0 {
    size_byte.saturating_add(
      size_byte
        .div_ceil(BITROT_BLOCK_BYTES as u64)
        .saturating_mul(4),
    )
  } else {
    size_byte
  }
}

/// Current on-disk fence and metadata schema version.
pub const OBJ_VERSION: u16 = 3;

/// Default checksum block size (64 KiB) kept for [`crate::DiskCfg`] defaults.
pub const DEFAULT_BLOCK_BYTE: u32 = 64 * 1024;

/// Sector alignment constant (4 KiB).
pub const SECTOR_ALIGN: usize = 4096;

/// Packs `(checksum_alg, codec, stream_class, high_entropy_hint)` into a single catalog byte.
#[inline]
pub(crate) const fn pack_meta_flags(
  alg: ChecksumAlg,
  codec: CodecKind,
  stream_class: StreamClass,
  high_entropy_hint: bool,
) -> u8 {
  (alg.tag() & 0x03)
    | ((codec.tag() & 0x03) << 2)
    | ((stream_class.tag() & 0x03) << 4)
    | ((high_entropy_hint as u8) << 6)
}

/// Unpacks `(checksum_alg, codec, stream_class, high_entropy_hint)` from a catalog byte.
#[inline]
pub(crate) fn unpack_meta_flags(
  byte: u8,
) -> ObjResult<(ChecksumAlg, CodecKind, StreamClass, bool)> {
  if (byte & 0x80) != 0 {
    return Err(ObjErr::Corrupt {
      expected: 0,
      actual: u32::from(byte),
    });
  }
  let alg = ChecksumAlg::from_tag(byte & 0x03)?;
  let codec = CodecKind::from_tag((byte >> 2) & 0x03).ok_or(ObjErr::Corrupt {
    expected: 0,
    actual: u32::from(byte),
  })?;
  let stream_class = StreamClass::from_tag((byte >> 4) & 0x03).ok_or(ObjErr::Corrupt {
    expected: 0,
    actual: u32::from(byte),
  })?;
  let high_entropy_hint = (byte & 0x40) != 0;
  Ok((alg, codec, stream_class, high_entropy_hint))
}
