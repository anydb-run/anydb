//! Segment disk store constants, metadata bit-packing, and versioned epoch-fence records.

use anydb_spi_obj::{Checksum, ChecksumAlg, CodecKind, ObjErr, ObjResult, StreamClass};
use anydb_spi_type::Epoch;
use tier_codec::{CodecKind as TierCodecKind, TierProfile};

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

/// Current on-disk fence and metadata schema version.
pub const OBJ_VERSION: u16 = 3;

/// Default checksum block size (64 KiB) kept for [`crate::DiskCfg`] defaults.
pub const DEFAULT_BLOCK_BYTE: u32 = 64 * 1024;

/// Sector alignment constant (4 KiB).
pub const SECTOR_ALIGN: usize = 4096;

const FENCE_MAGIC: [u8; 4] = *b"AFNC";
const FENCE_RECORD_LEN: usize = 20;

/// Packs `(codec, stream_class, high_entropy_hint)` into a single catalog byte.
#[inline]
pub(crate) const fn pack_meta_flags(
  codec: CodecKind,
  stream_class: StreamClass,
  high_entropy_hint: bool,
) -> u8 {
  (codec.tag() & 0x0f) | ((stream_class.tag() & 0x07) << 4) | ((high_entropy_hint as u8) << 7)
}

/// Unpacks `(codec, stream_class, high_entropy_hint)` from a catalog byte.
#[inline]
pub(crate) fn unpack_meta_flags(byte: u8) -> ObjResult<(CodecKind, StreamClass, bool)> {
  let codec = CodecKind::from_tag(byte & 0x0f).ok_or(ObjErr::Corrupt {
    expected: 0,
    actual: u32::from(byte),
  })?;
  let stream_class = StreamClass::from_tag((byte >> 4) & 0x07).ok_or(ObjErr::Corrupt {
    expected: 0,
    actual: u32::from(byte),
  })?;
  let high_entropy_hint = (byte & 0x80) != 0;
  Ok((codec, stream_class, high_entropy_hint))
}

/// Encodes one epoch-fence record protected by CRC32C.
pub(crate) fn encode_fence(epoch: Epoch) -> [u8; FENCE_RECORD_LEN] {
  let mut buf = [0_u8; FENCE_RECORD_LEN];
  buf[0..4].copy_from_slice(&FENCE_MAGIC);
  buf[4..8].copy_from_slice(&u32::from(OBJ_VERSION).to_le_bytes());
  buf[8..16].copy_from_slice(&epoch.0.to_le_bytes());
  let crc = crc32c_simd::crc32c(&buf[..16]);
  buf[16..20].copy_from_slice(&crc.to_le_bytes());
  buf
}

/// Decodes and CRC32C-verifies one epoch-fence record, rejecting legacy versions.
pub(crate) fn decode_fence(buf: &[u8]) -> ObjResult<Epoch> {
  if buf.len() != FENCE_RECORD_LEN || buf[0..4] != FENCE_MAGIC {
    return Err(ObjErr::Corrupt {
      expected: FENCE_RECORD_LEN as u32,
      actual: buf.len() as u32,
    });
  }
  let ver = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]);
  if ver != u32::from(OBJ_VERSION) {
    return Err(ObjErr::Corrupt {
      expected: u32::from(OBJ_VERSION),
      actual: ver,
    });
  }
  let expected_crc = u32::from_le_bytes([buf[16], buf[17], buf[18], buf[19]]);
  Checksum::new(ChecksumAlg::Crc32c, expected_crc).verify(&buf[..16])?;
  Ok(Epoch(u64::from_le_bytes([
    buf[8], buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15],
  ])))
}
