//! Segment disk store constants and metadata bit-packing helpers.

use anydb_spi_obj::{CodecKind, ObjErr, ObjResult, StreamClass};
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
