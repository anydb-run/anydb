//! Zero-copy seal footer and optional extension wire layouts.

use crc32c_simd::crc32c;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  little_endian::{U32, U64},
};

use super::wire::{KNOWN_SEAL_INCOMPAT, SEAL_MAGIC, SEAL_PROTO_VERSION};
use crate::seg_proto::error::SegProtoErr;

/// Fixed 64-byte footer anchored at the end of a sealed segment.
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub struct SealFooter {
  /// Magic signature (`ANYDBSL1`).
  pub magic: [u8; 8],
  /// Protocol version (`3`).
  pub version: U32,
  /// Incompatible feature bitmask.
  pub incompat_flags: U32,
  /// Identifier of the sealed segment.
  pub seg_id: U64,
  /// Generation of the sealed segment.
  pub seg_gen: U64,
  /// Segment-relative start offset of the contiguous seal metadata body `[ext]`.
  pub meta_start: U64,
  /// Segment-relative committed end offset of object frames at seal time.
  pub committed_end: U64,
  /// Number of live objects in this sealed segment at seal time.
  pub live_count: U32,
  /// Byte length of optional `icode` TLV metadata (`0` if absent).
  pub ext_len: U32,
  /// CRC32C over the entire seal metadata body `[meta_start .. seg_bytes - 64]`.
  pub meta_crc32c: U32,
  /// CRC32C over footer bytes `0..60`.
  pub crc32c: U32,
}

impl SealFooter {
  /// Seals CRC32C over bytes `0..60` and returns serialized 64-byte array.
  #[must_use]
  pub fn to_bytes_sealed(&mut self) -> [u8; 64] {
    let sum = crc32c(&self.as_bytes()[..60]);
    self.crc32c = U32::new(sum);
    let mut out = [0u8; 64];
    out.copy_from_slice(self.as_bytes());
    out
  }

  /// Validates and computes `(meta_start, meta_total_len)` against `seg_bytes` without underflow.
  pub fn validate_bounds(&self, seg_bytes: u64) -> Result<(u64, usize), SegProtoErr> {
    let footer_off = seg_bytes
      .checked_sub(64)
      .ok_or(SegProtoErr::InvalidField("seg_bytes"))?;
    let meta_total_u64 = u64::from(self.ext_len.get());
    let meta_start = self.meta_start.get();
    let meta_end = meta_start
      .checked_add(meta_total_u64)
      .ok_or(SegProtoErr::InvalidField("meta_start"))?;
    if meta_end != footer_off {
      return Err(SegProtoErr::InvalidField("meta_bounds"));
    }
    if self.committed_end.get() > meta_start {
      return Err(SegProtoErr::InvalidField("committed_end"));
    }
    let meta_len =
      usize::try_from(meta_total_u64).map_err(|_| SegProtoErr::InvalidField("meta_len"))?;
    Ok((meta_start, meta_len))
  }

  /// Zero-copy decodes and validates a 64-byte seal footer.
  pub fn decode(buf: &[u8]) -> Result<Self, SegProtoErr> {
    if buf.len() < 64 {
      return Err(SegProtoErr::Truncated {
        need: 64,
        got: buf.len() as u32,
      });
    }
    let f = Self::ref_from_bytes(&buf[..64]).map_err(|_| SegProtoErr::InvalidField("align"))?;
    if f.magic != SEAL_MAGIC {
      return Err(SegProtoErr::InvalidMagic("seal_footer"));
    }
    let ver = f.version.get();
    if ver != SEAL_PROTO_VERSION {
      return Err(SegProtoErr::UnsupportedVersion(ver));
    }
    let incompat = f.incompat_flags.get();
    if incompat & !KNOWN_SEAL_INCOMPAT != 0 {
      return Err(SegProtoErr::IncompatibleFlags(incompat));
    }
    if f.crc32c.get() != crc32c(&buf[..60]) {
      return Err(SegProtoErr::ChecksumMismatch);
    }
    Ok(*f)
  }
}

/// Optional `icode`-encoded variable metadata extension at the tail of the seal metadata body.
///
/// Requires explicit `tier_id` and `dict_id` fields; empty buffers map to [`Self::default`].
#[derive(Debug, Clone, Default, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct SealMetaExt {
  /// Optional `TierProfile` identifier (`None` if unassigned).
  pub tier_id: Option<u16>,
  /// Optional shared Zstd dictionary identifier (`None` if unassigned).
  pub dict_id: Option<u32>,
}

impl SealMetaExt {
  /// Encodes all metadata fields with `icode`, returning zero bytes when all fields are `None`.
  #[must_use]
  pub fn encode(&self) -> Vec<u8> {
    if self.tier_id.is_none() && self.dict_id.is_none() {
      Vec::new()
    } else {
      icode::encode(self)
    }
  }

  /// Decodes a native `icode` metadata extension, treating an empty slice as [`Self::default`].
  pub fn decode(buf: &[u8]) -> Result<Self, SegProtoErr> {
    if buf.is_empty() {
      return Ok(Self::default());
    }
    icode::decode_exact(buf).map_err(|_| SegProtoErr::CorruptExtTlv)
  }
}
