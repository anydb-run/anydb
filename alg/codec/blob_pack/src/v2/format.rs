//! Wire structs, flags, and header encoding helpers for `BLPK v2`.

use core::mem::size_of;

use crc32c_simd::{Crc32cHasher, crc32c};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  little_endian::{U16, U32, U64},
};

use crate::{
  error::Error,
  format::{MAGIC, MAX_ALIGN_SHIFT, MIN_ALIGN_SHIFT, align_up},
};

/// `BLPK v2` format version nibble (`2`).
pub const VERSION_V2: u8 = 2;

/// Maximum defined `digest_alg` tag (`0=None, 1=Blake3-128, 2=Md5, 3=Xxh3-128`).
pub const MAX_DIGEST_ALG: u8 = 3;

/// Fixed 24-byte `BLPK v2` needle header width:
/// `blob_id(8) | raw_len(4) | stored_len(4) | alg_flags(2) | reserved(2) | crc32c(4)`.
pub const NEEDLE_HDR_V2_LEN: usize = 24;

/// Fixed 64-byte `BLPK v2` trailer width.
pub const TRAILER_V2_LEN: usize = 64;

/// Pack-level `flags` bit 0: pack carries a trailing envelope section before the trailer.
pub const PACK_FLAG_HAS_ENVELOPE: u16 = 1 << 0;
/// Pack-level `flags` bit 1: one or more needles carry compressed payloads.
pub const PACK_FLAG_COMPRESSED_NEEDLES: u16 = 1 << 1;
/// Pack-level `flags` bit 2: one or more needles carry encrypted payloads.
pub const PACK_FLAG_ENCRYPTED_NEEDLES: u16 = 1 << 2;
/// Pack-level `flags` bit 3: trailer carries a populated 128-bit `content_digest`.
pub const PACK_FLAG_CONTENT_DIGEST: u16 = 1 << 3;

/// `BLPK v2` `incompat_flags` bit 0: pack-level envelope is required to open needles.
pub const PACK_INCOMPAT_ENVELOPE_REQUIRED: u16 = 1 << 0;
/// `BLPK v2` `incompat_flags` bit 1: needles use per-needle algorithm flags (`alg_flags != 0`).
pub const PACK_INCOMPAT_NEEDLE_ALG: u16 = 1 << 1;
/// Bitmask of all defined `BLPK v2` `incompat_flags` bits.
pub const PACK_INCOMPAT_KNOWN_MASK: u16 =
  PACK_INCOMPAT_ENVELOPE_REQUIRED | PACK_INCOMPAT_NEEDLE_ALG;

/// Needle `alg_flags` bit 12: stored payload is compressed.
pub const NEEDLE_FLAG_COMPRESSED: u16 = 1 << 12;
/// Needle `alg_flags` bit 13: stored payload is AEAD-encrypted.
pub const NEEDLE_FLAG_ENCRYPTED: u16 = 1 << 13;

/// Fixed `v2` index sub-header length in bytes.
pub(super) const INDEX_V2_HDR_LEN: usize = 21;

/// Packed 16-bit per-needle algorithm & feature descriptor.
///
/// Layout: `comp_alg(bits 0..4) | enc_alg(bits 4..8) | digest_alg(bits 8..12) | flags(bits 12..16)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NeedleAlgFlags(pub u16);

impl NeedleAlgFlags {
  /// Raw uncompressed, unencrypted needle descriptor (`0`).
  pub const RAW: Self = Self(0);

  /// Packs `(comp_alg, enc_alg, digest_alg, extra_flags)` into 16 bits.
  #[inline]
  #[must_use]
  pub const fn new(comp_alg: u8, enc_alg: u8, digest_alg: u8, extra_flags: u16) -> Self {
    let mut bits = ((comp_alg & 0x0F) as u16)
      | (((enc_alg & 0x0F) as u16) << 4)
      | (((digest_alg & 0x0F) as u16) << 8)
      | (extra_flags & 0xF000);
    if (comp_alg & 0x0F) != 0 {
      bits |= NEEDLE_FLAG_COMPRESSED;
    }
    if (enc_alg & 0x0F) != 0 {
      bits |= NEEDLE_FLAG_ENCRYPTED;
    }
    Self(bits)
  }

  /// Extracts the 4-bit compression algorithm tag.
  #[inline]
  #[must_use]
  pub const fn comp_alg(self) -> u8 {
    (self.0 & 0x000F) as u8
  }

  /// Extracts the 4-bit encryption algorithm tag.
  #[inline]
  #[must_use]
  pub const fn enc_alg(self) -> u8 {
    ((self.0 >> 4) & 0x000F) as u8
  }

  /// Extracts the 4-bit digest algorithm tag.
  #[inline]
  #[must_use]
  pub const fn digest_alg(self) -> u8 {
    ((self.0 >> 8) & 0x000F) as u8
  }

  /// Extracts the upper 4 needle feature flag bits.
  #[inline]
  #[must_use]
  pub const fn flags(self) -> u16 {
    self.0 & 0xF000
  }

  /// Returns `true` when compressed/encrypted flag bits match non-zero algorithm tags.
  #[inline]
  #[must_use]
  pub const fn is_consistent(self) -> bool {
    let has_comp_flag = (self.0 & NEEDLE_FLAG_COMPRESSED) != 0;
    let has_enc_flag = (self.0 & NEEDLE_FLAG_ENCRYPTED) != 0;
    (self.comp_alg() != 0) == has_comp_flag && (self.enc_alg() != 0) == has_enc_flag
  }
}

#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
pub(super) struct RawNeedleHdrV2 {
  pub(super) blob_id: U64,
  pub(super) raw_len: U32,
  pub(super) stored_len: U32,
  pub(super) alg_flags: U16,
  pub(super) reserved: U16,
  pub(super) crc32c: U32,
}

const _: () = assert!(size_of::<RawNeedleHdrV2>() == NEEDLE_HDR_V2_LEN);

#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct RawPackTrailerV2 {
  magic: [u8; 4],
  ver_align: u8,
  digest_alg: u8,
  flags: U16,
  incompat_flags: U16,
  reserved: U16,
  pack_id: U64,
  entry_n: U32,
  envelope_len: U32,
  index_offset: U64,
  index_crc32c: U32,
  envelope_crc32c: U32,
  content_digest: [u8; 16],
  trailer_crc32c: U32,
}

const _: () = assert!(size_of::<RawPackTrailerV2>() == TRAILER_V2_LEN);

/// Decoded 24-byte `BLPK v2` needle header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NeedleHdrV2 {
  /// Logical blob identifier.
  pub blob_id: u64,
  /// Uncompressed plaintext payload length.
  pub raw_len: u32,
  /// Stored on-disk payload length inside the pack volume.
  pub stored_len: u32,
  /// Per-needle algorithm and feature flags.
  pub alg_flags: NeedleAlgFlags,
  /// CRC32C over needle header bytes `0..20` followed by `stored_len` payload bytes.
  pub crc32c: u32,
}

/// Physical byte span and algorithm descriptor for one `BLPK v2` needle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NeedleSpanV2 {
  /// Byte offset of the 24-byte needle header from the start of the pack volume.
  pub offset: u64,
  /// Uncompressed plaintext length in bytes.
  pub raw_len: u32,
  /// Stored payload length in bytes.
  pub stored_len: u32,
  /// Per-needle algorithm and feature flags.
  pub alg_flags: NeedleAlgFlags,
  /// Header plus stored payload length (`NEEDLE_HDR_V2_LEN + stored_len`).
  pub record_len: u32,
}

/// Validated metadata extracted from the trailing 64 bytes of a `BLPK v2` pack volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackTrailerV2 {
  /// Format version (`VERSION_V2`).
  pub version: u8,
  /// Power-of-two alignment exponent (`align = 1 << align_shift`, `6..=16`).
  pub align_shift: u8,
  /// Package content digest algorithm (`0=None, 1=Blake3-128, 2=Md5, 3=Xxh3-128`).
  pub digest_alg: u8,
  /// Forward-compatible pack feature flags.
  pub flags: u16,
  /// Required feature flags rejected when unknown bits are set.
  pub incompat_flags: u16,
  /// Immutable pack volume identifier.
  pub pack_id: u64,
  /// Number of distinct needles stored in the pack.
  pub entry_n: u32,
  /// Byte length of the optional pack-level envelope tail immediately preceding this trailer.
  pub envelope_len: u32,
  /// Byte offset where the serialized `v2` index section begins.
  pub index_offset: u64,
  /// CRC32C covering the serialized `v2` index section.
  pub index_crc32c: u32,
  /// CRC32C covering the pack-level envelope tail (`0` when `envelope_len == 0`).
  pub envelope_crc32c: u32,
  /// End-to-end 128-bit package content digest.
  pub content_digest: [u8; 16],
}

impl PackTrailerV2 {
  /// Returns the byte alignment (`1 << align_shift`).
  #[inline]
  #[must_use]
  pub const fn align(&self) -> u64 {
    1_u64 << self.align_shift
  }

  fn validate_fields(&self) -> Result<(), Error> {
    if !(MIN_ALIGN_SHIFT..=MAX_ALIGN_SHIFT).contains(&self.align_shift) {
      return Err(Error::InvalidAlignment);
    }
    if (self.incompat_flags & !PACK_INCOMPAT_KNOWN_MASK) != 0 {
      return Err(Error::InvalidFormat);
    }
    if self.digest_alg > MAX_DIGEST_ALG {
      return Err(Error::InvalidFormat);
    }
    if self.digest_alg == 0 {
      if (self.flags & PACK_FLAG_CONTENT_DIGEST) != 0 || self.content_digest != [0_u8; 16] {
        return Err(Error::InvalidFormat);
      }
    } else if (self.flags & PACK_FLAG_CONTENT_DIGEST) == 0 {
      return Err(Error::InvalidFormat);
    }
    if ((self.flags & PACK_FLAG_HAS_ENVELOPE) == 0) != (self.envelope_len == 0) {
      return Err(Error::InvalidFormat);
    }
    if self.envelope_len == 0 && self.envelope_crc32c != 0 {
      return Err(Error::InvalidFormat);
    }
    if (self.incompat_flags & PACK_INCOMPAT_ENVELOPE_REQUIRED) != 0 && self.envelope_len == 0 {
      return Err(Error::InvalidFormat);
    }
    if (self.flags & (PACK_FLAG_COMPRESSED_NEEDLES | PACK_FLAG_ENCRYPTED_NEEDLES)) != 0
      && (self.incompat_flags & PACK_INCOMPAT_NEEDLE_ALG) == 0
    {
      return Err(Error::InvalidFormat);
    }
    if self.entry_n == 0 {
      return Err(Error::InvalidLayout);
    }
    Ok(())
  }

  /// Encodes the `BLPK v2` trailer into a canonical 64-byte little-endian array.
  pub fn encode(&self) -> Result<[u8; TRAILER_V2_LEN], Error> {
    if self.version != VERSION_V2 {
      return Err(Error::UnsupportedVersion);
    }
    self.validate_fields()?;
    let align_code = self.align_shift - MIN_ALIGN_SHIFT;
    let ver_align = (VERSION_V2 << 4) | (align_code & 0x0F);
    let mut raw = RawPackTrailerV2 {
      magic: MAGIC,
      ver_align,
      digest_alg: self.digest_alg,
      flags: U16::new(self.flags),
      incompat_flags: U16::new(self.incompat_flags),
      reserved: U16::ZERO,
      pack_id: U64::new(self.pack_id),
      entry_n: U32::new(self.entry_n),
      envelope_len: U32::new(self.envelope_len),
      index_offset: U64::new(self.index_offset),
      index_crc32c: U32::new(self.index_crc32c),
      envelope_crc32c: U32::new(self.envelope_crc32c),
      content_digest: self.content_digest,
      trailer_crc32c: U32::ZERO,
    };
    let crc_end = TRAILER_V2_LEN - size_of::<U32>();
    let tcrc = crc32c(&raw.as_bytes()[..crc_end]);
    raw.trailer_crc32c = U32::new(tcrc);
    let mut out = [0_u8; TRAILER_V2_LEN];
    out.copy_from_slice(raw.as_bytes());
    Ok(out)
  }

  /// Strictly validates magic, CRC32C, version `2`, alignment, digest/envelope invariants, and `incompat_flags`.
  pub fn decode(raw: &[u8]) -> Result<Self, Error> {
    let hdr = RawPackTrailerV2::ref_from_bytes(raw).map_err(|_| Error::Truncated)?;
    if hdr.magic != MAGIC {
      return Err(Error::InvalidFormat);
    }
    let crc_end = TRAILER_V2_LEN - size_of::<U32>();
    if crc32c(&raw[..crc_end]) != hdr.trailer_crc32c.get() {
      return Err(Error::ChecksumMismatch);
    }
    let version = hdr.ver_align >> 4;
    if version != VERSION_V2 {
      return Err(Error::UnsupportedVersion);
    }
    let align_shift = MIN_ALIGN_SHIFT + (hdr.ver_align & 0x0F);
    if hdr.reserved.get() != 0 {
      return Err(Error::InvalidFormat);
    }
    let trailer = Self {
      version,
      align_shift,
      digest_alg: hdr.digest_alg,
      flags: hdr.flags.get(),
      incompat_flags: hdr.incompat_flags.get(),
      pack_id: hdr.pack_id.get(),
      entry_n: hdr.entry_n.get(),
      envelope_len: hdr.envelope_len.get(),
      index_offset: hdr.index_offset.get(),
      index_crc32c: hdr.index_crc32c.get(),
      envelope_crc32c: hdr.envelope_crc32c.get(),
      content_digest: hdr.content_digest,
    };
    trailer.validate_fields()?;
    Ok(trailer)
  }
}

/// Encodes a 24-byte `BLPK v2` needle header and computes its CRC32C over header + stored payload.
pub fn encode_needle_header_v2(
  blob_id: u64,
  raw_len: u32,
  stored_payload: &[u8],
  alg_flags: NeedleAlgFlags,
) -> Result<([u8; NEEDLE_HDR_V2_LEN], u32), Error> {
  let stored_len = u32::try_from(stored_payload.len()).map_err(|_| Error::LimitExceeded)?;
  let mut raw = RawNeedleHdrV2 {
    blob_id: U64::new(blob_id),
    raw_len: U32::new(raw_len),
    stored_len: U32::new(stored_len),
    alg_flags: U16::new(alg_flags.0),
    reserved: U16::ZERO,
    crc32c: U32::ZERO,
  };
  let mut hasher = Crc32cHasher::new();
  hasher.update(&raw.as_bytes()[..20]);
  hasher.update(stored_payload);
  raw.crc32c = U32::new(hasher.finalize());

  let mut hdr = [0_u8; NEEDLE_HDR_V2_LEN];
  hdr.copy_from_slice(raw.as_bytes());
  Ok((hdr, stored_len))
}

/// Computes the aligned `BLPK v2` needle record length and trailing zero-padding bytes.
pub fn padded_needle_len_v2(stored_len: u32, align_shift: u8) -> Result<(u64, usize), Error> {
  if !(MIN_ALIGN_SHIFT..=MAX_ALIGN_SHIFT).contains(&align_shift) {
    return Err(Error::InvalidAlignment);
  }
  let align = 1_u64 << align_shift;
  let unpadded = (NEEDLE_HDR_V2_LEN as u64)
    .checked_add(u64::from(stored_len))
    .ok_or(Error::LimitExceeded)?;
  let padded = align_up(unpadded, align).ok_or(Error::LimitExceeded)?;
  Ok((padded, (padded - unpadded) as usize))
}
