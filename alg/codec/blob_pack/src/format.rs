//! Canonical binary layout constants, needle span descriptor, bit-packed helpers, and trailer codec.

use alloc::vec::Vec;
use core::mem::size_of;

use crc32c_simd::crc32c;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  little_endian::{U32, U64},
};

use crate::error::Error;

/// Canonical magic bytes at the start of every `PackTrailer`.
pub const MAGIC: [u8; 4] = *b"BLPK";

/// Current canonical pack volume format version (`1..=15`).
pub const VERSION: u8 = 1;

/// Minimum supported alignment exponent (`1 << 6 = 64` bytes).
pub const MIN_ALIGN_SHIFT: u8 = 6;

/// Maximum supported alignment exponent (`1 << 16 = 65536` bytes).
pub const MAX_ALIGN_SHIFT: u8 = 16;

/// Fixed needle header width (`blob_id: u64`, `raw_len: u32`, `crc32c: u32`).
pub const NEEDLE_HDR_LEN: usize = 16;

/// Fixed trailer width appended at the end of every immutable pack volume.
pub const TRAILER_LEN: usize = 34;

/// Sub-header length preceding the embedded `ptr_mph`, `eliasfano`, and packed tables:
/// `mph_len(4) | ef_len(4) | min_raw_len(4) | len_bits(1)`.
pub(crate) const INDEX_HDR_LEN: usize = 13;

/// Physical byte span of one needle inside an immutable pack volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NeedleSpan {
  /// Byte offset of the needle header from the start of the pack volume.
  pub offset: u64,
  /// Unpadded payload length in bytes.
  pub raw_len: u32,
  /// Header plus payload length (`NEEDLE_HDR_LEN + raw_len`) to fetch in one range read.
  pub record_len: u32,
}

/// Validated metadata extracted from the trailing 34 bytes of a pack volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackTrailer {
  /// Format version (`VERSION`, 4-bit field).
  pub version: u8,
  /// Power-of-two alignment exponent (`align = 1 << align_shift`, `6..=16`).
  pub align_shift: u8,
  /// Reserved evolution flags (`0` in `VERSION = 1`).
  pub flags: u8,
  /// Immutable volume identifier.
  pub pack_id: u64,
  /// Number of distinct needles stored in the volume.
  pub entry_n: u32,
  /// Byte offset where the serialized index section begins.
  pub index_offset: u64,
  /// CRC32C checksum covering the serialized index section.
  pub index_crc32c: u32,
}

#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct RawPackTrailer {
  magic: [u8; 4],
  ver_align: u8,
  flags: u8,
  pack_id: U64,
  entry_n: U32,
  index_offset: U64,
  index_crc32c: U32,
  trailer_crc32c: U32,
}

const _: () = assert!(size_of::<RawPackTrailer>() == TRAILER_LEN);

impl PackTrailer {
  /// Returns the byte alignment (`1 << align_shift`).
  #[inline]
  pub const fn align(&self) -> u64 {
    1u64 << self.align_shift
  }

  /// Encodes the trailer into a fixed 34-byte canonical representation.
  pub fn encode(&self) -> [u8; TRAILER_LEN] {
    let align_code = self.align_shift.saturating_sub(MIN_ALIGN_SHIFT) & 0x0F;
    let ver_align = ((self.version & 0x0F) << 4) | align_code;
    let mut raw = RawPackTrailer {
      magic: MAGIC,
      ver_align,
      flags: self.flags,
      pack_id: U64::new(self.pack_id),
      entry_n: U32::new(self.entry_n),
      index_offset: U64::new(self.index_offset),
      index_crc32c: U32::new(self.index_crc32c),
      trailer_crc32c: U32::ZERO,
    };
    let crc_end = TRAILER_LEN - size_of::<U32>();
    let tcrc = crc32c(&raw.as_bytes()[..crc_end]);
    raw.trailer_crc32c = U32::new(tcrc);
    let mut out = [0u8; TRAILER_LEN];
    out.copy_from_slice(raw.as_bytes());
    out
  }

  /// Strictly validates magic, version, flags, alignment, and trailer CRC32C.
  pub fn decode(raw: &[u8]) -> Result<Self, Error> {
    let hdr = RawPackTrailer::ref_from_bytes(raw).map_err(|_| Error::Truncated)?;
    if hdr.magic != MAGIC {
      return Err(Error::InvalidFormat);
    }
    let crc_end = TRAILER_LEN - size_of::<U32>();
    if crc32c(&raw[..crc_end]) != hdr.trailer_crc32c.get() {
      return Err(Error::ChecksumMismatch);
    }
    let version = hdr.ver_align >> 4;
    if version != VERSION {
      return Err(Error::UnsupportedVersion);
    }
    let align_shift = MIN_ALIGN_SHIFT + (hdr.ver_align & 0x0F);
    if !(MIN_ALIGN_SHIFT..=MAX_ALIGN_SHIFT).contains(&align_shift) {
      return Err(Error::InvalidAlignment);
    }
    if hdr.flags != 0 {
      return Err(Error::InvalidFormat);
    }
    let entry_n = hdr.entry_n.get();
    if entry_n == 0 {
      return Err(Error::InvalidLayout);
    }
    Ok(Self {
      version,
      align_shift,
      flags: hdr.flags,
      pack_id: hdr.pack_id.get(),
      entry_n,
      index_offset: hdr.index_offset.get(),
      index_crc32c: hdr.index_crc32c.get(),
    })
  }
}

#[inline]
pub(crate) fn align_up(value: u64, align: u64) -> Option<u64> {
  let mask = align - 1;
  value.checked_add(mask).map(|v| v & !mask)
}

#[inline]
pub(crate) fn read_le_u32(slice: &[u8]) -> Result<u32, Error> {
  let arr: [u8; 4] = slice.try_into().map_err(|_| Error::Truncated)?;
  Ok(u32::from_le_bytes(arr))
}

#[inline]
pub(crate) fn read_le_u64(slice: &[u8]) -> Result<u64, Error> {
  let arr: [u8; 8] = slice.try_into().map_err(|_| Error::Truncated)?;
  Ok(u64::from_le_bytes(arr))
}

#[inline]
pub(crate) const fn slot_bits(entry_n: usize) -> u8 {
  if entry_n <= 1 {
    0
  } else {
    (usize::BITS - (entry_n - 1).leading_zeros()) as u8
  }
}

#[inline]
pub(crate) const fn bits_for_max(max_val: u32) -> u8 {
  if max_val == 0 {
    0
  } else {
    (u32::BITS - max_val.leading_zeros()) as u8
  }
}

#[inline]
pub(crate) fn packed_table_bytes(entry_n: usize, bits: u8) -> Option<usize> {
  if bits == 0 || entry_n == 0 {
    return Some(0);
  }
  entry_n
    .checked_mul(bits as usize)
    .map(|total| total.div_ceil(8))
}

pub(crate) fn append_packed_u32(out: &mut Vec<u8>, vals: impl Iterator<Item = u32>, bits: u8) {
  if bits == 0 {
    return;
  }
  let mut acc = 0u64;
  let mut cnt = 0u8;
  for val in vals {
    acc |= (val as u64) << cnt;
    cnt += bits;
    while cnt >= 8 {
      out.push((acc & 0xFF) as u8);
      acc >>= 8;
      cnt -= 8;
    }
  }
  if cnt > 0 {
    out.push((acc & 0xFF) as u8);
  }
}

#[inline]
pub(crate) fn read_packed_u32(tab: &[u8], idx: usize, bits: u8) -> u32 {
  if bits == 0 {
    return 0;
  }
  let bit_off = idx * (bits as usize);
  let byte_off = bit_off >> 3;
  let shift = (bit_off & 7) as u32;
  let mask = if bits == 32 {
    u64::MAX
  } else {
    (1u64 << bits) - 1
  };
  let mut arr = [0u8; 8];
  if let Some(slice) = tab.get(byte_off..byte_off + 8) {
    arr.copy_from_slice(slice);
  } else if let Some(tail) = tab.get(byte_off..) {
    arr[..tail.len()].copy_from_slice(tail);
  }
  ((u64::from_le_bytes(arr) >> shift) & mask) as u32
}
