//! Sparse 4 KiB chunked bitmap layout, field types and bit helpers.
//!
//! A bitmap keeps only its non-zero 4 KiB chunks under `V{ver}D{chunk}`
//! rows. The metadata row carries the logical byte length, so `DEL` still
//! destroys the whole bitmap by draining one `[V{ver}, V{ver + 1})`
//! interval. Bit offset zero is the most significant bit of the first
//! byte, matching Valkey's string bit order.

use anydb_base::{DatabaseId, TenantId};

use crate::{
  Error, Result, ValkeyMeta,
  key::{ByteRange, SubTag, chunk_end, chunk_key, chunk_start, sub_key},
};

/// Logical size of one stored bitmap chunk.
pub const BITMAP_CHUNK_BYTES: usize = 4_096;
/// Number of bits addressed by one stored chunk.
pub const BITMAP_CHUNK_BITS: u64 = (BITMAP_CHUNK_BYTES as u64) * 8;
/// Exclusive upper bound of a bitmap bit offset: 512 MiB of bits.
pub const BITMAP_MAX_BITS: u64 = 512 * 1024 * 1024 * 8;
/// Encoding tag of an external, chunked bitmap.
pub const BITMAP_ENC_EXTERNAL: u8 = 1;
/// Rows read by one page of a bitmap sweep.
pub(crate) const BITMAP_SWEEP_PAGE: u32 = 1_024;

/// Unit of a `BITCOUNT` or `BITPOS` range.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum BitUnit {
  /// Range indexes count whole bytes.
  #[default]
  Byte,
  /// Range indexes count individual bits.
  Bit,
}

/// Bitwise operation applied by `BITOP`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BitOp {
  /// Intersection of every source.
  And,
  /// Union of every source.
  Or,
  /// Exclusive or of every source.
  Xor,
  /// Complement of the single source.
  Not,
}

/// Width and signedness of one `BITFIELD` operand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BitFieldType {
  signed: bool,
  width: u8,
}

impl BitFieldType {
  /// Builds a signed `i1..=i64` or unsigned `u1..=u63` operand type.
  pub fn new(signed: bool, width: u8) -> Result<Self> {
    let valid = if signed {
      (1..=64).contains(&width)
    } else {
      (1..=63).contains(&width)
    };
    if !valid {
      return Err(Error::BadOption);
    }
    Ok(Self { signed, width })
  }

  /// Whether the operand is interpreted as a two's complement integer.
  #[inline]
  #[must_use]
  pub const fn signed(self) -> bool {
    self.signed
  }

  /// Operand width in bits.
  #[inline]
  #[must_use]
  pub const fn width(self) -> u8 {
    self.width
  }

  /// Mask selecting the low `width` bits.
  #[inline]
  pub(crate) fn mask(self) -> u64 {
    if self.width == 64 {
      u64::MAX
    } else {
      (1_u64 << self.width) - 1
    }
  }

  /// Smallest representable value.
  #[inline]
  pub(crate) fn min_value(self) -> i128 {
    if self.signed {
      -(1_i128 << (self.width - 1))
    } else {
      0
    }
  }

  /// Largest representable value.
  #[inline]
  pub(crate) fn max_value(self) -> i128 {
    if self.signed {
      (1_i128 << (self.width - 1)) - 1
    } else {
      (1_i128 << self.width) - 1
    }
  }
}

/// Offset form of one `BITFIELD` operand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BitFieldOffset {
  /// Absolute bit offset.
  Index(u64),
  /// Offset multiplied by the operand width, written as `#offset`.
  Mul(u64),
}

impl BitFieldOffset {
  /// Resolves the absolute bit offset of one operand.
  ///
  /// Both forms must keep the whole field inside the bitmap: the start plus
  /// the width may not exceed the exclusive bit limit, and the `#` multiplier
  /// may not overflow.
  pub(crate) fn bit_offset(self, width: u8) -> Result<u64> {
    let raw = match self {
      Self::Index(value) => value,
      Self::Mul(value) => value
        .checked_mul(u64::from(width))
        .ok_or(Error::BitOffset)?,
    };
    let end = raw.checked_add(u64::from(width)).ok_or(Error::BitOffset)?;
    if end > BITMAP_MAX_BITS {
      return Err(Error::BitOffset);
    }
    Ok(raw)
  }
}

/// Overflow policy of one `BITFIELD` write operand.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum BitOverflow {
  /// Wrap around the width of the operand.
  #[default]
  Wrap,
  /// Clamp to the smallest or largest representable value.
  Sat,
  /// Report a null result and leave the bits untouched.
  Fail,
}

/// One `BITFIELD` operand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BitFieldOp {
  /// Read one field.
  Get {
    /// Field width and signedness.
    kind: BitFieldType,
    /// Field start.
    offset: BitFieldOffset,
  },
  /// Write one field and return its previous value.
  Set {
    /// Field width and signedness.
    kind: BitFieldType,
    /// Field start.
    offset: BitFieldOffset,
    /// Value to store.
    value: i64,
    /// Overflow policy.
    overflow: BitOverflow,
  },
  /// Add to one field and return the resulting value.
  IncrBy {
    /// Field width and signedness.
    kind: BitFieldType,
    /// Field start.
    offset: BitFieldOffset,
    /// Signed increment.
    increment: i64,
    /// Overflow policy.
    overflow: BitOverflow,
  },
}

impl BitFieldOp {
  /// Whether this operand only reads.
  #[inline]
  pub(crate) const fn is_read(self) -> bool {
    matches!(self, Self::Get { .. })
  }

  /// Highest bit touched by this operand, or `None` for a pure read.
  pub(crate) fn last_bit(self) -> Result<Option<u64>> {
    let (kind, offset) = match self {
      Self::Get { .. } => return Ok(None),
      Self::Set { kind, offset, .. } | Self::IncrBy { kind, offset, .. } => (kind, offset),
    };
    let start = offset.bit_offset(kind.width())?;
    Ok(Some(start + u64::from(kind.width()) - 1))
  }
}

/// Builds the `V{ver}D{chunk}` key of one bitmap chunk.
#[must_use]
pub fn bitmap_chunk_key(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  chunk: u32,
) -> Vec<u8> {
  chunk_key(tenant_id, db_id, version, chunk)
}

/// Half-open data row range of one bitmap version.
pub(crate) fn bitmap_data_range(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> ByteRange {
  (
    chunk_start(tenant_id, db_id, version),
    chunk_end(tenant_id, db_id, version),
  )
}

/// Logical prefix shared by every chunk key of one version.
pub(crate) fn bitmap_data_prefix(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> Vec<u8> {
  sub_key(tenant_id, db_id, version, SubTag::Data, b"")
}

/// Whether one metadata row holds an external bitmap.
#[inline]
pub(crate) fn bitmap_is_external(meta: &ValkeyMeta) -> bool {
  meta.encoding_tag() == BITMAP_ENC_EXTERNAL
}

/// Chunk index holding one absolute bit offset.
#[inline]
pub(crate) fn bitmap_chunk_of(bit_offset: u64) -> u32 {
  (bit_offset / BITMAP_CHUNK_BITS) as u32
}

/// Decodes the chunk index trailing a chunk key.
pub(crate) fn bitmap_chunk_index(prefix: &[u8], key: &[u8]) -> Result<u32> {
  let raw = key.strip_prefix(prefix).ok_or(Error::CorruptBitmap)?;
  let bytes: [u8; 4] = raw.try_into().map_err(|_| Error::CorruptBitmap)?;
  Ok(u32::from_be_bytes(bytes))
}

/// Whether a chunk has no set bit and can therefore be dropped.
#[inline]
pub(crate) fn bitmap_chunk_zero(chunk: &[u8]) -> bool {
  chunk.iter().all(|byte| *byte == 0)
}

/// Mask selecting bit positions `first..=last` counted from the MSB.
#[inline]
pub(crate) fn bitmap_bit_mask(first: u32, last: u32) -> u8 {
  let high = 0xFF_u8 >> first;
  let low = 0xFF_u8 << (7 - last);
  high & low
}

/// Counts set bits of one chunk inside the inclusive local bit range.
pub(crate) fn bitmap_count_chunk(chunk: &[u8], first_bit: u64, last_bit: u64) -> u64 {
  let first_byte = (first_bit / 8) as usize;
  let last_byte = (last_bit / 8) as usize;
  let first_lo = (first_bit % 8) as u32;
  let last_hi = (last_bit % 8) as u32;
  chunk
    .iter()
    .enumerate()
    .take(last_byte + 1)
    .skip(first_byte)
    .map(|(pos, byte)| {
      let lo = if pos == first_byte { first_lo } else { 0 };
      let hi = if pos == last_byte { last_hi } else { 7 };
      u64::from((*byte & bitmap_bit_mask(lo, hi)).count_ones())
    })
    .sum()
}

/// Reads one local bit of a chunk.
#[inline]
pub(crate) fn bitmap_chunk_bit(chunk: &[u8], bit: u64) -> bool {
  let byte = chunk.get((bit / 8) as usize).copied().unwrap_or(0);
  byte & (0x80 >> (bit % 8)) != 0
}

/// Writes one local bit of a chunk.
#[inline]
pub(crate) fn bitmap_set_chunk_bit(chunk: &mut [u8], bit: u64, value: bool) {
  let Some(byte) = chunk.get_mut((bit / 8) as usize) else {
    return;
  };
  let mask = 0x80 >> (bit % 8);
  if value {
    *byte |= mask;
  } else {
    *byte &= !mask;
  }
}
