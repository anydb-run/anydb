//! TiKV row format v2.
//!
//! Header layout:
//! `version(0x80) | flag | non_null_cnt(u16_le) | null_cnt(u16_le) |
//! non_null_id | null_id | offset_li | value | [checksum]`.
//!
//! Small rows store identifiers and offsets as `u8`/`u16_le`; big rows use
//! `u32_le`. Column identifiers start at one. A checksum trailer is either
//! `header(1) | crc32_le(4)` or `header(1) | crc32_le(4) | extra_crc32_le(4)`.

mod checksum;
mod decode;
mod encode;

pub use checksum::ChecksumSink;
pub use encode::{
  RowFieldLen, encode_row, encode_row_into, encode_row_layout, encode_row_with_checksum_stream,
};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::little_endian::{U16, U32},
};

/// Inline capacity of the encoder column tables.
pub(crate) const COL_INLINE_CNT: usize = 32;

/// One non-null column while encoding.
pub(crate) type ColumnPair<'a> = (i64, &'a [u8]);

/// First byte of every v2 row.
pub(crate) const ROW_VERSION: u8 = 0x80;
/// Row uses four-byte identifiers and offsets.
pub(crate) const FLAG_BIG: u8 = 0x01;
/// Row carries a checksum trailer.
pub(crate) const FLAG_CHECKSUM: u8 = 0x02;
/// Every defined flag bit.
pub(crate) const FLAG_MASK: u8 = FLAG_BIG | FLAG_CHECKSUM;
/// Largest identifier representable by a small row.
pub(crate) const SMALL_ID_MAX: i64 = u8::MAX as i64;
/// Smallest legal column identifier.
pub(crate) const ID_MIN: i64 = 1;
/// Largest identifier representable by a big row.
pub(crate) const ID_MAX: i64 = u32::MAX as i64;

/// Fixed six-byte row v2 header.
///
/// `version | flag | non_null_cnt(u16_le) | null_cnt(u16_le)`.
#[derive(Debug, Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
pub(crate) struct RowV2Header {
  pub version: u8,
  pub flag: u8,
  pub non_null_cnt: U16,
  pub null_cnt: U16,
}

/// Five-byte checksum trailer.
///
/// `header | crc32_le`.
#[derive(Debug, Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
pub(crate) struct RowV2ChecksumTrailer {
  pub header: u8,
  pub crc: U32,
}

/// Nine-byte checksum trailer with the optional metadata word.
///
/// `header | crc32_le | extra_le`.
#[derive(Debug, Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
pub(crate) struct RowV2ChecksumTrailerExtra {
  pub header: u8,
  pub crc: U32,
  pub extra: U32,
}

/// One column supplied to the encoder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowColumn<'a> {
  /// Column identifier, at least one.
  pub id: i64,
  /// Compact v2 datum payload, or `None` for SQL `NULL`.
  pub value: Option<&'a [u8]>,
}

impl<'a> RowColumn<'a> {
  /// Builds a column entry.
  #[inline]
  pub const fn new(id: i64, value: Option<&'a [u8]>) -> Self {
    Self { id, value }
  }
}

/// One cell returned by `RowV2::visit_col_li`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowCell<'a> {
  /// Non-null encoded value.
  Value(&'a [u8]),
  /// Column explicitly stored as SQL `NULL`.
  Null,
  /// Column absent from the row.
  Absent,
}

/// Checksum trailer requested by the encoder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowChecksumSpec {
  /// Three-bit format version.
  pub version: u8,
  /// Optional second CRC32 stored in the nine-byte trailer.
  pub extra: Option<u32>,
}

impl RowChecksumSpec {
  /// Builds a checksum request; the encoder rejects versions above seven.
  #[inline]
  pub const fn new(version: u8, extra: Option<u32>) -> Self {
    Self { version, extra }
  }
}

/// A parsed row v2 payload.
#[derive(Debug, Clone, Copy)]
pub struct RowV2<'a> {
  /// Whether identifiers and offsets are four bytes wide.
  big: bool,
  /// Number of non-null columns.
  non_null_cnt: usize,
  /// Raw non-null identifier list.
  non_null_id: &'a [u8],
  /// Raw null identifier list.
  null_id: &'a [u8],
  /// Raw cumulative offset list.
  offset_raw: &'a [u8],
  /// Compact value payload.
  value: &'a [u8],
  /// CRC32 trailer value, when present.
  checksum: Option<u32>,
  /// Extra metadata word carried by the nine-byte trailer.
  extra: u32,
  /// Whether the trailer carried the extra metadata word.
  has_extra: bool,
}

impl RowV2<'_> {
  /// Optional metadata stored beside the CRC32, such as the writing `xmin`.
  #[inline]
  pub const fn extra(&self) -> Option<u32> {
    if self.has_extra {
      Some(self.extra)
    } else {
      None
    }
  }
}
