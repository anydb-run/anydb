//! TiKV row format v2.
//!
//! Persistent frame layout:
//! `version(0x80) | flag | non_null_cnt(u16_le) | null_cnt(u16_le) |
//! non_null_id | null_id | offset_li | value | header(0x0a) | crc32_le(4) |
//! xmin_le(4)`.
//!
//! Small rows store identifiers and offsets as `u8`/`u16_le`; big rows use
//! `u32_le`. Column identifiers start at one. Persistent frames always set
//! `FLAG_CHECKSUM` and authenticate every byte outside the four-byte CRC32
//! field together with the canonical [`RowKeyAad`] (API v2 keyspace and full
//! relative logical row key) using hardware CRC32, keeping the fixed nine-byte
//! trailer unchanged. Plain tail-less frames are restricted to
//! [`RowV2::parse_plain`] and [`encode_row_layout`].

mod checksum;
mod decode;
mod encode;

use anydb_base::KeyspaceId;
pub use encode::{
  RowFieldLen, encode_row_layout, encode_row_layout_reserved, encode_row_layout_xmin,
  encode_row_layout_xmin_reserved, row_header_len,
};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::little_endian::{U16, U32},
};

/// Canonical row identity authenticated as AAD by a persistent row v2 frame.
///
/// Binds the API v2 keyspace and full relative logical row key
/// (`t<phys_table_id>_r[scope]<handle>`) into the trailer CRC32 without
/// widening the nine-byte wire trailer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowKeyAad<'a> {
  /// API v2 keyspace identifier owning the row.
  pub keyspace_id: KeyspaceId,
  /// Full relative logical row key (`t<phys_table_id>_r[scope]<handle>`).
  pub row_key: &'a [u8],
}

impl<'a> RowKeyAad<'a> {
  /// Builds the canonical AAD for one physical row location.
  #[inline]
  pub const fn new(keyspace_id: KeyspaceId, row_key: &'a [u8]) -> Self {
    Self {
      keyspace_id,
      row_key,
    }
  }
}

/// First byte of every v2 row.
pub(crate) const ROW_VERSION: u8 = 0x80;
/// Row uses four-byte identifiers and offsets.
pub(crate) const FLAG_BIG: u8 = 0x01;
/// Row carries a checksum trailer.
pub(crate) const FLAG_CHECKSUM: u8 = 0x02;
/// Every defined flag bit.
pub(crate) const FLAG_MASK: u8 = FLAG_BIG | FLAG_CHECKSUM;
/// Trailer header bit indicating the trailing `xmin` word.
pub(crate) const FLAG_CHECKSUM_EXTRA: u8 = 0x08;
/// Whole-frame CRC32 trailer version (distinct from TiDB's versions 0 and 1).
pub(crate) const CHECKSUM_VERSION: u8 = 2;
/// Fixed trailer header byte: `FLAG_CHECKSUM_EXTRA | CHECKSUM_VERSION`.
pub(crate) const CHECKSUM_HEADER: u8 = FLAG_CHECKSUM_EXTRA | CHECKSUM_VERSION;
/// Fixed byte length of the persistent checksum trailer (`header | crc32 | xmin`).
pub(crate) const CHECKSUM_TRAILER_LEN: usize = 9;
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

/// Fixed nine-byte checksum trailer.
///
/// `header(0x0a) | crc32_le | xmin_le`.
#[derive(Debug, Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
pub(crate) struct RowV2ChecksumTrailer {
  pub header: u8,
  pub crc: U32,
  pub extra: U32,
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
  /// Exact byte length of the validated wire frame.
  byte_len: usize,
  /// Writing transaction id carried by the nine-byte trailer (`0` for plain frames).
  extra: u32,
}

impl RowV2<'_> {
  /// Exact byte length of the validated wire frame.
  #[inline]
  pub const fn byte_len(&self) -> usize {
    self.byte_len
  }

  /// Writing transaction id stored in the persistent trailer (`0` for plain frames).
  #[inline]
  pub const fn extra(&self) -> u32 {
    self.extra
  }
}
