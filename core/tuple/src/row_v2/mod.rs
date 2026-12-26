//! Compact O(1) row format with optional NULL bitmap, schema-driven fixed/var
//! partitioning, adaptive `u16`/`u32` offset tables, and 13-byte AAD-bound
//! whole-frame CRC32 + 64-bit `xmin` trailer.

mod checksum;
mod decode;
mod encode;

use anydb_spi_type::KeyspaceId;
pub use encode::{
  ColSlotLayout, RowFieldLen, RowSchema, dense_row_meta_len, encode_dense_row_layout,
  encode_dense_row_layout_xmin, encode_dense_row_layout_xmin_reserved, encode_row_layout,
  encode_row_layout_reserved, encode_row_layout_xmin, encode_row_layout_xmin_reserved,
  row_header_len,
};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::little_endian::{U32, U64},
};

/// Canonical row identity authenticated as AAD by a persistent row frame.
///
/// Binds the keyspace and full relative logical row key into the trailer CRC32
/// without widening the wire trailer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowKeyAad<'a> {
  /// Keyspace identifier owning the row.
  pub keyspace_id: KeyspaceId,
  /// Full relative logical row key.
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

/// Top 3-bit version prefix (`0xA0`) of the compact O(1) row format.
pub(crate) const ROW_VERSION: u8 = 0xA0;
/// Mask extracting the 3-bit version prefix from header byte 0.
pub(crate) const ROW_VERSION_MASK: u8 = 0xE0;
/// Row carries a `ceil(col_cnt / 8)` NULL bitmap (omitted when all non-null).
pub(crate) const FLAG_HAS_NULL: u8 = 0x01;
/// Offsets use 4-byte `u32_le` instead of 2-byte `u16_le`.
pub(crate) const FLAG_BIG_OFF: u8 = 0x02;
/// Row ends with the 13-byte AAD-bound CRC32 + 64-bit `xmin` trailer.
pub(crate) const FLAG_CHECKSUM: u8 = 0x04;
/// Self-contained mode (`1`) vs schema-driven dense fixed/var partition (`0`).
pub(crate) const FLAG_SELF_CONTAINED: u8 = 0x08;
/// Self-contained row carries an explicit sorted `col_id` array (`0` = dense `1..=col_cnt`).
pub(crate) const FLAG_SPARSE_IDS: u8 = 0x10;
/// Every defined flag bit in header byte 0.
pub(crate) const FLAG_MASK: u8 =
  FLAG_HAS_NULL | FLAG_BIG_OFF | FLAG_CHECKSUM | FLAG_SELF_CONTAINED | FLAG_SPARSE_IDS;
/// Extended `col_cnt` sentinel in header byte 1 followed by `u16_le`.
pub(crate) const EXT_COL_CNT_SENTINEL: u8 = 0xFF;

/// Fixed trailer header byte (`FLAG_CHECKSUM_EXTRA | version(2)`).
pub(crate) const CHECKSUM_HEADER: u8 = 0x0A;
/// Fixed byte length of the persistent checksum trailer (`header(1) | crc32(4) | xmin(8)`).
pub(crate) const CHECKSUM_TRAILER_LEN: usize = 13;
/// Smallest legal column identifier.
pub(crate) const ID_MIN: i64 = 1;
/// Largest identifier representable in sparse 32-bit self-contained rows.
pub(crate) const ID_MAX: i64 = u32::MAX as i64;
/// Largest identifier representable in 8-bit sparse column id lists.
pub(crate) const SMALL_ID_MAX: i64 = u8::MAX as i64;

/// Fixed 13-byte checksum trailer: `header(0x0a) | crc32_le(4) | xmin_le(8)`.
#[derive(Debug, Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
pub(crate) struct RowV2ChecksumTrailer {
  pub header: u8,
  pub crc: U32,
  pub extra: U64,
}

/// One cell returned by row visit iterators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowCell<'a> {
  /// Non-null encoded value.
  Value(&'a [u8]),
  /// Column explicitly stored as SQL `NULL`.
  Null,
  /// Column absent from the row.
  Absent,
}

/// A parsed compact O(1) row payload (either schema-driven dense or self-contained).
#[derive(Debug, Clone, Copy)]
pub struct RowV2<'a> {
  /// Header flags (`FLAG_*`).
  flags: u8,
  /// Number of columns stored in this row (`0..=65535`).
  col_cnt: usize,
  /// Optional NULL bitmap (`ceil(col_cnt / 8)` bytes, empty when `FLAG_HAS_NULL` is clear).
  null_bitmap: &'a [u8],
  /// Optional explicit column ID width (`1` or `4`) when `FLAG_SPARSE_IDS` is set.
  id_wide: bool,
  /// Optional sorted column ID array when `FLAG_SPARSE_IDS` is set.
  id_raw: &'a [u8],
  /// Fixed-width section in dense schema mode (empty in self-contained mode).
  fixed_raw: &'a [u8],
  /// Offset table (`u16_le` or `u32_le`) for variable columns (dense) or all columns (self-contained).
  offset_raw: &'a [u8],
  /// Value payload (variable section in dense mode; full value section in self-contained mode).
  value: &'a [u8],
  /// Exact byte length of the validated wire frame.
  byte_len: usize,
  /// 64-bit writing transaction id (`TSO`) carried by the 13-byte trailer (`0` for plain frames).
  extra: u64,
}

impl RowV2<'_> {
  /// Exact byte length of the validated wire frame.
  #[inline]
  pub const fn byte_len(&self) -> usize {
    self.byte_len
  }

  /// 64-bit writing transaction id (`TSO`) stored in the persistent trailer (`0` for plain frames).
  #[inline]
  pub const fn extra(&self) -> u64 {
    self.extra
  }

  /// Number of column slots stored in this row header.
  #[inline]
  pub const fn stored_col_cnt(&self) -> usize {
    self.col_cnt
  }

  /// Whether this frame uses schema-driven fixed/var layout rather than self-contained mode.
  #[inline]
  pub const fn is_schema_dense(&self) -> bool {
    (self.flags & FLAG_SELF_CONTAINED) == 0
  }
}
