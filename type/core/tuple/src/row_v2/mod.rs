//! Compact O(1) row format with optional NULL bitmap, schema-driven fixed/var
//! partitioning, adaptive `u16`/`u32` offset tables, and 13-byte AAD-bound
//! whole-frame CRC32C + 64-bit `xmin` trailer.

mod checksum;
mod decode;
mod encode;

pub use anydb_spi_type::RowKeyAad;
pub use encode::{
  ColSlotLayout, RowFieldLen, RowSchema, dense_row_meta_len, encode_dense_row_layout,
  encode_dense_row_layout_xmin, encode_dense_row_layout_xmin_reserved, encode_row_layout,
  encode_row_layout_reserved, encode_row_layout_xmin, encode_row_layout_xmin_reserved,
  row_header_len,
};

/// Top 3-bit version prefix (`0xA0`) of the compact O(1) row format.
pub const ROW_VERSION: u8 = 0xA0;

const _: () = assert!(ROW_VERSION == 0xA0);
/// Mask extracting the 3-bit version prefix from header byte 0.
pub(crate) const ROW_VERSION_MASK: u8 = 0xE0;
/// Row carries a `ceil(col_cnt / 8)` NULL bitmap (omitted when all non-null).
pub(crate) const FLAG_HAS_NULL: u8 = 0x01;
/// Offsets use 4-byte `u32_le` instead of 2-byte `u16_le`.
pub(crate) const FLAG_BIG_OFF: u8 = 0x02;
/// Row ends with the 13-byte AAD-bound CRC32C + 64-bit `xmin` trailer.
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

/// Fixed byte length of the persistent checksum trailer (`header(1) | crc32c(4) | xmin(8)`).
pub(crate) const CHECKSUM_TRAILER_LEN: usize = anydb_spi_type::ROW_CHECKSUM_TRAILER_LEN;
/// Smallest legal column identifier.
pub(crate) const ID_MIN: i64 = 1;
/// Largest identifier representable in sparse 32-bit self-contained rows.
pub(crate) const ID_MAX: i64 = u32::MAX as i64;
/// Largest identifier representable in 8-bit sparse column id lists.
pub(crate) const SMALL_ID_MAX: i64 = u8::MAX as i64;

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

  /// Whether this frame uses schema-driven fixed/var layout rather than self-contained mode.
  #[inline]
  pub const fn is_schema_dense(&self) -> bool {
    (self.flags & FLAG_SELF_CONTAINED) == 0
  }
}
