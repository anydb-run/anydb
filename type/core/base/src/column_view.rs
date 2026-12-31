//! Read-only columnar batch view.
//!
//! The SIMD expression kernel only needs to read lanes, null bits and the
//! selected-row mapping, so a batch implementation exposes exactly that here.
//! Writable column containers stay in the executor crate; this trait gives the
//! expression crate zero-copy access to their contiguous lanes without
//! depending on the executor types.

use anydb_spi_type::SqlType;

/// Bits in one validity word.
pub const VIEW_WORD_BIT: usize = 64;

/// Borrowed UTF-8 text payload and offset table indexed by physical row.
pub type TextLane<'a> = (&'a [u8], &'a [u32]);

/// One read-only batch of typed columns.
///
/// Logical rows are the rows an operator currently emits. A sparse selection
/// maps a logical row to a physical lane index through [`Self::physical_row`];
/// a dense batch returns the same index.
pub trait ColumnView {
  /// Number of logical rows.
  fn row_len(&self) -> usize;

  /// Number of columns.
  fn col_len(&self) -> usize;

  /// Declared SQL type of one column.
  fn col_ty(&self, col: usize) -> Option<SqlType>;

  /// Whether one logical cell is SQL `NULL`.
  fn is_null(&self, col: usize, row: usize) -> bool;

  /// Physical lane index of one logical row.
  fn physical_row(&self, row: usize) -> Option<usize> {
    (row < self.row_len()).then_some(row)
  }

  /// Whether logical and physical rows coincide.
  ///
  /// A dense view lets the kernel read whole validity words and contiguous
  /// lane slices at once.
  fn is_dense(&self) -> bool {
    false
  }

  /// Contiguous `int4` lane indexed by physical row.
  fn i32_lane(&self, _col: usize) -> Option<&[i32]> {
    None
  }

  /// Contiguous `int8` lane indexed by physical row.
  fn i64_lane(&self, _col: usize) -> Option<&[i64]> {
    None
  }

  /// Contiguous `float8` lane indexed by physical row.
  fn f64_lane(&self, _col: usize) -> Option<&[f64]> {
    None
  }

  /// Contiguous `float4` lane indexed by physical row.
  fn f32_lane(&self, _col: usize) -> Option<&[f32]> {
    None
  }

  /// Contiguous 64-bit decimal coefficients and scale indexed by physical row.
  fn decimal64_lane(&self, _col: usize) -> Option<(&[i64], i16)> {
    None
  }

  /// Contiguous 128-bit decimal coefficients and scale indexed by physical row.
  fn decimal128_lane(&self, _col: usize) -> Option<(&[i128], i16)> {
    None
  }

  /// Contiguous `date` lane (days since Unix epoch) indexed by physical row.
  fn date_lane(&self, _col: usize) -> Option<&[i32]> {
    None
  }

  /// Contiguous UTF-8 text payload and offset table indexed by physical row.
  fn text_lane(&self, _col: usize) -> Option<TextLane<'_>> {
    None
  }

  /// One `bool` value indexed by physical row.
  fn bool_at(&self, _col: usize, _row: usize) -> Option<bool> {
    None
  }

  /// One `int4` value indexed by physical row.
  fn i32_at(&self, col: usize, row: usize) -> Option<i32> {
    self.i32_lane(col)?.get(row).copied()
  }

  /// One `int8` value indexed by physical row.
  fn i64_at(&self, col: usize, row: usize) -> Option<i64> {
    self.i64_lane(col)?.get(row).copied()
  }

  /// One `float8` value indexed by physical row.
  fn f64_at(&self, col: usize, row: usize) -> Option<f64> {
    self.f64_lane(col)?.get(row).copied()
  }

  /// One `float4` value indexed by physical row.
  fn f32_at(&self, col: usize, row: usize) -> Option<f32> {
    self.f32_lane(col)?.get(row).copied()
  }

  /// Validity words indexed by physical row, or `None` when the column has no
  /// null slot allocated, which means every row is valid.
  fn null_word_li(&self, _col: usize) -> Option<&[u64]> {
    None
  }
}
