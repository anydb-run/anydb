//! Columnar micro-batch storage for fixed-width columns.
//!
//! A [`BatchChunk`] keeps one contiguous native-endian buffer per column, a
//! null bitmap per column and one active-row selection shared by the chunk.
//! The layout is ready for SIMD evaluation over contiguous lanes.

use core::ops::Range;

use jiff::Timestamp;
use roaring::{RoaringBitmap, bitmap::Iter as BitmapIter};
use uuid::Uuid;

use crate::{
  datum::Datum,
  error::{Error, Result},
  sql_type::SqlType,
};

/// Bits in one null-map word.
const WORD_BIT: usize = 64;
/// Largest fixed width accepted by a column buffer.
const MAX_FIXED_WIDTH: usize = 16;

/// Bytes of a fixed-width value, refusing slices shorter than `N`.
fn narrow<const N: usize>(raw: &[u8]) -> Result<[u8; N]> {
  raw
    .try_into()
    .map_err(|_| Error::Batch("column width mismatch"))
}

/// Whether a columnar type has a complete native-endian encoder/decoder pair.
///
/// Types with a fixed width but no wire representation here (`year`, `set64`,
/// the Oracle binary floats) are rejected when the column is created instead of
/// failing later in [`ColumnChunk::push_datum`].
const fn has_fixed_codec(kind: SqlType) -> bool {
  matches!(
    kind,
    SqlType::Bool
      | SqlType::Int1
      | SqlType::Uint1
      | SqlType::Int2
      | SqlType::Uint2
      | SqlType::Int4
      | SqlType::Uint4
      | SqlType::Int8
      | SqlType::Uint8
      | SqlType::Int128
      | SqlType::Uint128
      | SqlType::Float4
      | SqlType::Float8
      | SqlType::Uuid
      | SqlType::Timestamp
      | SqlType::Date
      | SqlType::Time
  )
}

/// Active-row selection for a batch chunk.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum SelVec {
  /// Every row is active.
  #[default]
  All,
  /// Word bitmap; bit `i` selects row `i`.
  Mask(Vec<u64>),
  /// Sparse selection.
  Bitmap(RoaringBitmap),
}

impl SelVec {
  /// Builds a selection from a word bitmap.
  #[inline]
  pub fn from_mask(mask: Vec<u64>) -> Self {
    Self::Mask(mask)
  }

  /// Builds a selection from a roaring bitmap.
  #[inline]
  pub fn from_bitmap(bitmap: RoaringBitmap) -> Self {
    Self::Bitmap(bitmap)
  }

  /// Whether every row is selected.
  #[inline]
  pub const fn is_all(&self) -> bool {
    matches!(self, Self::All)
  }

  /// Iterates over selected rows below `row_len` in ascending order.
  ///
  /// `All` walks the index range, `Mask` jumps over zero words and `Bitmap`
  /// walks only its stored values, so sparse selections cost `O(selected)`
  /// instead of `O(row_len)`.
  pub fn iter(&self, row_len: usize) -> impl Iterator<Item = usize> + '_ {
    match self {
      Self::All => SelIter::All(0..row_len),
      Self::Mask(mask) => SelIter::Mask {
        mask,
        next: 0,
        row_len,
      },
      Self::Bitmap(bitmap) => SelIter::Bitmap {
        iter: bitmap.iter(),
        row_len,
      },
    }
  }

  /// Number of selected rows below `row_len`.
  pub fn count(&self, row_len: usize) -> usize {
    match self {
      Self::All => row_len,
      // `rank` sums container popcounts, so a sparse selection costs
      // O(containers) instead of O(selected rows).
      Self::Bitmap(bitmap) => {
        if row_len == 0 {
          0
        } else if row_len > u32::MAX as usize {
          bitmap.len() as usize
        } else {
          bitmap.rank((row_len - 1) as u32) as usize
        }
      }
      Self::Mask(mask) => {
        let word_len = row_len / WORD_BIT;
        let tail = row_len % WORD_BIT;
        let mut count: usize = mask
          .iter()
          .take(word_len)
          .map(|word| word.count_ones() as usize)
          .sum();
        if tail != 0
          && let Some(word) = mask.get(word_len)
        {
          count += (word & ((1_u64 << tail) - 1)).count_ones() as usize;
        }
        count
      }
    }
  }
}

/// Iterator over the rows selected by a [`SelVec`].
enum SelIter<'a> {
  All(Range<usize>),
  Mask {
    mask: &'a [u64],
    next: usize,
    row_len: usize,
  },
  Bitmap {
    iter: BitmapIter<'a>,
    row_len: usize,
  },
}

impl Iterator for SelIter<'_> {
  type Item = usize;

  fn next(&mut self) -> Option<usize> {
    match self {
      Self::All(range) => range.next(),
      Self::Mask {
        mask,
        next,
        row_len,
      } => {
        while *next < *row_len {
          let word_index = *next / WORD_BIT;
          let word = *mask.get(word_index)?;
          let shifted = word >> (*next % WORD_BIT);
          if shifted != 0 {
            let row = *next + shifted.trailing_zeros() as usize;
            if row >= *row_len {
              return None;
            }
            *next = row + 1;
            return Some(row);
          }
          *next = (word_index + 1) * WORD_BIT;
        }
        None
      }
      Self::Bitmap { iter, row_len } => {
        let row = iter.next()?;
        ((row as usize) < *row_len).then_some(row as usize)
      }
    }
  }
}

/// One contiguous fixed-width column with a null bitmap.
#[derive(Debug, Clone)]
pub struct ColumnChunk {
  kind: SqlType,
  width: usize,
  row_len: usize,
  buf: Vec<u8>,
  null_map: Vec<u64>,
}

impl ColumnChunk {
  /// Creates an empty column for a fixed-width type.
  pub fn new(kind: SqlType) -> Result<Self> {
    let width = kind
      .fixed_width()
      .ok_or(Error::Batch("column type is not fixed width"))?;
    if width > MAX_FIXED_WIDTH {
      return Err(Error::Batch("column width exceeds inline buffer"));
    }
    if !has_fixed_codec(kind) {
      return Err(Error::Batch("column type has no fixed codec"));
    }
    Ok(Self {
      kind,
      width,
      row_len: 0,
      buf: Vec::new(),
      null_map: Vec::new(),
    })
  }

  /// Column type.
  #[inline]
  pub const fn kind(&self) -> SqlType {
    self.kind
  }

  /// Value width in bytes.
  #[inline]
  pub const fn width(&self) -> usize {
    self.width
  }

  /// Number of stored rows.
  #[inline]
  pub const fn row_len(&self) -> usize {
    self.row_len
  }

  /// Whether no row is stored.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.row_len == 0
  }

  /// Contiguous native-endian bytes of every stored row.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    &self.buf
  }

  /// Whether any row is null.
  #[inline]
  pub fn has_null(&self) -> bool {
    !self.null_map.is_empty()
  }

  /// Whether `row` is null.
  pub fn is_null(&self, row: usize) -> bool {
    self
      .null_map
      .get(row / WORD_BIT)
      .is_some_and(|word| word & (1_u64 << (row % WORD_BIT)) != 0)
  }

  /// Raw bytes of one value.
  pub fn raw(&self, row: usize) -> Option<&[u8]> {
    let start = row.checked_mul(self.width)?;
    let end = start.checked_add(self.width)?;
    self.buf.get(start..end)
  }

  /// Appends one raw value.
  pub fn push_raw(&mut self, raw: &[u8]) -> Result<()> {
    if raw.len() != self.width {
      return Err(Error::Batch("column width mismatch"));
    }
    self.buf.extend_from_slice(raw);
    self.row_len += 1;
    Ok(())
  }

  /// Validates that `datum` fits this column without mutating it.
  pub fn check(&self, datum: Datum<'_>) -> Result<()> {
    if !has_fixed_codec(self.kind) {
      return Err(Error::Batch("column type has no fixed codec"));
    }
    if datum.is_null() || datum.sql_type() == Some(self.kind) {
      Ok(())
    } else {
      Err(Error::DatumType)
    }
  }

  /// Appends one value, encoding SQL `NULL` as a set null bit.
  pub fn push_datum(&mut self, datum: Datum<'_>) -> Result<()> {
    if datum.is_null() {
      self.set_null(self.row_len);
      self
        .buf
        .extend_from_slice(&[0_u8; MAX_FIXED_WIDTH][..self.width]);
      self.row_len += 1;
      return Ok(());
    }
    // Encode into a stack scratch first so a rejected datum never leaves a
    // half-written slot.
    let mut scratch = [0_u8; MAX_FIXED_WIDTH];
    encode_fixed(self.kind, datum, &mut scratch[..self.width])?;
    self.buf.extend_from_slice(&scratch[..self.width]);
    self.row_len += 1;
    Ok(())
  }

  /// Decodes one value; a null row yields [`Datum::Null`].
  pub fn get(&self, row: usize) -> Result<Datum<'_>> {
    if row >= self.row_len() {
      return Err(Error::Batch("row out of range"));
    }
    if self.is_null(row) {
      return Ok(Datum::Null);
    }
    let raw = self.raw(row).ok_or(Error::Batch("row out of range"))?;
    decode_fixed(self.kind, raw)
  }

  /// Drops every row while keeping the allocation.
  pub fn clear(&mut self) {
    self.buf.clear();
    self.null_map.clear();
    self.row_len = 0;
  }

  /// Sets the null bit for `row`, growing the bitmap if needed.
  fn set_null(&mut self, row: usize) {
    let word = row / WORD_BIT;
    if self.null_map.len() <= word {
      self.null_map.resize(word + 1, 0);
    }
    self.null_map[word] |= 1_u64 << (row % WORD_BIT);
  }
}

/// A columnar micro-batch with fixed-width columns.
#[derive(Debug, Clone)]
pub struct BatchChunk {
  col_li: Vec<ColumnChunk>,
  row_len: usize,
  sel: SelVec,
}

impl BatchChunk {
  /// Creates an empty chunk with one column per entry in `kind_li`.
  pub fn new(kind_li: &[SqlType]) -> Result<Self> {
    let col_li = kind_li
      .iter()
      .copied()
      .map(ColumnChunk::new)
      .collect::<Result<Vec<_>>>()?;
    Ok(Self {
      col_li,
      row_len: 0,
      sel: SelVec::All,
    })
  }

  /// Number of stored rows.
  #[inline]
  pub const fn row_len(&self) -> usize {
    self.row_len
  }

  /// Number of columns.
  #[inline]
  pub fn col_len(&self) -> usize {
    self.col_li.len()
  }

  /// Column at `index`.
  #[inline]
  pub fn column(&self, index: usize) -> Option<&ColumnChunk> {
    self.col_li.get(index)
  }

  /// Current active-row selection.
  #[inline]
  pub const fn selection(&self) -> &SelVec {
    &self.sel
  }

  /// Replaces the active-row selection.
  #[inline]
  pub fn select(&mut self, sel: SelVec) {
    self.sel = sel;
  }

  /// Appends one row after validating every column type.
  pub fn push_row(&mut self, field_li: &[Datum<'_>]) -> Result<()> {
    if field_li.len() != self.col_li.len() {
      return Err(Error::Batch("row width mismatch"));
    }
    // Validate every column first: a rejected row must not leave the column
    // lengths out of step with `row_len`.
    for (col, datum) in self.col_li.iter().zip(field_li) {
      col.check(*datum)?;
    }
    for (col, datum) in self.col_li.iter_mut().zip(field_li) {
      col.push_datum(*datum)?;
    }
    self.row_len += 1;
    Ok(())
  }

  /// Decodes one value.
  pub fn get(&self, row: usize, col: usize) -> Result<Datum<'_>> {
    if row >= self.row_len {
      return Err(Error::Batch("row out of range"));
    }
    let column = self
      .col_li
      .get(col)
      .ok_or(Error::Batch("column out of range"))?;
    column.get(row)
  }

  /// Iterates over selected rows in ascending order.
  pub fn selected(&self) -> impl Iterator<Item = usize> + '_ {
    self.sel.iter(self.row_len)
  }

  /// Drops every row while keeping the allocations.
  ///
  /// The active-row selection returns to [`SelVec::All`] because it refers to
  /// row indices that no longer exist.
  pub fn clear(&mut self) {
    for column in &mut self.col_li {
      column.clear();
    }
    self.row_len = 0;
    self.sel = SelVec::All;
  }
}

/// Encodes one fixed-width datum into `out`.
fn encode_fixed(kind: SqlType, datum: Datum<'_>, out: &mut [u8]) -> Result<()> {
  match (kind, datum) {
    (SqlType::Bool, Datum::Bool(value)) => out[0] = u8::from(value),
    (SqlType::Int1, Datum::Int1(value)) => out.copy_from_slice(&value.to_ne_bytes()),
    (SqlType::Uint1, Datum::Uint1(value)) => out.copy_from_slice(&value.to_ne_bytes()),
    (SqlType::Int2, Datum::Int2(value)) => out.copy_from_slice(&value.to_ne_bytes()),
    (SqlType::Uint2, Datum::Uint2(value)) => out.copy_from_slice(&value.to_ne_bytes()),
    (SqlType::Int4, Datum::Int4(value)) => out.copy_from_slice(&value.to_ne_bytes()),
    (SqlType::Uint4, Datum::Uint4(value)) => out.copy_from_slice(&value.to_ne_bytes()),
    (SqlType::Int8, Datum::Int8(value)) => out.copy_from_slice(&value.to_ne_bytes()),
    (SqlType::Uint8, Datum::Uint8(value)) => out.copy_from_slice(&value.to_ne_bytes()),
    (SqlType::Int128, Datum::Int128(value)) => out.copy_from_slice(&value.to_ne_bytes()),
    (SqlType::Uint128, Datum::Uint128(value)) => out.copy_from_slice(&value.to_ne_bytes()),
    (SqlType::Float4, Datum::Float4(value)) => out.copy_from_slice(&value.to_ne_bytes()),
    (SqlType::Float8, Datum::Float8(value)) => out.copy_from_slice(&value.to_ne_bytes()),
    (SqlType::Uuid, Datum::Uuid(value)) => out.copy_from_slice(value.as_bytes()),
    (SqlType::Timestamp, Datum::Timestamp(value)) => {
      out.copy_from_slice(&value.as_microsecond().to_ne_bytes());
    }
    (SqlType::Date, Datum::Date(value)) => out.copy_from_slice(&value.to_ne_bytes()),
    (SqlType::Time, Datum::Time(value)) => out.copy_from_slice(&value.to_ne_bytes()),
    _ => return Err(Error::DatumType),
  }
  Ok(())
}

/// Decodes one fixed-width value from `raw`.
fn decode_fixed<'a>(kind: SqlType, raw: &'a [u8]) -> Result<Datum<'a>> {
  let datum = match kind {
    SqlType::Bool => {
      let field = narrow::<1>(raw)?;
      Datum::Bool(field[0] != 0)
    }
    SqlType::Int1 => Datum::Int1(i8::from_ne_bytes(narrow(raw)?)),
    SqlType::Uint1 => Datum::Uint1(u8::from_ne_bytes(narrow(raw)?)),
    SqlType::Int2 => Datum::Int2(i16::from_ne_bytes(narrow(raw)?)),
    SqlType::Uint2 => Datum::Uint2(u16::from_ne_bytes(narrow(raw)?)),
    SqlType::Int4 => Datum::Int4(i32::from_ne_bytes(narrow(raw)?)),
    SqlType::Uint4 => Datum::Uint4(u32::from_ne_bytes(narrow(raw)?)),
    SqlType::Int8 => Datum::Int8(i64::from_ne_bytes(narrow(raw)?)),
    SqlType::Uint8 => Datum::Uint8(u64::from_ne_bytes(narrow(raw)?)),
    SqlType::Int128 => Datum::Int128(i128::from_ne_bytes(narrow(raw)?)),
    SqlType::Uint128 => Datum::Uint128(u128::from_ne_bytes(narrow(raw)?)),
    SqlType::Float4 => Datum::Float4(f32::from_ne_bytes(narrow(raw)?)),
    SqlType::Float8 => Datum::Float8(f64::from_ne_bytes(narrow(raw)?)),
    SqlType::Uuid => Datum::Uuid(Uuid::from_slice(raw).map_err(|_| Error::DatumType)?),
    SqlType::Timestamp => Datum::Timestamp(
      Timestamp::from_microsecond(i64::from_ne_bytes(narrow(raw)?))
        .map_err(|_| Error::DatumType)?,
    ),
    SqlType::Date => Datum::Date(i32::from_ne_bytes(narrow(raw)?)),
    SqlType::Time => Datum::Time(i64::from_ne_bytes(narrow(raw)?)),
    _ => return Err(Error::DatumType),
  };
  Ok(datum)
}
