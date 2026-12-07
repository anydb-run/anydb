//! Text and binary protocol result set rows.

use crate::{
  buf::{Reader, read_lenenc_str, write_lenenc_str},
  column::ColumnDefinition41,
  error::{Error, Result},
  value::BinaryValue,
};

/// NULL marker of a text protocol row value.
const TEXT_NULL: u8 = 0xfb;

/// Header byte of a binary protocol row.
const BINARY_ROW_HEADER: u8 = 0x00;

/// Number of reserved bits before the first binary row column.
const BINARY_ROW_BIT_OFFSET: usize = 2;

/// One text protocol result row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TextRow<'a> {
  body: &'a [u8],
  count: usize,
}

impl<'a> TextRow<'a> {
  /// Validates a row body against `count` columns.
  ///
  /// # Errors
  ///
  /// Returns an error for a truncated value or a value count mismatch.
  pub fn decode(body: &'a [u8], count: usize) -> Result<Self> {
    let mut r = Reader::new(body);
    for _ in 0..count {
      read_lenenc_str(&mut r)?;
    }
    r.finish()?;
    Ok(Self { body, count })
  }

  /// Number of columns in the row.
  #[must_use]
  pub fn len(&self) -> usize {
    self.count
  }

  /// Whether the row has no columns.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.count == 0
  }

  /// Iterates over the values in column order.
  #[must_use]
  pub fn value_iter(&self) -> TextValueIter<'a> {
    TextValueIter {
      r: Reader::new(self.body),
      left: self.count,
    }
  }

  /// Reads the value at `index` without scanning the whole row.
  ///
  /// # Errors
  ///
  /// Returns an error for an out-of-range index or a truncated body.
  pub fn get(&self, index: usize) -> Result<Option<&'a [u8]>> {
    if index >= self.count {
      return Err(Error::BadValue("text row column index"));
    }
    let mut r = Reader::new(self.body);
    let mut value = None;
    for _ in 0..=index {
      value = read_lenenc_str(&mut r)?;
    }
    Ok(value)
  }
}

/// Iterator over text protocol row values; `Ok(None)` marks NULL.
#[derive(Debug, Clone)]
pub struct TextValueIter<'a> {
  r: Reader<'a>,
  left: usize,
}

impl<'a> Iterator for TextValueIter<'a> {
  type Item = Result<Option<&'a [u8]>>;

  fn next(&mut self) -> Option<Self::Item> {
    if self.left == 0 {
      return None;
    }
    self.left -= 1;
    Some(read_lenenc_str(&mut self.r))
  }

  fn size_hint(&self) -> (usize, Option<usize>) {
    (self.left, Some(self.left))
  }
}

impl ExactSizeIterator for TextValueIter<'_> {}

/// One binary protocol result row.
#[derive(Debug, Clone, Copy)]
pub struct BinaryRow<'a> {
  bitmap: &'a [u8],
  body: &'a [u8],
  column_li: &'a [ColumnDefinition41<'a>],
}

impl<'a> BinaryRow<'a> {
  /// Validates a row body against the result set columns.
  ///
  /// # Errors
  ///
  /// Returns an error for a missing header, a truncated NULL bitmap or a
  /// truncated value.
  pub fn decode(body: &'a [u8], column_li: &'a [ColumnDefinition41<'a>]) -> Result<Self> {
    let mut r = Reader::new(body);
    if r.u8()? != BINARY_ROW_HEADER {
      return Err(Error::BadValue("binary row header"));
    }
    let bitmap_len = (column_li.len() + BINARY_ROW_BIT_OFFSET).div_ceil(8);
    let bitmap = r.take(bitmap_len)?;
    let body = r.rest();
    let mut values = Reader::new(body);
    for (index, column) in column_li.iter().enumerate() {
      if !is_null(bitmap, index) {
        BinaryValue::decode(column.column_type, column.is_unsigned(), &mut values)?;
      }
    }
    values.finish()?;
    Ok(Self {
      bitmap,
      body,
      column_li,
    })
  }

  /// Number of columns in the row.
  #[must_use]
  pub fn len(&self) -> usize {
    self.column_li.len()
  }

  /// Whether the row has no columns.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.column_li.is_empty()
  }

  /// Whether column `index` is NULL.
  #[must_use]
  pub fn is_null(&self, index: usize) -> bool {
    is_null(self.bitmap, index)
  }

  /// Iterates over the values in column order.
  #[must_use]
  pub fn value_iter(&self) -> BinaryValueIter<'a> {
    BinaryValueIter {
      r: Reader::new(self.body),
      bitmap: self.bitmap,
      column_li: self.column_li,
      index: 0,
    }
  }
}

/// Iterator over binary protocol row values.
#[derive(Debug, Clone)]
pub struct BinaryValueIter<'a> {
  r: Reader<'a>,
  bitmap: &'a [u8],
  column_li: &'a [ColumnDefinition41<'a>],
  index: usize,
}

impl<'a> Iterator for BinaryValueIter<'a> {
  type Item = Result<BinaryValue<'a>>;

  fn next(&mut self) -> Option<Self::Item> {
    let column = self.column_li.get(self.index)?;
    let index = self.index;
    self.index += 1;
    if is_null(self.bitmap, index) {
      return Some(Ok(BinaryValue::Null));
    }
    Some(BinaryValue::decode(
      column.column_type,
      column.is_unsigned(),
      &mut self.r,
    ))
  }

  fn size_hint(&self) -> (usize, Option<usize>) {
    let left = self.column_li.len() - self.index;
    (left, Some(left))
  }
}

impl ExactSizeIterator for BinaryValueIter<'_> {}

fn is_null(bitmap: &[u8], index: usize) -> bool {
  let bit = index + BINARY_ROW_BIT_OFFSET;
  match bitmap.get(bit >> 3) {
    Some(byte) => byte & (1 << (bit & 7)) != 0,
    None => false,
  }
}

/// Encodes one text protocol row.
pub fn encode_text_row(value_li: &[Option<&[u8]>], out: &mut Vec<u8>) {
  for value in value_li {
    match value {
      Some(bytes) => write_lenenc_str(out, bytes),
      None => out.push(TEXT_NULL),
    }
  }
}

/// Encodes one binary protocol row.
///
/// # Errors
///
/// Returns an error when the value count differs from the column count or a
/// value does not match its column type.
pub fn encode_binary_row(
  column_li: &[ColumnDefinition41<'_>],
  value_li: &[BinaryValue<'_>],
  out: &mut Vec<u8>,
) -> Result<()> {
  if column_li.len() != value_li.len() {
    return Err(Error::BadValue("binary row value count"));
  }
  out.push(BINARY_ROW_HEADER);
  let bitmap_len = (column_li.len() + BINARY_ROW_BIT_OFFSET).div_ceil(8);
  let bitmap_start = out.len();
  out.resize(bitmap_start + bitmap_len, 0);
  for (index, (column, value)) in column_li.iter().zip(value_li.iter()).enumerate() {
    if matches!(value, BinaryValue::Null) {
      let bit = index + BINARY_ROW_BIT_OFFSET;
      if let Some(byte) = out.get_mut(bitmap_start + (bit >> 3)) {
        *byte |= 1 << (bit & 7);
      }
      continue;
    }
    value.encode(column.column_type, column.is_unsigned(), out)?;
  }
  Ok(())
}
