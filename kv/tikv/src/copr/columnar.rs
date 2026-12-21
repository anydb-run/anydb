//! Compact columnar storage decoded straight from TiKV `TypeChunk` payloads.
//!
//! Fixed-width columns copy contiguous little-endian payloads directly into
//! native vectors, while variable-width text columns validate UTF-8 once over
//! the contiguous byte slice when possible before copying the buffer. The
//! production DAG path projects these columns directly into `DataChunk` lanes
//! without constructing per-cell `CoprValue` enums or transposing twice.

mod buf;
mod wire;

use core::str::from_utf8;

use anydb_base::SqlDecimal;
use anydb_kv_proto::tipb::{self, FieldType};
use buf::{
  append_bitmap, append_var_buf, bitmap_is_null, drain_bitmap_prefix, drain_var_buf_prefix,
  reverse_bitmap, reverse_var_buf, slice_var_bytes, truncate_bitmap, truncate_var_buf,
};
use hipstr::{LocalHipByt, LocalHipStr};
use wire::{decode_chunk_column, extract_row_meta_handle_li};

use super::{
  CoprValue, TP_BLOB, TP_DATE, TP_DATETIME, TP_DOUBLE, TP_DURATION, TP_FLOAT, TP_JSON,
  TP_LONG_LONG, TP_NEW_DECIMAL, TP_TIMESTAMP, TP_VECTOR_FLOAT32, UNSIGNED_FLAG,
};
use crate::error::{KvError, KvResult};

/// Width of one four-byte fixed chunk cell.
const FIXED_CELL_LEN_4: usize = 4;
/// Width of one eight-byte fixed chunk cell.
const FIXED_CELL_LEN_8: usize = 8;
/// Width of one encoded `MyDecimal` chunk cell.
const DECIMAL_CELL_LEN: usize = 40;

/// One compact typed column decoded from TiKV chunk wire bytes.
///
/// When `null_bitmap` is `Some`, it uses the exact TiKV chunk convention:
/// bit `1` means non-null and bit `0` means SQL `NULL`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum CoprColumnData {
  /// Signed 64-bit integer, duration (micros), date (Unix days), or timestamp (Unix micros).
  Int {
    value_li: Vec<i64>,
    null_bitmap: Option<Vec<u8>>,
  },
  /// Unsigned 64-bit integer.
  Uint {
    value_li: Vec<u64>,
    null_bitmap: Option<Vec<u8>>,
  },
  /// 32-bit IEEE float.
  Float4 {
    value_li: Vec<f32>,
    null_bitmap: Option<Vec<u8>>,
  },
  /// 64-bit IEEE float.
  Float8 {
    value_li: Vec<f64>,
    null_bitmap: Option<Vec<u8>>,
  },
  /// Exact `numeric` value preserving TiKV decimal scale.
  Decimal {
    value_li: Vec<SqlDecimal>,
    null_bitmap: Option<Vec<u8>>,
  },
  /// Fixed-scale decimal coefficient fitting `i64`, precision at most 18.
  Decimal64 {
    value_li: Vec<i64>,
    scale: i16,
    null_bitmap: Option<Vec<u8>>,
  },
  /// Fixed-scale decimal coefficient fitting `i128`, precision at most 38.
  Decimal128 {
    value_li: Vec<i128>,
    scale: i16,
    null_bitmap: Option<Vec<u8>>,
  },
  /// Validated UTF-8 byte stream plus row offset table of length `row_cnt + 1`.
  Text {
    byte_li: Vec<u8>,
    off_li: Vec<u32>,
    null_bitmap: Option<Vec<u8>>,
  },
  /// Raw binary byte stream (`bytea` / `json`) plus row offset table of length `row_cnt + 1`.
  Bytea {
    byte_li: Vec<u8>,
    off_li: Vec<u32>,
    null_bitmap: Option<Vec<u8>>,
  },
  /// Flattened `VectorFloat32` elements plus element offset table of length `row_cnt + 1`.
  Vector {
    value_li: Vec<f32>,
    off_li: Vec<u32>,
    null_bitmap: Option<Vec<u8>>,
  },
}

/// Columnar batch decoded straight from one or more TiKV `TypeChunk` blocks.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CoprColumnChunk {
  row_cnt: usize,
  col_li: Vec<CoprColumnData>,
}

/// Decoded columnar chunk paired with optional row handle metadata.
pub(crate) type DecodedWireChunk = (CoprColumnChunk, Vec<u8>, Vec<u32>);

impl CoprColumnChunk {
  /// Number of rows stored across every column.
  #[inline]
  pub(crate) fn row_cnt(&self) -> usize {
    self.row_cnt
  }

  /// Number of columns stored in this chunk.
  #[inline]
  pub(crate) fn col_cnt(&self) -> usize {
    self.col_li.len()
  }

  /// Borrows one column by ordinal.
  #[inline]
  pub(crate) fn col(&self, index: usize) -> Option<&CoprColumnData> {
    self.col_li.get(index)
  }

  /// Decodes one `tipb::Chunk` in `TypeChunk` wire format straight into columns.
  ///
  /// Returns `(column_chunk, handle_buf, handle_off)` where `handle_buf` and
  /// `handle_off` stay empty when `chunk.row_meta_li` is empty (real TiKV 9).
  pub(crate) fn decode_wire_chunk(
    chunk: &tipb::Chunk,
    field_li: &[FieldType],
  ) -> KvResult<DecodedWireChunk> {
    if chunk.row_data.is_empty() || field_li.is_empty() {
      let row_cnt = chunk.row_meta_li.len();
      let mut col_li = Vec::with_capacity(field_li.len());
      for field in field_li {
        col_li.push(CoprColumnData::all_null(field, row_cnt));
      }
      let (handle_buf, handle_off) = extract_row_meta_handle_li(&chunk.row_meta_li)?;
      return Ok((Self { row_cnt, col_li }, handle_buf, handle_off));
    }

    let mut cursor = chunk.row_data.as_slice();
    let mut col_li = Vec::with_capacity(field_li.len());
    let mut row_cnt = None;
    for field in field_li {
      let (col, col_len) = decode_chunk_column(&mut cursor, field)?;
      match row_cnt {
        Some(expected) if expected != col_len => {
          return Err(KvError::Coprocessor(
            "chunk columns have different row counts",
          ));
        }
        Some(_) => {}
        None => {
          let meta_cnt = chunk.row_meta_li.len();
          if meta_cnt != 0 && meta_cnt != col_len {
            return Err(KvError::Coprocessor("chunk row metadata count mismatch"));
          }
          row_cnt = Some(col_len);
        }
      }
      col_li.push(col);
    }
    let row_cnt = row_cnt.ok_or(KvError::Coprocessor("chunk has no decoded column"))?;
    let (handle_buf, handle_off) = extract_row_meta_handle_li(&chunk.row_meta_li)?;
    Ok((Self { row_cnt, col_li }, handle_buf, handle_off))
  }

  /// Appends another columnar chunk column-by-column without transposing.
  pub(crate) fn append(&mut self, other: Self) -> KvResult<()> {
    if other.row_cnt == 0 {
      if self.col_li.is_empty() {
        self.col_li = other.col_li;
      }
      return Ok(());
    }
    if self.row_cnt == 0 {
      if !self.col_li.is_empty() && self.col_li.len() != other.col_li.len() {
        return Err(KvError::Coprocessor(
          "appended columnar chunk has a different column count",
        ));
      }
      self.row_cnt = other.row_cnt;
      self.col_li = other.col_li;
      return Ok(());
    }
    if self.col_li.len() != other.col_li.len() {
      return Err(KvError::Coprocessor(
        "appended columnar chunk has a different column count",
      ));
    }
    let left_len = self.row_cnt;
    let right_len = other.row_cnt;
    for (left, right) in self.col_li.iter_mut().zip(other.col_li) {
      left.append(right, left_len, right_len)?;
    }
    self.row_cnt = left_len
      .checked_add(right_len)
      .ok_or(KvError::Coprocessor("columnar chunk row count overflow"))?;
    Ok(())
  }

  /// Truncates every column to the first `len` rows.
  pub(crate) fn truncate(&mut self, len: usize) {
    if len >= self.row_cnt {
      return;
    }
    for col in &mut self.col_li {
      col.truncate(len);
    }
    self.row_cnt = len;
  }

  /// Drops the first `len` rows from every column.
  pub(crate) fn drain_prefix(&mut self, len: usize) {
    if len == 0 {
      return;
    }
    if len >= self.row_cnt {
      for col in &mut self.col_li {
        col.clear();
      }
      self.row_cnt = 0;
      return;
    }
    let old_len = self.row_cnt;
    for col in &mut self.col_li {
      col.drain_prefix(len, old_len);
    }
    self.row_cnt = old_len - len;
  }

  /// Reverses the row order of every column in place.
  pub(crate) fn reverse(&mut self) -> KvResult<()> {
    if self.row_cnt < 2 {
      return Ok(());
    }
    let row_cnt = self.row_cnt;
    for col in &mut self.col_li {
      col.reverse(row_cnt)?;
    }
    Ok(())
  }

  /// Exact compact byte footprint retained by every column buffer.
  pub(crate) fn retained_byte(&self) -> usize {
    self
      .col_li
      .iter()
      .fold(0_usize, |acc, col| acc.saturating_add(col.retained_byte()))
  }

  /// Reads one cell as an owned [`CoprValue`].
  pub(crate) fn get_value(&self, col: usize, row: usize) -> Option<CoprValue> {
    if row >= self.row_cnt {
      return None;
    }
    self.col_li.get(col)?.get_value(row)
  }

  /// Lazily transposes this columnar chunk into flat row-major [`CoprValue`]s.
  ///
  /// Only legacy row-oriented callers (`row()` / `row_li_iter()`) invoke this;
  /// `TiKvDagExec` reads the compact column slices directly.
  pub(crate) fn materialize_row_major(&self) -> Vec<CoprValue> {
    let total = self.row_cnt.saturating_mul(self.col_li.len());
    if total == 0 {
      return Vec::new();
    }
    let mut out = Vec::with_capacity(total);
    for row in 0..self.row_cnt {
      for col in &self.col_li {
        out.push(col.get_value(row).unwrap_or(CoprValue::Null));
      }
    }
    out
  }
}

macro_rules! for_each_fixed_col {
  ($col:expr, |$v:ident, $b:ident| $body:expr) => {
    match $col {
      CoprColumnData::Int {
        value_li: $v,
        null_bitmap: $b,
      } => $body,
      CoprColumnData::Uint {
        value_li: $v,
        null_bitmap: $b,
      } => $body,
      CoprColumnData::Float4 {
        value_li: $v,
        null_bitmap: $b,
      } => $body,
      CoprColumnData::Float8 {
        value_li: $v,
        null_bitmap: $b,
      } => $body,
      CoprColumnData::Decimal {
        value_li: $v,
        null_bitmap: $b,
      } => $body,
      CoprColumnData::Decimal64 {
        value_li: $v,
        null_bitmap: $b,
        ..
      } => $body,
      CoprColumnData::Decimal128 {
        value_li: $v,
        null_bitmap: $b,
        ..
      } => $body,
      _ => {}
    }
  };
}

impl CoprColumnData {
  /// Builds an all-null column matching `field` with `row_cnt` rows.
  fn all_null(field: &FieldType, row_cnt: usize) -> Self {
    let null_bitmap = (row_cnt > 0).then(|| vec![0_u8; row_cnt.div_ceil(8)]);
    match field.tp {
      TP_FLOAT => Self::Float4 {
        value_li: vec![0.0; row_cnt],
        null_bitmap,
      },
      TP_DOUBLE => Self::Float8 {
        value_li: vec![0.0; row_cnt],
        null_bitmap,
      },
      TP_NEW_DECIMAL => Self::Decimal64 {
        value_li: vec![0_i64; row_cnt],
        scale: i16::try_from(field.decimal)
          .ok()
          .filter(|scale| (0..=38).contains(scale))
          .unwrap_or(0),
        null_bitmap,
      },
      TP_LONG_LONG | 1 | 2 | 3 | 9 | 13 if field.flag & UNSIGNED_FLAG != 0 => Self::Uint {
        value_li: vec![0_u64; row_cnt],
        null_bitmap,
      },
      TP_LONG_LONG | 1 | 2 | 3 | 9 | 13 | TP_DATE | TP_DURATION | TP_TIMESTAMP | TP_DATETIME => {
        Self::Int {
          value_li: vec![0_i64; row_cnt],
          null_bitmap,
        }
      }
      TP_BLOB | TP_JSON => Self::Bytea {
        byte_li: Vec::new(),
        off_li: vec![0_u32; row_cnt.saturating_add(1)],
        null_bitmap,
      },
      TP_VECTOR_FLOAT32 => Self::Vector {
        value_li: Vec::new(),
        off_li: vec![0_u32; row_cnt.saturating_add(1)],
        null_bitmap,
      },
      _ => Self::Text {
        byte_li: Vec::new(),
        off_li: vec![0_u32; row_cnt.saturating_add(1)],
        null_bitmap,
      },
    }
  }

  /// Borrows the TiKV-convention null bitmap (`bit == 0` is `NULL`).
  #[inline]
  pub(crate) fn null_bitmap(&self) -> Option<&[u8]> {
    match self {
      Self::Int { null_bitmap, .. }
      | Self::Uint { null_bitmap, .. }
      | Self::Float4 { null_bitmap, .. }
      | Self::Float8 { null_bitmap, .. }
      | Self::Decimal { null_bitmap, .. }
      | Self::Decimal64 { null_bitmap, .. }
      | Self::Decimal128 { null_bitmap, .. }
      | Self::Text { null_bitmap, .. }
      | Self::Bytea { null_bitmap, .. }
      | Self::Vector { null_bitmap, .. } => null_bitmap.as_deref(),
    }
  }

  /// Whether `row` is `NULL`.
  #[inline]
  pub(crate) fn is_null(&self, row: usize) -> bool {
    bitmap_is_null(self.null_bitmap(), row)
  }

  /// Compact byte footprint retained by this column.
  fn retained_byte(&self) -> usize {
    let bm = self.null_bitmap().map_or(0, <[u8]>::len);
    let data = match self {
      Self::Int { value_li, .. } => value_li.len().saturating_mul(size_of::<i64>()),
      Self::Uint { value_li, .. } => value_li.len().saturating_mul(size_of::<u64>()),
      Self::Float4 { value_li, .. } => value_li.len().saturating_mul(size_of::<f32>()),
      Self::Float8 { value_li, .. } => value_li.len().saturating_mul(size_of::<f64>()),
      Self::Decimal { value_li, .. } => value_li.len().saturating_mul(size_of::<SqlDecimal>()),
      Self::Decimal64 { value_li, .. } => value_li.len().saturating_mul(size_of::<i64>()),
      Self::Decimal128 { value_li, .. } => value_li.len().saturating_mul(size_of::<i128>()),
      Self::Text {
        byte_li, off_li, ..
      }
      | Self::Bytea {
        byte_li, off_li, ..
      } => byte_li
        .len()
        .saturating_add(off_li.len().saturating_mul(size_of::<u32>())),
      Self::Vector {
        value_li, off_li, ..
      } => value_li
        .len()
        .saturating_mul(size_of::<f32>())
        .saturating_add(off_li.len().saturating_mul(size_of::<u32>())),
    };
    data.saturating_add(bm)
  }

  /// Reads one cell as an owned [`CoprValue`].
  fn get_value(&self, row: usize) -> Option<CoprValue> {
    if self.is_null(row) {
      return Some(CoprValue::Null);
    }
    Some(match self {
      Self::Int { value_li, .. } => CoprValue::Int(*value_li.get(row)?),
      Self::Uint { value_li, .. } => CoprValue::Uint(*value_li.get(row)?),
      Self::Float4 { value_li, .. } => CoprValue::Float(f64::from(*value_li.get(row)?)),
      Self::Float8 { value_li, .. } => CoprValue::Float(*value_li.get(row)?),
      Self::Decimal { value_li, .. } => CoprValue::Decimal(value_li.get(row)?.clone()),
      Self::Decimal64 {
        value_li, scale, ..
      } => CoprValue::Decimal(SqlDecimal::small(
        i128::from(*value_li.get(row)?),
        *scale,
      )),
      Self::Decimal128 {
        value_li, scale, ..
      } => CoprValue::Decimal(SqlDecimal::small(*value_li.get(row)?, *scale)),
      Self::Text {
        byte_li, off_li, ..
      } => {
        let slice = slice_var_bytes(byte_li, off_li, row)?;
        let text = from_utf8(slice).ok()?;
        CoprValue::Text(LocalHipStr::from(text.to_owned()))
      }
      Self::Bytea {
        byte_li, off_li, ..
      } => {
        let slice = slice_var_bytes(byte_li, off_li, row)?;
        CoprValue::Bytea(LocalHipByt::from(slice))
      }
      Self::Vector {
        value_li, off_li, ..
      } => {
        let start = usize::try_from(*off_li.get(row)?).ok()?;
        let end = usize::try_from(*off_li.get(row.checked_add(1)?)?).ok()?;
        CoprValue::Vector(value_li.get(start..end)?.to_vec())
      }
    })
  }

  /// Whether this column belongs to the decimal storage family.
  fn is_decimal(&self) -> bool {
    matches!(self, Self::Decimal { .. } | Self::Decimal64 { .. } | Self::Decimal128 { .. })
  }

  /// Appends `other` onto `self` assuming matching column types.
  fn append(&mut self, other: Self, left_len: usize, right_len: usize) -> KvResult<()> {
    if self.is_decimal() && other.is_decimal() {
      return wire::append_decimal_family(self, other, left_len, right_len);
    }
    macro_rules! append_fixed {
      ($lv:expr, $lb:expr, $rv:expr, $rb:expr) => {{
        $lv.extend($rv);
        append_bitmap($lb, left_len, $rb.as_deref(), right_len);
      }};
    }
    match (self, other) {
      (
        Self::Int {
          value_li: lv,
          null_bitmap: lb,
        },
        Self::Int {
          value_li: rv,
          null_bitmap: rb,
        },
      ) => append_fixed!(lv, lb, rv, rb),
      (
        Self::Uint {
          value_li: lv,
          null_bitmap: lb,
        },
        Self::Uint {
          value_li: rv,
          null_bitmap: rb,
        },
      ) => append_fixed!(lv, lb, rv, rb),
      (
        Self::Float4 {
          value_li: lv,
          null_bitmap: lb,
        },
        Self::Float4 {
          value_li: rv,
          null_bitmap: rb,
        },
      ) => append_fixed!(lv, lb, rv, rb),
      (
        Self::Float8 {
          value_li: lv,
          null_bitmap: lb,
        },
        Self::Float8 {
          value_li: rv,
          null_bitmap: rb,
        },
      ) => append_fixed!(lv, lb, rv, rb),
      (
        Self::Decimal {
          value_li: lv,
          null_bitmap: lb,
        },
        Self::Decimal {
          value_li: rv,
          null_bitmap: rb,
        },
      ) => append_fixed!(lv, lb, rv, rb),
      (
        Self::Text {
          byte_li: lbuf,
          off_li: loff,
          null_bitmap: lb,
        },
        Self::Text {
          byte_li: rbuf,
          off_li: roff,
          null_bitmap: rb,
        },
      )
      | (
        Self::Bytea {
          byte_li: lbuf,
          off_li: loff,
          null_bitmap: lb,
        },
        Self::Bytea {
          byte_li: rbuf,
          off_li: roff,
          null_bitmap: rb,
        },
      ) => {
        append_var_buf(lbuf, loff, &rbuf, &roff)?;
        append_bitmap(lb, left_len, rb.as_deref(), right_len);
      }
      (
        Self::Vector {
          value_li: lv,
          off_li: loff,
          null_bitmap: lb,
        },
        Self::Vector {
          value_li: rv,
          off_li: roff,
          null_bitmap: rb,
        },
      ) => {
        append_var_buf(lv, loff, &rv, &roff)?;
        append_bitmap(lb, left_len, rb.as_deref(), right_len);
      }
      _ => {
        return Err(KvError::Coprocessor(
          "appended columnar chunk has mismatched column types",
        ));
      }
    }
    Ok(())
  }

  /// Truncates this column to the first `len` rows.
  fn truncate(&mut self, len: usize) {
    match self {
      Self::Text {
        byte_li,
        off_li,
        null_bitmap,
      }
      | Self::Bytea {
        byte_li,
        off_li,
        null_bitmap,
      } => {
        truncate_var_buf(byte_li, off_li, len);
        truncate_bitmap(null_bitmap, len);
      }
      Self::Vector {
        value_li,
        off_li,
        null_bitmap,
      } => {
        truncate_var_buf(value_li, off_li, len);
        truncate_bitmap(null_bitmap, len);
      }
      fixed => for_each_fixed_col!(fixed, |v, b| {
        v.truncate(len);
        truncate_bitmap(b, len);
      }),
    }
  }

  /// Clears every element and bitmap.
  fn clear(&mut self) {
    match self {
      Self::Text {
        byte_li,
        off_li,
        null_bitmap,
      }
      | Self::Bytea {
        byte_li,
        off_li,
        null_bitmap,
      } => {
        byte_li.clear();
        off_li.clear();
        *null_bitmap = None;
      }
      Self::Vector {
        value_li,
        off_li,
        null_bitmap,
      } => {
        value_li.clear();
        off_li.clear();
        *null_bitmap = None;
      }
      fixed => for_each_fixed_col!(fixed, |v, b| {
        v.clear();
        *b = None;
      }),
    }
  }

  /// Drops the first `len` rows out of `old_len` rows.
  fn drain_prefix(&mut self, len: usize, old_len: usize) {
    let keep = old_len.saturating_sub(len);
    match self {
      Self::Text {
        byte_li,
        off_li,
        null_bitmap,
      }
      | Self::Bytea {
        byte_li,
        off_li,
        null_bitmap,
      } => {
        drain_var_buf_prefix(byte_li, off_li, len);
        drain_bitmap_prefix(null_bitmap, len, keep);
      }
      Self::Vector {
        value_li,
        off_li,
        null_bitmap,
      } => {
        drain_var_buf_prefix(value_li, off_li, len);
        drain_bitmap_prefix(null_bitmap, len, keep);
      }
      fixed => for_each_fixed_col!(fixed, |v, b| {
        v.drain(..len.min(v.len()));
        drain_bitmap_prefix(b, len, keep);
      }),
    }
  }

  /// Reverses the row order of this column.
  fn reverse(&mut self, row_cnt: usize) -> KvResult<()> {
    match self {
      Self::Text {
        byte_li,
        off_li,
        null_bitmap,
      }
      | Self::Bytea {
        byte_li,
        off_li,
        null_bitmap,
      } => {
        reverse_var_buf(byte_li, off_li, row_cnt)?;
        reverse_bitmap(null_bitmap, row_cnt);
      }
      Self::Vector {
        value_li,
        off_li,
        null_bitmap,
      } => {
        reverse_var_buf(value_li, off_li, row_cnt)?;
        reverse_bitmap(null_bitmap, row_cnt);
      }
      fixed => for_each_fixed_col!(fixed, |v, b| {
        v.reverse();
        reverse_bitmap(b, row_cnt);
      }),
    }
    Ok(())
  }
}
