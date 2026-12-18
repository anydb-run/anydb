//! Row v2 codec and SQL datum conversion.
//!
//! Encoding writes the TiKV compact value form for every non-null column and
//! a CRC32 trailer, then decoding verifies that trailer before presenting the
//! projected columns. A column absent from the row is filled from
//! [`ColumnMeta::default_val`](anydb_catalog::ColumnMeta::default_val), which
//! is what makes `ADD COLUMN DEFAULT <const>` a zero-rewrite operation.
//!
//! Temporal and decimal columns use the native TiKV Row v2 payloads: signed
//! Unix days for `date`, Unix microseconds for `timestamp`/`time` and a binary
//! `MyDecimal` for `numeric`. `jsonb` is stored as its validated indexed binary
//! form and the coprocessor guard excludes it from pushdown.

mod decode;

use core::{
  fmt::{self, Write as _},
  result::Result as StdResult,
};

use anydb_base::{ColId, OwnedDatum, SqlArray, SqlDecimal, SqlType};
use anydb_catalog::ColumnMeta;
use anydb_tuple::{
  Error as AnyDbTupleError, RowChecksumSpec, RowColumn, RowFieldLen, RowV2, TupleBuf,
  decode_comparable_f64, decode_v2_i64, decode_v2_u64, encode_decimal_value, encode_row_layout,
  encode_row_with_checksum_stream, encode_v2_i64, encode_v2_u64, encode_value_f64,
};
pub use decode::{
  DecodedRowXmin, DecodedValueXmin, PreparedRow, RowDecodeCtx, decode_row, decode_row_projected,
  decode_row_projected_with_xmin, decode_row_sparse_opt, decode_row_with_lookup_opt,
  decode_row_with_xmin, parse_prepared_row,
};
use decode::{
  bytea_datum, int_datum, push_checksum_stream_v2, uint_datum, unpack_date, unpack_timestamp,
};
use hipstr::LocalHipByt;
use smallvec::SmallVec;

use crate::error::{Error, Result};

/// Stack capacity of the text form of one `inet` / `cidr` value.
const INET_STACK_CAP: usize = 64;

/// Encodes one column value in Row Format v2's tagless payload form.
///
/// TiKV's `TableScanExecutor::process_v2` feeds the raw `values` slice into
/// `write_v2_as_datum`, which expects the type-specific v2 layout rather than
/// the v1 datum tag + payload produced by [`encode_value`]. Integers therefore
/// use the minimal little-endian width selected by their value, floats use the
/// eight-byte `encode_value_f64` form, and variable-length values are raw.
pub fn encode_v2_col(value: &OwnedDatum, out: &mut Vec<u8>) -> Result<()> {
  match value {
    OwnedDatum::Null => return Err(Error::Unsupported("null row value")),
    OwnedDatum::Bool(value) => encode_v2_i64(i64::from(*value), out),
    OwnedDatum::Int1(value) => encode_v2_i64(i64::from(*value), out),
    OwnedDatum::Int2(value) => encode_v2_i64(i64::from(*value), out),
    OwnedDatum::Int4(value) => encode_v2_i64(i64::from(*value), out),
    OwnedDatum::Int8(value) => encode_v2_i64(*value, out),
    OwnedDatum::Uint1(value) => encode_v2_u64(u64::from(*value), out),
    OwnedDatum::Uint2(value) => encode_v2_u64(u64::from(*value), out),
    OwnedDatum::Uint4(value) => encode_v2_u64(u64::from(*value), out),
    OwnedDatum::Uint8(value) => encode_v2_u64(*value, out),
    OwnedDatum::Oid(value) => encode_v2_u64(u64::from(*value), out),
    OwnedDatum::Int128(value) => out.extend_from_slice(&value.get().to_le_bytes()),
    OwnedDatum::Uint128(value) => out.extend_from_slice(&value.get().to_le_bytes()),
    OwnedDatum::Float4(value) => {
      out.extend_from_slice(&encode_value_f64(f64::from(*value)).to_be_bytes());
    }
    OwnedDatum::Float8(value) => {
      out.extend_from_slice(&encode_value_f64(*value).to_be_bytes());
    }
    OwnedDatum::Text(value) => out.extend_from_slice(value.as_bytes()),
    OwnedDatum::Bytea(value) => out.extend_from_slice(value.as_slice()),
    OwnedDatum::Uuid(value) => out.extend_from_slice(value.as_bytes()),
    // Temporal values are plain signed integers in the minimal Row v2 width:
    // Unix days for `date` and Unix microseconds for `timestamp`/`time`. The
    // integer form keeps BC years and the `i32::MIN`/`i32::MAX` date infinity
    // sentinels representable, and matches the i64 form used by index keys.
    OwnedDatum::Timestamp(value) => encode_v2_i64(value.as_microsecond(), out),
    OwnedDatum::Date(value) => encode_v2_i64(date_to_wire(*value), out),
    OwnedDatum::Time(value) => encode_v2_i64(*value, out),
    OwnedDatum::TimeTz(value, offset) => {
      out.extend_from_slice(&value.to_be_bytes());
      out.extend_from_slice(&offset.to_be_bytes());
    }
    OwnedDatum::Interval(value) => {
      out.extend_from_slice(&value.month.to_be_bytes());
      out.extend_from_slice(&value.day.to_be_bytes());
      out.extend_from_slice(&value.micro.to_be_bytes());
    }
    OwnedDatum::Vector(value) => {
      let dim = u32::try_from(value.len())
        .map_err(|_| Error::Unsupported("vector dimension is too large"))?;
      out.extend_from_slice(&dim.to_le_bytes());
      for element in value {
        out.extend_from_slice(&element.to_le_bytes());
      }
    }
    OwnedDatum::Jsonb(value) => out.extend_from_slice(value.as_bytes()),
    OwnedDatum::Inet(value) => {
      let mut buf = [0_u8; INET_STACK_CAP];
      match stack_text(&mut buf, value) {
        Ok(text) => out.extend_from_slice(text),
        Err(_) => out.extend_from_slice(value.to_string().as_bytes()),
      }
    }
    OwnedDatum::Numeric(value) => encode_numeric(value, out)?,
    OwnedDatum::Array(value) => out.extend_from_slice(value.as_bytes()),
  }
  Ok(())
}

/// Decodes one tagless Row Format v2 column payload.
pub fn decode_v2_col(raw: &[u8], pg_type: SqlType) -> Result<OwnedDatum> {
  if pg_type.is_array() {
    return Ok(OwnedDatum::Array(
      SqlArray::from_raw_bytes(LocalHipByt::from(raw)).ok_or(Error::CorruptRow("array payload"))?,
    ));
  }
  Ok(match pg_type {
    SqlType::Bool
    | SqlType::Int1
    | SqlType::Int2
    | SqlType::Int4
    | SqlType::Int8
    | SqlType::Year => int_datum(decode_v2_i64(raw)?, pg_type)?,
    SqlType::Uint1
    | SqlType::Uint2
    | SqlType::Uint4
    | SqlType::Uint8
    | SqlType::Oid
    | SqlType::Set64
    | SqlType::Xid
    | SqlType::Cid => uint_datum(decode_v2_u64(raw)?, pg_type)?,
    SqlType::Float4 | SqlType::Float8 | SqlType::BinaryFloat | SqlType::BinaryDouble => {
      let chunk: [u8; 8] = raw
        .try_into()
        .map_err(|_| Error::CorruptRow("float v2 payload"))?;
      let value = decode_comparable_f64(u64::from_be_bytes(chunk));
      match pg_type {
        SqlType::Float4 | SqlType::BinaryFloat => OwnedDatum::Float4(value as f32),
        _ => OwnedDatum::Float8(value),
      }
    }
    SqlType::Date => OwnedDatum::Date(unpack_date(decode_v2_i64(raw)?)?),
    SqlType::Timestamp | SqlType::TimestampTz => {
      OwnedDatum::Timestamp(unpack_timestamp(decode_v2_i64(raw)?)?)
    }
    SqlType::Time => OwnedDatum::Time(decode_v2_i64(raw)?),
    SqlType::Vector => {
      let dim = raw
        .get(..4)
        .and_then(|chunk| <[u8; 4]>::try_from(chunk).ok())
        .map(u32::from_le_bytes)
        .ok_or(Error::CorruptRow("vector dimension"))? as usize;
      let data = raw.get(4..).ok_or(Error::CorruptRow("vector payload"))?;
      if data.len() != dim.saturating_mul(4) {
        return Err(Error::CorruptRow("vector length mismatch"));
      }
      let mut out = Vec::with_capacity(dim);
      for chunk in data.as_chunks::<4>().0 {
        out.push(f32::from_le_bytes(*chunk));
      }
      OwnedDatum::Vector(out)
    }
    SqlType::Int128 => {
      let chunk: [u8; 16] = raw
        .try_into()
        .map_err(|_| Error::CorruptRow("i128 v2 payload"))?;
      OwnedDatum::Int128(i128::from_le_bytes(chunk).into())
    }
    SqlType::Uint128 => {
      let chunk: [u8; 16] = raw
        .try_into()
        .map_err(|_| Error::CorruptRow("u128 v2 payload"))?;
      OwnedDatum::Uint128(u128::from_le_bytes(chunk).into())
    }
    _ => bytea_datum(raw, pg_type)?,
  })
}

/// Maps a `date` day count onto the signed wire value.
///
/// `i32::MAX`/`i32::MIN` are the PostgreSQL infinity sentinels, promoted to the
/// matching `i64` extremes so a finite day count can never collide with them.
#[inline]
const fn date_to_wire(days: i32) -> i64 {
  if days == i32::MAX {
    i64::MAX
  } else if days == i32::MIN {
    i64::MIN
  } else {
    days as i64
  }
}

/// Append-only adapter letting `TupleBuf` encoders reuse a caller's buffer tail.
struct AppendTupleBuf<'a> {
  out: &'a mut Vec<u8>,
  start: usize,
}

impl TupleBuf for AppendTupleBuf<'_> {
  #[inline]
  fn clear(&mut self) {
    self.out.truncate(self.start);
  }

  #[inline]
  fn reserve(&mut self, additional: usize) {
    self.out.reserve(additional);
  }

  #[inline]
  fn push(&mut self, byte: u8) {
    self.out.push(byte);
  }

  #[inline]
  fn extend_from_slice(&mut self, raw: &[u8]) {
    self.out.extend_from_slice(raw);
  }

  #[inline]
  fn as_mut_slice(&mut self) -> &mut [u8] {
    &mut self.out[self.start..]
  }
}

/// Encodes one `numeric` with the shared self-describing binary decimal form.
///
/// [`encode_decimal_value`] covers finite wide values as well as `NaN` and
/// `±Infinity`, so no second local payload marker exists.
fn encode_numeric(value: &SqlDecimal, out: &mut Vec<u8>) -> Result<()> {
  let start = out.len();
  let mut buf = AppendTupleBuf { out, start };
  if let Err(err) = encode_decimal_value(value, &mut buf) {
    buf.clear();
    return Err(err.into());
  }
  Ok(())
}

/// Stack writer turning one `Display` value into borrowed bytes.
struct SliceWriter<'a> {
  buf: &'a mut [u8],
  len: usize,
}

impl<'a> SliceWriter<'a> {
  /// Wraps one stack buffer.
  #[inline]
  const fn new(buf: &'a mut [u8]) -> Self {
    Self { buf, len: 0 }
  }

  /// Written prefix of the buffer.
  #[inline]
  fn finish(self) -> &'a [u8] {
    &self.buf[..self.len]
  }
}

impl fmt::Write for SliceWriter<'_> {
  fn write_str(&mut self, text: &str) -> fmt::Result {
    let end = self.len.checked_add(text.len()).ok_or(fmt::Error)?;
    let slot = self.buf.get_mut(self.len..end).ok_or(fmt::Error)?;
    slot.copy_from_slice(text.as_bytes());
    self.len = end;
    Ok(())
  }
}

/// Formats one value into a stack buffer without a heap allocation.
fn stack_text<'a>(buf: &'a mut [u8], value: &impl fmt::Display) -> StdResult<&'a [u8], fmt::Error> {
  let mut writer = SliceWriter::new(buf);
  write!(&mut writer, "{value}")?;
  Ok(writer.finish())
}

/// Inline column metadata stack capacity for single-buffer row encoding.
const ENCODE_STACK_CAP: usize = 32;

/// Payload span of one non-null encoded column.
type EncodeSpan = (i64, usize, usize);

/// Row v2 header flag marking the presence of a trailing metadata/checksum word.
const ROW_FLAG_CHECKSUM: u8 = 0x02;

/// Nine-byte trailer header (`version = 1 | has_extra = 0b1000`) for `xmin`-only rows.
///
/// Hot DML paths write `xmin` without computing an unconsumed CRC32 trailer;
/// readers that request checksum verification still check version-0 trailers
/// written by [`encode_row_checked`].
pub(super) const XMIN_TRAILER_HEADER: u8 = 0b1001;

/// Encodes one row in Row Format v2 without a checksum trailer, reserving
/// `extra_cap` trailing bytes for an optional trailer.
fn encode_row_into_plain(value_li: &[(ColId, OwnedDatum)], extra_cap: usize) -> Result<Vec<u8>> {
  let mut sorted: SmallVec<[(u32, &OwnedDatum); ENCODE_STACK_CAP]> =
    SmallVec::with_capacity(value_li.len());
  sorted.extend(value_li.iter().map(|(col_id, value)| (col_id.get(), value)));
  if !sorted.is_sorted_by_key(|(col_id, _)| *col_id) {
    sorted.sort_unstable_by_key(|(col_id, _)| *col_id);
  }
  let mut out = Vec::with_capacity(value_li.len().saturating_mul(16).saturating_add(extra_cap));
  let mut field_li: SmallVec<[RowFieldLen; ENCODE_STACK_CAP]> =
    SmallVec::with_capacity(sorted.len());
  for &(col_id, value) in &sorted {
    let id = i64::from(col_id);
    if matches!(value, OwnedDatum::Null) {
      field_li.push(RowFieldLen::new(id, None));
      continue;
    }
    let start = out.len();
    encode_v2_col(value, &mut out)?;
    field_li.push(RowFieldLen::new(id, Some(out.len() - start)));
  }
  encode_row_layout(&field_li, &mut out)?;
  Ok(out)
}

/// Encodes one row in Row Format v2 without a checksum trailer.
///
/// This is the standard TiKV row layout written by every DML path: a narrow
/// row stays inside the 255-byte `write` CF inline value, and no per-row
/// metadata is charged. Column identifiers are variable width inside the
/// tuple codec, so a column above `255` selects the big-row layout
/// automatically. Values are encoded once into their final buffer.
pub fn encode_row(value_li: &[(ColId, OwnedDatum)]) -> Result<Vec<u8>> {
  encode_row_into_plain(value_li, 0)
}

/// Encodes one row with a five-byte CRC32 trailer.
///
/// Checksums are opt-in: every ordinary DML write uses [`encode_row_xmin`], so
/// this form is reserved for callers that explicitly want TiKV's row-level
/// integrity trailer.
pub fn encode_row_checked(value_li: &[(ColId, OwnedDatum)]) -> Result<Vec<u8>> {
  encode_row_meta(value_li, RowChecksumSpec::new(0, None))
}

/// Encodes one row with the writing transaction id in the extra metadata word.
///
/// Streams the row layout into a single buffer and appends the nine-byte `xmin`
/// trailer directly, without a second row copy, per-column binary search, or
/// unconsumed CRC32 calculation.
pub fn encode_row_xmin(value_li: &[(ColId, OwnedDatum)], xmin: u32) -> Result<Vec<u8>> {
  let mut out = encode_row_into_plain(value_li, 9)?;
  if let Some(flag) = out.get_mut(1) {
    *flag |= ROW_FLAG_CHECKSUM;
  }
  let xmin_bytes = xmin.to_le_bytes();
  out.extend_from_slice(&[
    XMIN_TRAILER_HEADER,
    0,
    0,
    0,
    0,
    xmin_bytes[0],
    xmin_bytes[1],
    xmin_bytes[2],
    xmin_bytes[3],
  ]);
  Ok(out)
}

/// Decodes the writing transaction id stored beside a row's CRC32 trailer.
pub fn row_xmin(raw: &[u8]) -> Result<Option<u32>> {
  Ok(RowV2::parse(raw)?.extra())
}

fn encode_row_meta(value_li: &[(ColId, OwnedDatum)], spec: RowChecksumSpec) -> Result<Vec<u8>> {
  let mut payload_buf = Vec::with_capacity(value_li.len().saturating_mul(16));
  let mut span_li: SmallVec<[EncodeSpan; ENCODE_STACK_CAP]> =
    SmallVec::with_capacity(value_li.len());
  let mut type_li: SmallVec<[(i64, SqlType); ENCODE_STACK_CAP]> =
    SmallVec::with_capacity(value_li.len());
  for (col_id, value) in value_li {
    let id = i64::from(col_id.get());
    if matches!(value, OwnedDatum::Null) {
      span_li.push((id, usize::MAX, 0));
      continue;
    }
    let start = payload_buf.len();
    encode_v2_col(value, &mut payload_buf)?;
    let end = payload_buf.len();
    let ty = value
      .as_datum()
      .sql_type()
      .ok_or(Error::CorruptRow("datum without a SQL type"))?;
    span_li.push((id, start, end));
    type_li.push((id, ty));
  }
  let mut col_li: SmallVec<[RowColumn<'_>; ENCODE_STACK_CAP]> =
    SmallVec::with_capacity(span_li.len());
  for &(id, start, end) in &span_li {
    let slice = if start == usize::MAX {
      None
    } else {
      Some(&payload_buf[start..end])
    };
    col_li.push(RowColumn::new(id, slice));
  }
  if !type_li.is_sorted_by_key(|(id, _)| *id) {
    type_li.sort_unstable_by_key(|(id, _)| *id);
  }
  Ok(encode_row_with_checksum_stream(
    &col_li,
    spec,
    |id, raw, sink| {
      let index = type_li
        .binary_search_by_key(&id, |(column_id, _)| *column_id)
        .map_err(|_| AnyDbTupleError::InvalidColumnId(id))?;
      push_checksum_stream_v2(raw, type_li[index].1, sink)
    },
  )?)
}

/// Materializes a column default, or `NULL` when none is configured.
pub fn default_value(column: &ColumnMeta) -> Result<OwnedDatum> {
  match &column.default_val {
    Some(default) => Ok(default.clone()),
    None => Ok(OwnedDatum::Null),
  }
}
