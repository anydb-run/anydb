//! Row v2 codec and SQL datum conversion.
//!
//! Encoding writes the TiKV compact value form for every non-null column and
//! a CRC32 trailer, then decoding verifies that trailer before presenting the
//! projected columns. A column absent from the row is filled from
//! [`ColumnMeta::missing_val`](anydb_catalog::ColumnMeta::missing_val), which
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
  str::from_utf8,
};

use anydb_base::{
  ColId, Datum, OwnedDatum, SqlArray, SqlDecimal, SqlInterval, SqlType, apply_numeric_scale,
};
use anydb_catalog::ColumnMeta;
use anydb_tuple::{
  RowFieldLen, RowKeyAad, TupleBuf, VectorFloat32, VectorFloat32Ref, decode_bool_i64,
  decode_comparable_f64, decode_date_wire, decode_v2_i64, decode_v2_u64, encode_date_wire,
  encode_decimal_value, encode_row_layout_reserved, encode_row_layout_xmin_reserved, encode_v2_i64,
  encode_v2_u64, encode_value_f64, row_header_len,
};
pub use decode::{
  DecodedRowXmin, DecodedValueXmin, PreparedRow, RowDecodeCtx, decode_canonical_row, decode_row,
  decode_row_projected, decode_row_projected_with_xmin, decode_row_sparse, decode_row_with_lookup,
  decode_row_with_xmin, parse_prepared_row,
};
use decode::{bytea_datum, int_datum, uint_datum, unpack_timestamp};
use hipstr::LocalHipByt;
use ipnet::IpNet;
use smallvec::SmallVec;
use uuid::Uuid;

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
    OwnedDatum::Date(value) => encode_v2_i64(encode_date_wire(*value), out),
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
      VectorFloat32::from_f32(value)?.encode(out);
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
    | SqlType::Cid
    | SqlType::PgLsn
    | SqlType::Xid8
    | SqlType::Regproc
    | SqlType::Regprocedure
    | SqlType::Regoper
    | SqlType::Regoperator
    | SqlType::Regclass
    | SqlType::Regtype
    | SqlType::Regconfig
    | SqlType::Regdictionary
    | SqlType::Regnamespace
    | SqlType::Regrole
    | SqlType::Regcollation => uint_datum(decode_v2_u64(raw)?, pg_type)?,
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
    SqlType::Date => OwnedDatum::Date(
      decode_date_wire(decode_v2_i64(raw)?).ok_or(Error::CorruptRow("date day count"))?,
    ),
    SqlType::Timestamp | SqlType::TimestampTz => {
      OwnedDatum::Timestamp(unpack_timestamp(decode_v2_i64(raw)?)?)
    }
    SqlType::Time => OwnedDatum::Time(decode_v2_i64(raw)?),
    SqlType::Vector => {
      let mut cursor = raw;
      let vector = VectorFloat32Ref::decode(&mut cursor)?;
      if !cursor.is_empty() {
        return Err(Error::CorruptRow("vector trailing bytes"));
      }
      let value_li = vector
        .as_raw()
        .as_chunks::<4>()
        .0
        .iter()
        .map(|chunk| f32::from_le_bytes(*chunk))
        .collect();
      OwnedDatum::Vector(value_li)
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

/// One decoded Row v2 cell borrowing the source frame whenever possible.
#[derive(Debug, Clone)]
pub enum DecodedCell<'a> {
  /// Value decoded without heap allocation by borrowing from the Row v2 frame.
  Borrowed(Datum<'a>),
  /// Value whose representation requires an owned allocation (`numeric`, `jsonb`, `vector`, `array`).
  Owned(OwnedDatum),
}

/// Decodes one tagless Row v2 column payload, borrowing text and bytea slices
/// directly from `raw` to avoid per-column heap allocations.
pub fn decode_v2_col_borrowed<'a>(raw: &'a [u8], column: &ColumnMeta) -> Result<DecodedCell<'a>> {
  let pg_type = column.pg_type;
  if pg_type.is_array() || pg_type == SqlType::AnyArray {
    return Ok(DecodedCell::Owned(decode_v2_col(raw, pg_type)?));
  }
  let borrowed = match pg_type {
    SqlType::Text
    | SqlType::Name
    | SqlType::Char
    | SqlType::Varchar
    | SqlType::Clob
    | SqlType::Cstring
    | SqlType::Unknown
    | SqlType::Json
    | SqlType::Xml
    | SqlType::MacAddr
    | SqlType::MacAddr8
    | SqlType::Bit
    | SqlType::VarBit
    | SqlType::TsVector
    | SqlType::TsQuery => Datum::Text(from_utf8(raw).map_err(|_| Error::CorruptRow("text payload"))?),
    SqlType::Bpchar => Datum::Text(
      from_utf8(raw)
        .map_err(|_| Error::CorruptRow("text payload"))?
        .trim_end_matches(' '),
    ),
    SqlType::Bytea | SqlType::Raw | SqlType::Blob => Datum::Bytea(raw),
    SqlType::Bool => {
      Datum::Bool(decode_bool_i64(decode_v2_i64(raw)?).ok_or(Error::CorruptRow("bool out of range"))?)
    }
    SqlType::Int1 => Datum::Int1(
      i8::try_from(decode_v2_i64(raw)?).map_err(|_| Error::CorruptRow("int1 out of range"))?,
    ),
    SqlType::Int2 | SqlType::Year => Datum::Int2(
      i16::try_from(decode_v2_i64(raw)?).map_err(|_| Error::CorruptRow("int2 out of range"))?,
    ),
    SqlType::Int4 => Datum::Int4(
      i32::try_from(decode_v2_i64(raw)?).map_err(|_| Error::CorruptRow("int4 out of range"))?,
    ),
    SqlType::Int8 => Datum::Int8(decode_v2_i64(raw)?),
    SqlType::Uint1 => Datum::Uint1(
      u8::try_from(decode_v2_u64(raw)?).map_err(|_| Error::CorruptRow("uint1 out of range"))?,
    ),
    SqlType::Uint2 => Datum::Uint2(
      u16::try_from(decode_v2_u64(raw)?).map_err(|_| Error::CorruptRow("uint2 out of range"))?,
    ),
    SqlType::Uint4 | SqlType::Xid | SqlType::Cid => Datum::Uint4(
      u32::try_from(decode_v2_u64(raw)?).map_err(|_| Error::CorruptRow("uint4 out of range"))?,
    ),
    SqlType::Oid
    | SqlType::Regproc
    | SqlType::Regprocedure
    | SqlType::Regoper
    | SqlType::Regoperator
    | SqlType::Regclass
    | SqlType::Regtype
    | SqlType::Regconfig
    | SqlType::Regdictionary
    | SqlType::Regnamespace
    | SqlType::Regrole
    | SqlType::Regcollation => Datum::Oid(
      u32::try_from(decode_v2_u64(raw)?).map_err(|_| Error::CorruptRow("oid out of range"))?,
    ),
    SqlType::Uint8 | SqlType::Set64 | SqlType::PgLsn | SqlType::Xid8 => {
      Datum::Uint8(decode_v2_u64(raw)?)
    }
    SqlType::Float4 | SqlType::Float8 | SqlType::BinaryFloat | SqlType::BinaryDouble => {
      let chunk: [u8; 8] = raw
        .try_into()
        .map_err(|_| Error::CorruptRow("float v2 payload"))?;
      let value = decode_comparable_f64(u64::from_be_bytes(chunk));
      match pg_type {
        SqlType::Float4 | SqlType::BinaryFloat => Datum::Float4(value as f32),
        _ => Datum::Float8(value),
      }
    }
    SqlType::Int128 => {
      let chunk: [u8; 16] = raw
        .try_into()
        .map_err(|_| Error::CorruptRow("i128 v2 payload"))?;
      Datum::Int128(i128::from_le_bytes(chunk).into())
    }
    SqlType::Uint128 => {
      let chunk: [u8; 16] = raw
        .try_into()
        .map_err(|_| Error::CorruptRow("u128 v2 payload"))?;
      Datum::Uint128(u128::from_le_bytes(chunk).into())
    }
    SqlType::Uuid => Datum::Uuid(Uuid::from_slice(raw).map_err(|_| Error::CorruptRow("uuid"))?),
    SqlType::Date => Datum::Date(
      decode_date_wire(decode_v2_i64(raw)?).ok_or(Error::CorruptRow("date day count"))?,
    ),
    SqlType::Timestamp | SqlType::TimestampTz => {
      Datum::Timestamp(unpack_timestamp(decode_v2_i64(raw)?)?)
    }
    SqlType::Time => Datum::Time(decode_v2_i64(raw)?),
    SqlType::TimeTz => {
      let chunk: [u8; 12] = raw
        .try_into()
        .map_err(|_| Error::CorruptRow("timetz payload"))?;
      let micro = i64::from_be_bytes(
        chunk[0..8]
          .try_into()
          .map_err(|_| Error::CorruptRow("timetz microsecond"))?,
      );
      let offset = i32::from_be_bytes(
        chunk[8..12]
          .try_into()
          .map_err(|_| Error::CorruptRow("timetz offset"))?,
      );
      Datum::TimeTz(micro, offset)
    }
    SqlType::Interval => {
      let chunk: [u8; 16] = raw
        .try_into()
        .map_err(|_| Error::CorruptRow("interval payload"))?;
      let month = i32::from_be_bytes(
        chunk[0..4]
          .try_into()
          .map_err(|_| Error::CorruptRow("interval month"))?,
      );
      let day = i32::from_be_bytes(
        chunk[4..8]
          .try_into()
          .map_err(|_| Error::CorruptRow("interval day"))?,
      );
      let micro = i64::from_be_bytes(
        chunk[8..16]
          .try_into()
          .map_err(|_| Error::CorruptRow("interval microsecond"))?,
      );
      Datum::Interval(SqlInterval { month, day, micro })
    }
    SqlType::Inet | SqlType::Cidr => Datum::Inet(
      from_utf8(raw)
        .ok()
        .and_then(|text| text.parse::<IpNet>().ok())
        .ok_or(Error::CorruptRow("inet payload"))?,
    ),
    _ => {
      let owned = apply_numeric_scale(decode_v2_col(raw, pg_type)?, column.numeric_scale());
      return Ok(DecodedCell::Owned(owned));
    }
  };
  Ok(DecodedCell::Borrowed(borrowed))
}

/// Inline column metadata stack capacity for single-buffer row encoding.
const ENCODE_STACK_CAP: usize = 32;
/// Fixed trailer byte width appended to persistent Row v2 frames.
const PERSISTENT_TRAILER_LEN: usize = 9;
/// Maximum column identifier encodable in the compact Row v2 layout.
const SMALL_ROW_ID_MAX: u32 = u8::MAX as u32;

/// Encodes one row into a pre-sized buffer with reserved header space,
/// avoiding payload shifts and repeated reallocations on the common path.
fn encode_row_into_with_cap(
  value_li: &[(ColId, OwnedDatum)],
  trailer: Option<(u32, RowKeyAad<'_>)>,
  cap_hint: usize,
) -> Result<Vec<u8>> {
  let mut non_null_cnt = 0_usize;
  let mut null_cnt = 0_usize;
  let mut max_id = 0_u32;
  let mut prev_id = 0_u32;
  let mut already_sorted = true;
  for (col_id, value) in value_li {
    let id = col_id.get();
    if id < prev_id {
      already_sorted = false;
    }
    prev_id = id;
    max_id = max_id.max(id);
    if matches!(value, OwnedDatum::Null) {
      null_cnt += 1;
    } else {
      non_null_cnt += 1;
    }
  }
  let est_big = max_id > SMALL_ROW_ID_MAX || cap_hint.saturating_sub(64) > u16::MAX as usize;
  let reserved_head = row_header_len(non_null_cnt, null_cnt, est_big);
  let trailer_len = if trailer.is_some() {
    PERSISTENT_TRAILER_LEN
  } else {
    0
  };
  let min_cap = reserved_head
    .saturating_add(value_li.len().saturating_mul(16))
    .saturating_add(trailer_len);
  let mut out = Vec::with_capacity(cap_hint.max(min_cap));
  out.resize(reserved_head, 0);
  let mut field_li: SmallVec<[RowFieldLen; ENCODE_STACK_CAP]> =
    SmallVec::with_capacity(value_li.len());
  if already_sorted {
    for (col_id, value) in value_li {
      let id = i64::from(col_id.get());
      if matches!(value, OwnedDatum::Null) {
        field_li.push(RowFieldLen::new(id, None));
        continue;
      }
      let start = out.len();
      encode_v2_col(value, &mut out)?;
      field_li.push(RowFieldLen::new(id, Some(out.len() - start)));
    }
  } else {
    let mut sorted: SmallVec<[(u32, &OwnedDatum); ENCODE_STACK_CAP]> =
      SmallVec::with_capacity(value_li.len());
    sorted.extend(value_li.iter().map(|(col_id, value)| (col_id.get(), value)));
    sorted.sort_unstable_by_key(|(col_id, _)| *col_id);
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
  }
  match trailer {
    Some((xmin, aad)) => {
      encode_row_layout_xmin_reserved(&field_li, &mut out, reserved_head, xmin, aad)?
    }
    None => encode_row_layout_reserved(&field_li, &mut out, reserved_head)?,
  }
  Ok(out)
}

/// Encodes one persistent row with `xmin = 0` and the AAD-bound whole-frame CRC32 trailer.
pub fn encode_row(value_li: &[(ColId, OwnedDatum)], aad: RowKeyAad<'_>) -> Result<Vec<u8>> {
  encode_row_xmin(value_li, 0, aad)
}

/// Encodes one persistent row with the writing transaction id and AAD-bound whole-frame CRC32 trailer.
///
/// The frame always sets `FLAG_CHECKSUM` and ends with the fixed nine-byte
/// trailer `header(0x0a) | crc32_le(4) | xmin_le(4)`.
pub fn encode_row_xmin(
  value_li: &[(ColId, OwnedDatum)],
  xmin: u32,
  aad: RowKeyAad<'_>,
) -> Result<Vec<u8>> {
  encode_row_into_with_cap(value_li, Some((xmin, aad)), 0)
}

/// Encodes one persistent row with an initial buffer capacity hint to avoid
/// reallocations when updating an existing row of known size.
pub fn encode_row_xmin_with_cap(
  value_li: &[(ColId, OwnedDatum)],
  xmin: u32,
  aad: RowKeyAad<'_>,
  cap_hint: usize,
) -> Result<Vec<u8>> {
  encode_row_into_with_cap(value_li, Some((xmin, aad)), cap_hint)
}

/// Encodes one plain tail-less row for canonical temporary comparisons.
///
/// Never write the output of this function to persistent storage; pair it
/// strictly with [`decode_canonical_row`].
pub fn encode_canonical_row(value_li: &[(ColId, OwnedDatum)]) -> Result<Vec<u8>> {
  encode_row_into_with_cap(value_li, None, 0)
}

/// Materializes a column missing-row fill value, or `NULL` when none is set.
pub fn default_value(column: &ColumnMeta) -> Result<OwnedDatum> {
  match &column.missing_val {
    Some(OwnedDatum::Text(text)) if column.pg_type == SqlType::Bpchar => {
      Ok(OwnedDatum::Text(text.as_str().trim_end_matches(' ').into()))
    }
    Some(missing) => Ok(missing.clone()),
    None => Ok(OwnedDatum::Null),
  }
}
