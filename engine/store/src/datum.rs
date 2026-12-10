//! Row v2 codec and SQL datum conversion.
//!
//! Encoding writes the TiKV compact value form for every non-null column and
//! a CRC32 trailer, then decoding verifies that trailer before presenting the
//! projected columns. A column absent from the row is filled from
//! [`ColumnMeta::default_val`](anydb_catalog::ColumnMeta::default_val), which
//! is what makes `ADD COLUMN DEFAULT <const>` a zero-rewrite operation.
//!
//! Temporal and decimal columns use the native TiKV Row v2 payloads: a packed
//! MySQL `Time` for `date`/`timestamp`, nanoseconds for `time` and a binary
//! `MyDecimal` for `numeric`. `jsonb` is stored as its validated indexed binary form and the
//! coprocessor guard excludes it from pushdown.

use core::{
  fmt::{self, Write as _},
  result::Result as StdResult,
  str::from_utf8,
};

use anydb_base::{ColId, JsonbDoc, OwnedDatum, SqlArray, SqlDecimal, SqlInterval, SqlType};
use anydb_catalog::{ColumnMeta, TableMeta};
use anydb_tuple::{
  ChecksumSink, Error as AnyDbTupleError, MyTime, NANO_PER_MICRO, RowChecksumSpec, RowColumn,
  RowV2, decode_comparable_f64, decode_duration, decode_my_time, decode_numeric, decode_v2_i64,
  decode_v2_u64, encode_decimal, encode_duration, encode_my_time, encode_row_with_checksum_stream,
  encode_v2_i64, encode_v2_u64, encode_value_f64,
};
use hipstr::{LocalHipByt, LocalHipStr};
use ipnet::IpNet;
use jiff::{Timestamp, tz::TimeZone};
use smallvec::SmallVec;
use uuid::Uuid;

use crate::error::{Error, Result};

/// Microseconds in one day.
const MICRO_PER_DAY: i64 = 86_400_000_000;
/// Local-only textual decimal payload marker (never a valid MyDecimal header).
const LOCAL_DECIMAL_TAG: u8 = 0xFF;
/// Stack capacity of the canonical text form of one typical `numeric`.
const NUMERIC_STACK_CAP: usize = 96;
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
    // TiKV `TP_TIMESTAMP`/`TP_DATE` carry the packed MySQL `Time` in the
    // minimal Row v2 unsigned width, not the Unix epoch offset.
    OwnedDatum::Timestamp(value) => {
      encode_my_time(pack_timestamp(value.as_microsecond())?, out);
    }
    OwnedDatum::Date(value) => {
      encode_my_time(pack_date(*value)?, out);
    }
    // TiKV `TP_DURATION` carries nanoseconds in the minimal signed width.
    OwnedDatum::Time(value) => {
      encode_duration(value.saturating_mul(NANO_PER_MICRO), out);
    }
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
    SqlType::Date => OwnedDatum::Date(unpack_date(decode_my_time(raw)?)?),
    SqlType::Timestamp | SqlType::TimestampTz => {
      OwnedDatum::Timestamp(unpack_timestamp(decode_my_time(raw)?)?)
    }
    SqlType::Time => OwnedDatum::Time(decode_duration(raw)? / NANO_PER_MICRO),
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

/// Interprets a signed datum through the declared type.
fn int_datum(value: i64, pg_type: SqlType) -> Result<OwnedDatum> {
  Ok(match pg_type {
    SqlType::Bool => OwnedDatum::Bool(value != 0),
    SqlType::Int1 => {
      OwnedDatum::Int1(i8::try_from(value).map_err(|_| Error::CorruptRow("int1 out of range"))?)
    }
    SqlType::Int2 => {
      OwnedDatum::Int2(i16::try_from(value).map_err(|_| Error::CorruptRow("int2 out of range"))?)
    }
    SqlType::Int4 => {
      OwnedDatum::Int4(i32::try_from(value).map_err(|_| Error::CorruptRow("int4 out of range"))?)
    }
    SqlType::Year => {
      OwnedDatum::Int2(i16::try_from(value).map_err(|_| Error::CorruptRow("year out of range"))?)
    }
    _ => OwnedDatum::Int8(value),
  })
}

/// Interprets an unsigned datum through the declared type.
fn uint_datum(value: u64, pg_type: SqlType) -> Result<OwnedDatum> {
  Ok(match pg_type {
    SqlType::Uint1 => {
      OwnedDatum::Uint1(u8::try_from(value).map_err(|_| Error::CorruptRow("uint1 out of range"))?)
    }
    SqlType::Uint2 => {
      OwnedDatum::Uint2(u16::try_from(value).map_err(|_| Error::CorruptRow("uint2 out of range"))?)
    }
    SqlType::Uint4 | SqlType::Xid | SqlType::Cid => {
      OwnedDatum::Uint4(u32::try_from(value).map_err(|_| Error::CorruptRow("uint4 out of range"))?)
    }
    SqlType::Oid => {
      OwnedDatum::Oid(u32::try_from(value).map_err(|_| Error::CorruptRow("oid out of range"))?)
    }
    SqlType::Set64 => OwnedDatum::Uint8(value),
    _ => OwnedDatum::Uint8(value),
  })
}

/// Interprets a byte payload through the declared type.
fn bytea_datum(raw: &[u8], pg_type: SqlType) -> Result<OwnedDatum> {
  Ok(match pg_type {
    SqlType::Text
    | SqlType::Name
    | SqlType::Char
    | SqlType::Varchar
    | SqlType::Bpchar
    | SqlType::Clob
    | SqlType::Unknown
    | SqlType::Json
    | SqlType::Bit
    | SqlType::VarBit
    | SqlType::TsVector
    | SqlType::TsQuery => OwnedDatum::Text(LocalHipStr::from(
      from_utf8(raw).map_err(|_| Error::CorruptRow("text payload"))?,
    )),
    SqlType::Bytea | SqlType::Raw | SqlType::Blob => OwnedDatum::Bytea(LocalHipByt::from(raw)),
    SqlType::Uuid => {
      OwnedDatum::Uuid(Uuid::from_slice(raw).map_err(|_| Error::CorruptRow("uuid"))?)
    }
    SqlType::Jsonb => {
      let doc = JsonbDoc::from_raw_bytes(LocalHipByt::from(raw))
        .ok_or(Error::CorruptRow("jsonb payload"))?;
      OwnedDatum::Jsonb(doc)
    }
    SqlType::Inet | SqlType::Cidr => OwnedDatum::Inet(
      from_utf8(raw)
        .ok()
        .and_then(|text| text.parse::<IpNet>().ok())
        .ok_or(Error::CorruptRow("inet payload"))?,
    ),
    // `money` uses the numeric payload; casts and arithmetic treat it that way.
    SqlType::Numeric | SqlType::Money => decode_numeric_datum(raw)?,
    SqlType::TimeTz => {
      let (micro, offset) = split_time_tz(raw)?;
      OwnedDatum::TimeTz(micro, offset)
    }
    SqlType::Interval => {
      let (month, day, micro) = split_interval(raw)?;
      OwnedDatum::Interval(SqlInterval { month, day, micro })
    }
    // Every array type shares the same packed payload.
    ty if ty.is_array() || ty == SqlType::AnyArray => OwnedDatum::Array(
      SqlArray::from_raw_bytes(LocalHipByt::from(raw)).ok_or(Error::CorruptRow("array payload"))?,
    ),
    _ => OwnedDatum::Bytea(raw.into()),
  })
}

/// Packs one `date` into the MySQL `Time` layout TiKV stores.
fn pack_date(days: i32) -> Result<MyTime> {
  let micros = i64::from(days)
    .checked_mul(MICRO_PER_DAY)
    .ok_or(Error::CorruptRow("date out of range"))?;
  pack_micros(micros)
}

/// Packs one `timestamp` into the MySQL `Time` layout TiKV stores.
fn pack_timestamp(micros: i64) -> Result<MyTime> {
  pack_micros(micros)
}

/// Packs Unix microseconds as a UTC MySQL `Time` value.
fn pack_micros(micros: i64) -> Result<MyTime> {
  let stamp =
    Timestamp::from_microsecond(micros).map_err(|_| Error::CorruptRow("temporal value"))?;
  let zoned = stamp.to_zoned_datetime(TimeZone::UTC);
  Ok(MyTime {
    year: u32::try_from(zoned.year()).map_err(|_| Error::CorruptRow("temporal year"))?,
    month: u32::try_from(zoned.month()).map_err(|_| Error::CorruptRow("temporal month"))?,
    day: u32::try_from(zoned.day()).map_err(|_| Error::CorruptRow("temporal day"))?,
    hour: u32::try_from(zoned.hour()).map_err(|_| Error::CorruptRow("temporal hour"))?,
    minute: u32::try_from(zoned.minute()).map_err(|_| Error::CorruptRow("temporal minute"))?,
    second: u32::try_from(zoned.second()).map_err(|_| Error::CorruptRow("temporal second"))?,
    micro: u32::try_from(zoned.subsec_nanosecond() / 1_000)
      .map_err(|_| Error::CorruptRow("temporal microsecond"))?,
  })
}

/// Unpacks one packed `date` into Unix days.
fn unpack_date(time: MyTime) -> Result<i32> {
  time
    .to_unix_day()
    .map_err(|_| Error::CorruptRow("packed date"))
}

/// Unpacks one packed `timestamp` into Unix microseconds.
fn unpack_timestamp(time: MyTime) -> Result<Timestamp> {
  time
    .to_unix_micro()
    .map_err(|_| Error::CorruptRow("packed timestamp"))
    .and_then(|micros| {
      Timestamp::from_microsecond(micros).map_err(|_| Error::CorruptRow("timestamp value"))
    })
}

/// Splits the sixteen-byte interval payload.
fn split_interval(raw: &[u8]) -> Result<(i32, i32, i64)> {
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
  Ok((month, day, micro))
}

/// Splits the twelve-byte `timetz` payload.
fn split_time_tz(raw: &[u8]) -> Result<(i64, i32)> {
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
  Ok((micro, offset))
}

/// Encodes one `numeric` as a TiKV `MyDecimal` payload.
///
/// Non-finite and out-of-range values cannot be represented by `MyDecimal`, are
/// never eligible for TiKV pushdown and stay in the local tagged text form.
fn encode_numeric(value: &SqlDecimal, out: &mut Vec<u8>) -> Result<()> {
  if value.is_nan() || value.is_infinite() {
    push_local_numeric(value, out);
    return Ok(());
  }
  let mut buf = [0_u8; NUMERIC_STACK_CAP];
  if let Ok(text) = stack_text(&mut buf, value)
    && encode_decimal(text, out).is_ok()
  {
    return Ok(());
  }
  // A very wide decimal overflows the stack buffer; retry with a heap buffer
  // before falling back to the lossless local tagged form.
  let mut text_buf = Vec::new();
  value.write_text_bytes(&mut text_buf);
  if encode_decimal(&text_buf, out).is_ok() {
    return Ok(());
  }
  push_local_numeric(value, out);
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

/// Appends the local tagged text form of a non-finite or wide numeric.
fn push_local_numeric(value: &SqlDecimal, out: &mut Vec<u8>) {
  out.push(LOCAL_DECIMAL_TAG);
  value.write_text_bytes(out);
}

/// Decodes one `numeric` payload, accepting the local tagged text fallback.
fn decode_numeric_datum(raw: &[u8]) -> Result<OwnedDatum> {
  if raw.first() == Some(&LOCAL_DECIMAL_TAG) {
    let text = from_utf8(&raw[1..]).map_err(|_| Error::CorruptRow("decimal text payload"))?;
    let value: SqlDecimal = text
      .parse()
      .map_err(|_| Error::CorruptRow("numeric payload"))?;
    return Ok(OwnedDatum::Numeric(value));
  }
  Ok(OwnedDatum::Numeric(decode_numeric(raw)?))
}

/// Inline column metadata stack capacity for single-buffer row encoding.
const ENCODE_STACK_CAP: usize = 32;

/// Payload span of one non-null encoded column.
type EncodeSpan = (i64, usize, usize);

/// Encodes one row in Row Format v2 with a CRC32 trailer using a single payload buffer.
///
/// Column identifiers are variable width inside the tuple codec, so a column
/// above `255` selects the four-byte big-row layout automatically.
pub fn encode_row(value_li: &[(ColId, OwnedDatum)]) -> Result<Vec<u8>> {
  encode_row_meta(value_li, None)
}

/// Encodes one row with the writing transaction id in the extra metadata word.
///
/// `RowV2` stores this word beside the CRC32 trailer, so `xmin` reflects the
/// transaction that wrote the row instead of the reader's snapshot timestamp.
pub fn encode_row_xmin(value_li: &[(ColId, OwnedDatum)], xmin: u32) -> Result<Vec<u8>> {
  encode_row_meta(value_li, Some(xmin))
}

/// Decodes the writing transaction id stored beside a row's CRC32 trailer.
pub fn row_xmin(raw: &[u8]) -> Result<Option<u32>> {
  Ok(RowV2::parse(raw)?.extra())
}

fn encode_row_meta(value_li: &[(ColId, OwnedDatum)], extra: Option<u32>) -> Result<Vec<u8>> {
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
    RowChecksumSpec::new(0, extra),
    |id, raw, sink| {
      let index = type_li
        .binary_search_by_key(&id, |(column_id, _)| *column_id)
        .map_err(|_| AnyDbTupleError::InvalidColumnId(id))?;
      push_checksum_stream_v2(raw, type_li[index].1, sink)
    },
  )?)
}

/// Parsed Row v2 view supporting multi-phase selective column decoding.
pub struct PreparedRow<'a> {
  row: RowV2<'a>,
  meta: &'a TableMeta,
  col_type_by_id: &'a [SqlType],
}

impl<'a> PreparedRow<'a> {
  /// Writing transaction id stored beside the row trailer, if any.
  #[inline]
  pub fn xmin(&self) -> Option<u32> {
    self.row.extra()
  }

  /// Decodes a single column from the parsed row, falling back to NULL or catalog default.
  #[inline]
  pub fn decode_col(&self, col_id: ColId) -> Result<OwnedDatum> {
    let id = i64::from(col_id.get());
    let direct = usize::try_from(id)
      .ok()
      .and_then(|index| self.col_type_by_id.get(index))
      .copied()
      .filter(|kind| *kind != SqlType::Unknown);
    // Resolve the catalog column at most once: the type lookup and the
    // default-value lookup share the same descriptor.
    let (pg_type, column) = match direct {
      Some(pg_type) => (pg_type, None),
      None => {
        let column = column_of(self.meta, col_id)?;
        (column.pg_type, Some(column))
      }
    };
    match self.row.get(id)? {
      Some(value) => decode_v2_col(value, pg_type),
      None if self.row.is_null(id) => Ok(OwnedDatum::Null),
      None => match column {
        Some(column) => default_value(column),
        None => default_value(column_of(self.meta, col_id)?),
      },
    }
  }

  /// Decodes only `slot_li` indices from `projection` directly into `out[slot]`.
  pub fn decode_slot_li(
    &self,
    projection: &[ColId],
    slot_li: &[usize],
    out: &mut [OwnedDatum],
  ) -> Result<()> {
    for &slot in slot_li {
      let Some(&col_id) = projection.get(slot) else {
        continue;
      };
      let value = self.decode_col(col_id)?;
      if let Some(target) = out.get_mut(slot) {
        *target = value;
      }
    }
    Ok(())
  }
}

/// Parses a stored row and optionally verifies its CRC32 checksum.
pub fn parse_prepared_row<'a>(
  raw: &'a [u8],
  meta: &'a TableMeta,
  col_type_by_id: &'a [SqlType],
  verify_checksum: bool,
) -> Result<PreparedRow<'a>> {
  let row = RowV2::parse(raw)?;
  if verify_checksum {
    row.verify_checksum_stream(|id, value, sink| {
      let pg_type = checksum_col_type(meta, col_type_by_id, id)?;
      push_checksum_stream_v2(value, pg_type, sink)
    })?;
  }
  Ok(PreparedRow {
    row,
    meta,
    col_type_by_id,
  })
}

/// Decodes a row, verifying its checksum and filling absent columns from
/// their catalog default.
///
/// The checksum is recomputed from the raw v2 payload slices, so a partial
/// projection never decodes or copies a column the caller did not ask for.
/// Only the requested columns reach [`decode_v2_col`].
pub fn decode_row(
  raw: &[u8],
  projection: &[ColId],
  meta: &TableMeta,
) -> Result<Vec<(ColId, OwnedDatum)>> {
  decode_row_with_lookup_opt(raw, projection, meta, &[], true)
}

/// Decodes selected columns with configurable checksum verification.
pub fn decode_row_with_lookup_opt(
  raw: &[u8],
  projection: &[ColId],
  meta: &TableMeta,
  col_type_by_id: &[SqlType],
  verify_checksum: bool,
) -> Result<Vec<(ColId, OwnedDatum)>> {
  let prepared = parse_prepared_row(raw, meta, col_type_by_id, verify_checksum)?;
  let mut out = Vec::with_capacity(projection.len());
  for &col_id in projection {
    out.push((col_id, prepared.decode_col(col_id)?));
  }
  Ok(out)
}

/// Decoded `(column, value)` pairs plus the row's writing transaction id.
pub type DecodedRowXmin = (Vec<(ColId, OwnedDatum)>, Option<u32>);

/// Decoded dense values plus the row's writing transaction id.
pub type DecodedValueXmin = (Vec<OwnedDatum>, Option<u32>);

/// Decodes selected columns together with the row's writing transaction id.
pub fn decode_row_with_xmin(
  raw: &[u8],
  projection: &[ColId],
  meta: &TableMeta,
  col_type_by_id: &[SqlType],
  verify_checksum: bool,
) -> Result<DecodedRowXmin> {
  let prepared = parse_prepared_row(raw, meta, col_type_by_id, verify_checksum)?;
  let mut out = Vec::with_capacity(projection.len());
  for &col_id in projection {
    out.push((col_id, prepared.decode_col(col_id)?));
  }
  Ok((out, prepared.xmin()))
}

/// Decodes `projection` directly into dense values together with the row's
/// writing transaction id.
pub fn decode_row_projected_with_xmin(
  raw: &[u8],
  projection: &[ColId],
  meta: &TableMeta,
  col_type_by_id: &[SqlType],
  verify_checksum: bool,
) -> Result<DecodedValueXmin> {
  let prepared = parse_prepared_row(raw, meta, col_type_by_id, verify_checksum)?;
  let mut out = Vec::with_capacity(projection.len());
  for &col_id in projection {
    out.push(prepared.decode_col(col_id)?);
  }
  Ok((out, prepared.xmin()))
}

/// Decodes `projection` directly into dense values without intermediate `(ColId, OwnedDatum)` pairs.
///
/// When `projection` is empty and `verify_checksum` is `false`, returns an empty
/// vector immediately without parsing the v2 payload.
pub fn decode_row_projected(
  raw: &[u8],
  projection: &[ColId],
  meta: &TableMeta,
  col_type_by_id: &[SqlType],
  verify_checksum: bool,
) -> Result<Vec<OwnedDatum>> {
  if projection.is_empty() && !verify_checksum {
    return Ok(Vec::new());
  }
  let prepared = parse_prepared_row(raw, meta, col_type_by_id, verify_checksum)?;
  let mut out = Vec::with_capacity(projection.len());
  for &col_id in projection {
    out.push(prepared.decode_col(col_id)?);
  }
  Ok(out)
}

/// Decodes only `decode_slot_li` with configurable checksum verification.
pub fn decode_row_sparse_opt(
  raw: &[u8],
  projection: &[ColId],
  decode_slot_li: &[usize],
  meta: &TableMeta,
  col_type_by_id: &[SqlType],
  verify_checksum: bool,
) -> Result<Vec<OwnedDatum>> {
  let mut out = vec![OwnedDatum::Null; projection.len()];
  if decode_slot_li.is_empty() && !verify_checksum {
    return Ok(out);
  }
  let prepared = parse_prepared_row(raw, meta, col_type_by_id, verify_checksum)?;
  prepared.decode_slot_li(projection, decode_slot_li, &mut out)?;
  Ok(out)
}

/// Looks up one catalog column by identifier.
///
/// `TableMeta::column_li` is declared in ascending `col_id` order, so the
/// lookup is a binary search with no linear fallback.
fn column_of(meta: &TableMeta, col_id: ColId) -> Result<&ColumnMeta> {
  let key = col_id.get();
  meta
    .column_li
    .binary_search_by_key(&key, |column| column.col_id.get())
    .map(|index| &meta.column_li[index])
    .map_err(|_| Error::MissingColumn(col_id))
}

#[inline]
fn checksum_col_type(
  meta: &TableMeta,
  col_type_by_id: &[SqlType],
  id: i64,
) -> StdResult<SqlType, AnyDbTupleError> {
  if id >= 0 {
    let idx = id as usize;
    if let Some(&ty) = col_type_by_id.get(idx)
      && ty != SqlType::Unknown
    {
      return Ok(ty);
    }
  }
  checksum_column(meta, id).map(|col| col.pg_type)
}

/// Streams TiKV's canonical checksum bytes straight into `sink` without heap allocation.
fn push_checksum_stream_v2(
  raw: &[u8],
  pg_type: SqlType,
  sink: &mut ChecksumSink<'_>,
) -> StdResult<(), AnyDbTupleError> {
  if pg_type.is_array() {
    return push_variable(raw, sink);
  }
  match pg_type {
    SqlType::Bool
    | SqlType::Int1
    | SqlType::Int2
    | SqlType::Int4
    | SqlType::Int8
    | SqlType::Year => {
      let value = decode_v2_i64(raw).map_err(|_| AnyDbTupleError::InvalidLength {
        kind: "signed v2 integer",
        actual: raw.len(),
      })?;
      sink.update(&(value as u64).to_le_bytes());
    }
    SqlType::Uint1
    | SqlType::Uint2
    | SqlType::Uint4
    | SqlType::Uint8
    | SqlType::Oid
    | SqlType::Set64
    | SqlType::Xid
    | SqlType::Cid => {
      let value = decode_v2_u64(raw).map_err(|_| AnyDbTupleError::InvalidLength {
        kind: "unsigned v2 integer",
        actual: raw.len(),
      })?;
      sink.update(&value.to_le_bytes());
    }
    SqlType::Float4 | SqlType::Float8 | SqlType::BinaryFloat | SqlType::BinaryDouble => {
      let chunk: [u8; 8] = raw.try_into().map_err(|_| AnyDbTupleError::InvalidLength {
        kind: "float v2 payload",
        actual: raw.len(),
      })?;
      let value = decode_comparable_f64(u64::from_be_bytes(chunk));
      let bit = if value.is_finite() {
        value.to_bits()
      } else {
        0
      };
      sink.update(&bit.to_le_bytes());
    }
    // Packed time and duration payloads already carry the minimal v2 width, so
    // feeding the raw bytes keeps writer and verifier byte-identical.
    SqlType::Date | SqlType::Timestamp | SqlType::TimestampTz | SqlType::Time => {
      sink.update(raw);
    }
    _ => push_variable(raw, sink)?,
  }
  Ok(())
}

/// Streams the length-prefixed canonical form of one variable-length value.
fn push_variable(raw: &[u8], sink: &mut ChecksumSink<'_>) -> StdResult<(), AnyDbTupleError> {
  let len = u32::try_from(raw.len()).map_err(|_| AnyDbTupleError::InvalidLength {
    kind: "column value",
    actual: raw.len(),
  })?;
  sink.update(&len.to_le_bytes());
  sink.update(raw);
  Ok(())
}

/// Looks up the catalog column addressed by one raw row identifier.
///
/// `TableMeta::column_li` is stored in ascending `col_id` order, so the
/// checksum pass does not allocate a lookup table.
fn checksum_column(meta: &TableMeta, id: i64) -> StdResult<&ColumnMeta, AnyDbTupleError> {
  let key = u32::try_from(id).map_err(|_| AnyDbTupleError::InvalidColumnId(id))?;
  meta
    .column_li
    .binary_search_by_key(&key, |column| column.col_id.get())
    .map(|index| &meta.column_li[index])
    .map_err(|_| AnyDbTupleError::InvalidColumnId(id))
}

/// Materializes a column default, or `NULL` when none is configured.
pub fn default_value(column: &ColumnMeta) -> Result<OwnedDatum> {
  match &column.default_val {
    Some(default) => Ok(default.clone()),
    None => Ok(OwnedDatum::Null),
  }
}
