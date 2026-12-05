//! Row v2 codec and SQL datum conversion.
//!
//! Encoding writes the TiKV compact value form for every non-null column and
//! a CRC32 trailer, then decoding verifies that trailer before presenting the
//! projected columns. A column absent from the row is filled from
//! [`ColumnMeta::default_val`](anydb_catalog::ColumnMeta::default_val), which
//! is what makes `ADD COLUMN DEFAULT <const>` a zero-rewrite operation.

use core::{result::Result as StdResult, str::from_utf8};

use anydb_base::{ColId, OwnedDatum, PgArray, PgInterval, PgNumeric, SqlType};
use anydb_catalog::{ColumnMeta, TableMeta};
use anydb_tuple::{
  ChecksumSink, Error as AnyDbTupleError, RowChecksumSpec, RowColumn, RowV2, decode_comparable_f64,
  encode_row_with_checksum_stream, encode_value_f64,
};
use hipstr::{LocalHipByt, LocalHipStr};
use ipnet::IpNet;
use jiff::Timestamp;
use smallvec::SmallVec;
use uuid::Uuid;

use crate::error::{Error, Result};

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
    OwnedDatum::Bool(value) => push_v2_signed(i64::from(*value), out),
    OwnedDatum::Int1(value) => push_v2_signed(i64::from(*value), out),
    OwnedDatum::Int2(value) => push_v2_signed(i64::from(*value), out),
    OwnedDatum::Int4(value) => push_v2_signed(i64::from(*value), out),
    OwnedDatum::Int8(value) => push_v2_signed(*value, out),
    OwnedDatum::Uint1(value) => push_v2_unsigned(u64::from(*value), out),
    OwnedDatum::Uint2(value) => push_v2_unsigned(u64::from(*value), out),
    OwnedDatum::Uint4(value) => push_v2_unsigned(u64::from(*value), out),
    OwnedDatum::Uint8(value) => push_v2_unsigned(*value, out),
    OwnedDatum::Oid(value) => push_v2_unsigned(u64::from(*value), out),
    OwnedDatum::Int128(value) => out.extend_from_slice(&value.to_le_bytes()),
    OwnedDatum::Uint128(value) => out.extend_from_slice(&value.to_le_bytes()),
    OwnedDatum::Float4(value) => {
      out.extend_from_slice(&encode_value_f64(f64::from(*value)).to_be_bytes());
    }
    OwnedDatum::Float8(value) => {
      out.extend_from_slice(&encode_value_f64(*value).to_be_bytes());
    }
    OwnedDatum::Text(value) => out.extend_from_slice(value.as_bytes()),
    OwnedDatum::Bytea(value) => out.extend_from_slice(value.as_slice()),
    OwnedDatum::Uuid(value) => out.extend_from_slice(value.as_bytes()),
    OwnedDatum::Timestamp(value) => push_v2_signed(value.as_microsecond(), out),
    OwnedDatum::Date(value) => push_v2_signed(i64::from(*value), out),
    OwnedDatum::Time(value) => push_v2_signed(*value, out),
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
    OwnedDatum::Jsonb(value) => out.extend_from_slice(value.as_slice()),
    OwnedDatum::Inet(value) => out.extend_from_slice(value.to_string().as_bytes()),
    OwnedDatum::Numeric(value) => value.write_text_bytes(out),
    OwnedDatum::Array(value) => out.extend_from_slice(value.as_bytes()),
  }
  Ok(())
}

/// Decodes one tagless Row Format v2 column payload.
pub fn decode_v2_col(raw: &[u8], pg_type: SqlType) -> Result<OwnedDatum> {
  Ok(match pg_type {
    SqlType::Bool
    | SqlType::Int1
    | SqlType::Int2
    | SqlType::Int4
    | SqlType::Int8
    | SqlType::Date
    | SqlType::Time
    | SqlType::Timestamp
    | SqlType::TimestampTz => int_datum(decode_v2_i64(raw)?, pg_type)?,
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Oid => {
      uint_datum(decode_v2_u64(raw)?, pg_type)?
    }
    SqlType::Float4 | SqlType::Float8 => {
      let chunk: [u8; 8] = raw
        .try_into()
        .map_err(|_| Error::CorruptRow("float v2 payload"))?;
      let value = decode_comparable_f64(u64::from_be_bytes(chunk));
      if pg_type == SqlType::Float4 {
        OwnedDatum::Float4(value as f32)
      } else {
        OwnedDatum::Float8(value)
      }
    }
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
      OwnedDatum::Int128(i128::from_le_bytes(chunk))
    }
    SqlType::Uint128 => {
      let chunk: [u8; 16] = raw
        .try_into()
        .map_err(|_| Error::CorruptRow("u128 v2 payload"))?;
      OwnedDatum::Uint128(u128::from_le_bytes(chunk))
    }
    _ => bytea_datum(raw, pg_type)?,
  })
}

/// Appends the minimal signed v2 integer width used by TiKV.
fn push_v2_signed(value: i64, out: &mut Vec<u8>) {
  if let Ok(value) = i8::try_from(value) {
    out.push(value as u8);
  } else if let Ok(value) = i16::try_from(value) {
    out.extend_from_slice(&value.to_le_bytes());
  } else if let Ok(value) = i32::try_from(value) {
    out.extend_from_slice(&value.to_le_bytes());
  } else {
    out.extend_from_slice(&value.to_le_bytes());
  }
}

/// Appends the minimal unsigned v2 integer width used by TiKV.
fn push_v2_unsigned(value: u64, out: &mut Vec<u8>) {
  if let Ok(value) = u8::try_from(value) {
    out.push(value);
  } else if let Ok(value) = u16::try_from(value) {
    out.extend_from_slice(&value.to_le_bytes());
  } else if let Ok(value) = u32::try_from(value) {
    out.extend_from_slice(&value.to_le_bytes());
  } else {
    out.extend_from_slice(&value.to_le_bytes());
  }
}

/// Decodes a v2 signed integer that uses one, two, four or eight bytes.
fn decode_v2_i64(raw: &[u8]) -> Result<i64> {
  Ok(match raw.len() {
    1 => i64::from(raw[0] as i8),
    2 => i64::from(i16::from_le_bytes(
      raw
        .try_into()
        .map_err(|_| Error::CorruptRow("i16 v2 payload"))?,
    )),
    4 => i64::from(i32::from_le_bytes(
      raw
        .try_into()
        .map_err(|_| Error::CorruptRow("i32 v2 payload"))?,
    )),
    8 => i64::from_le_bytes(
      raw
        .try_into()
        .map_err(|_| Error::CorruptRow("i64 v2 payload"))?,
    ),
    _ => return Err(Error::CorruptRow("signed v2 integer width")),
  })
}

/// Decodes a v2 unsigned integer that uses one, two, four or eight bytes.
fn decode_v2_u64(raw: &[u8]) -> Result<u64> {
  Ok(match raw.len() {
    1 => u64::from(raw[0]),
    2 => u64::from(u16::from_le_bytes(
      raw
        .try_into()
        .map_err(|_| Error::CorruptRow("u16 v2 payload"))?,
    )),
    4 => u64::from(u32::from_le_bytes(
      raw
        .try_into()
        .map_err(|_| Error::CorruptRow("u32 v2 payload"))?,
    )),
    8 => u64::from_le_bytes(
      raw
        .try_into()
        .map_err(|_| Error::CorruptRow("u64 v2 payload"))?,
    ),
    _ => return Err(Error::CorruptRow("unsigned v2 integer width")),
  })
}

/// Interprets a signed datum through the declared type.
fn int_datum(value: i64, pg_type: SqlType) -> Result<OwnedDatum> {
  Ok(match pg_type {
    SqlType::Bool => OwnedDatum::Bool(value != 0),
    SqlType::Int1 => OwnedDatum::Int1(value as i8),
    SqlType::Int2 => OwnedDatum::Int2(value as i16),
    SqlType::Int4 => OwnedDatum::Int4(value as i32),
    SqlType::Float4 => OwnedDatum::Float4(value as f32),
    SqlType::Float8 => OwnedDatum::Float8(value as f64),
    SqlType::Oid => OwnedDatum::Oid(value as u32),
    SqlType::Date => OwnedDatum::Date(value as i32),
    SqlType::Time => OwnedDatum::Time(value),
    SqlType::Timestamp | SqlType::TimestampTz => OwnedDatum::Timestamp(
      Timestamp::from_microsecond(value).map_err(|_| Error::CorruptRow("timestamp value"))?,
    ),
    _ => OwnedDatum::Int8(value),
  })
}

/// Interprets an unsigned datum through the declared type.
fn uint_datum(value: u64, pg_type: SqlType) -> Result<OwnedDatum> {
  Ok(match pg_type {
    SqlType::Uint1 => OwnedDatum::Uint1(value as u8),
    SqlType::Uint2 => OwnedDatum::Uint2(value as u16),
    SqlType::Uint4 => OwnedDatum::Uint4(value as u32),
    SqlType::Oid => OwnedDatum::Oid(value as u32),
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
    | SqlType::Unknown
    | SqlType::Json
    | SqlType::TsVector
    | SqlType::TsQuery => OwnedDatum::Text(LocalHipStr::from(
      from_utf8(raw).map_err(|_| Error::CorruptRow("text payload"))?,
    )),
    SqlType::Bytea => OwnedDatum::Bytea(LocalHipByt::from(raw)),
    SqlType::Uuid => {
      OwnedDatum::Uuid(Uuid::from_slice(raw).map_err(|_| Error::CorruptRow("uuid"))?)
    }
    SqlType::Jsonb => OwnedDatum::Jsonb(LocalHipByt::from(raw)),
    SqlType::Inet | SqlType::Cidr => OwnedDatum::Inet(
      from_utf8(raw)
        .ok()
        .and_then(|text| text.parse::<IpNet>().ok())
        .ok_or(Error::CorruptRow("inet payload"))?,
    ),
    // `money` uses the numeric payload; casts and arithmetic treat it that way.
    SqlType::Numeric | SqlType::Money => OwnedDatum::Numeric(
      from_utf8(raw)
        .ok()
        .and_then(|text| text.parse::<PgNumeric>().ok())
        .ok_or(Error::CorruptRow("numeric payload"))?,
    ),
    SqlType::TimeTz => {
      let (micro, offset) = split_time_tz(raw)?;
      OwnedDatum::TimeTz(micro, offset)
    }
    SqlType::Interval => {
      let (month, day, micro) = split_interval(raw)?;
      OwnedDatum::Interval(PgInterval { month, day, micro })
    }
    // Every array type shares the same packed payload.
    ty if ty.is_array() || ty == SqlType::AnyArray => OwnedDatum::Array(
      PgArray::from_raw_bytes(LocalHipByt::from(raw)).ok_or(Error::CorruptRow("array payload"))?,
    ),
    _ => OwnedDatum::Bytea(raw.into()),
  })
}

/// Splits the sixteen-byte interval payload.
fn split_interval(raw: &[u8]) -> Result<(i32, i32, i64)> {
  let month = raw
    .get(..4)
    .and_then(|chunk| chunk.try_into().ok())
    .map(i32::from_be_bytes)
    .ok_or(Error::CorruptRow("interval payload"))?;
  let day = raw
    .get(4..8)
    .and_then(|chunk| chunk.try_into().ok())
    .map(i32::from_be_bytes)
    .ok_or(Error::CorruptRow("interval payload"))?;
  let micro = raw
    .get(8..16)
    .and_then(|chunk| chunk.try_into().ok())
    .map(i64::from_be_bytes)
    .ok_or(Error::CorruptRow("interval payload"))?;
  Ok((month, day, micro))
}

/// Splits the twelve-byte `timetz` payload.
fn split_time_tz(raw: &[u8]) -> Result<(i64, i32)> {
  let micro = raw
    .get(..8)
    .and_then(|chunk| chunk.try_into().ok())
    .map(i64::from_be_bytes)
    .ok_or(Error::CorruptRow("timetz payload"))?;
  let offset = raw
    .get(8..12)
    .and_then(|chunk| chunk.try_into().ok())
    .map(i32::from_be_bytes)
    .ok_or(Error::CorruptRow("timetz payload"))?;
  Ok((micro, offset))
}

/// Inline column metadata stack capacity for single-buffer row encoding.
const ENCODE_STACK_CAP: usize = 32;

type EncodeSpan = (i64, usize, usize, SqlType);
type DecodeSpan = (i64, SqlType, usize, usize);

/// Encodes one row in Row Format v2 with a CRC32 trailer using a single payload buffer.
///
/// Column identifiers are variable width inside the tuple codec, so a column
/// above `255` selects the four-byte big-row layout automatically.
pub fn encode_row(value_li: &[(ColId, OwnedDatum)]) -> Result<Vec<u8>> {
  let mut payload_buf = Vec::with_capacity(value_li.len().saturating_mul(16));
  let mut span_li: SmallVec<[EncodeSpan; ENCODE_STACK_CAP]> =
    SmallVec::with_capacity(value_li.len());
  let mut non_null_li: SmallVec<[DecodeSpan; ENCODE_STACK_CAP]> =
    SmallVec::with_capacity(value_li.len());
  for (col_id, value) in value_li {
    let id = i64::from(col_id.get());
    if matches!(value, OwnedDatum::Null) {
      span_li.push((id, usize::MAX, 0, SqlType::Unknown));
      continue;
    }
    let start = payload_buf.len();
    encode_v2_col(value, &mut payload_buf)?;
    let end = payload_buf.len();
    let ty = value.as_datum().sql_type().unwrap_or(SqlType::Text);
    span_li.push((id, start, end, ty));
    non_null_li.push((id, ty, start, end));
  }
  non_null_li.sort_unstable_by_key(|(id, ..)| *id);
  let mut col_li: SmallVec<[RowColumn<'_>; ENCODE_STACK_CAP]> =
    SmallVec::with_capacity(span_li.len());
  for &(id, start, end, _) in &span_li {
    let slice = if start == usize::MAX {
      None
    } else {
      Some(&payload_buf[start..end])
    };
    col_li.push(RowColumn::new(id, slice));
  }
  let mut type_cursor = 0_usize;
  Ok(encode_row_with_checksum_stream(
    &col_li,
    RowChecksumSpec::new(0, None),
    |id, raw, sink| {
      while type_cursor < non_null_li.len() && non_null_li[type_cursor].0 < id {
        type_cursor += 1;
      }
      let pg_type = if type_cursor < non_null_li.len() && non_null_li[type_cursor].0 == id {
        type_cursor += 1;
        non_null_li[type_cursor - 1].1
      } else {
        non_null_li
          .binary_search_by_key(&id, |(column_id, ..)| *column_id)
          .map(|index| non_null_li[index].1)
          .map_err(|_| AnyDbTupleError::InvalidColumnId(id))?
      };
      push_checksum_stream_v2(raw, pg_type, sink)
    },
  )?)
}

/// Parsed Row v2 view supporting multi-phase selective column decoding.
pub struct PreparedRow<'a> {
  row: RowV2<'a>,
  meta: &'a TableMeta,
}

impl<'a> PreparedRow<'a> {
  /// Decodes a single column from the parsed row, falling back to NULL or catalog default.
  #[inline]
  pub fn decode_col(&self, col_id: ColId) -> Result<OwnedDatum> {
    let column = self
      .meta
      .column(col_id)
      .ok_or(Error::MissingColumn(col_id))?;
    let id = i64::from(col_id.get());
    match self.row.get(id)? {
      Some(value) => decode_v2_col(value, column.pg_type),
      None if self.row.is_null(id) => Ok(OwnedDatum::Null),
      None => default_value(column),
    }
  }

  /// Decodes only `slot_li` indices from `projection` directly into `out[slot]`.
  pub fn decode_slots(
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
  col_type_by_id: &[SqlType],
  verify_checksum: bool,
) -> Result<PreparedRow<'a>> {
  let row = RowV2::parse(raw)?;
  if verify_checksum {
    row.verify_checksum_stream(|id, value, sink| {
      let pg_type = checksum_col_type(meta, col_type_by_id, id)?;
      push_checksum_stream_v2(value, pg_type, sink)
    })?;
  }
  Ok(PreparedRow { row, meta })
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
  prepared.decode_slots(projection, decode_slot_li, &mut out)?;
  Ok(out)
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
  match pg_type {
    SqlType::Bool
    | SqlType::Int1
    | SqlType::Int2
    | SqlType::Int4
    | SqlType::Int8
    | SqlType::Date
    | SqlType::Time
    | SqlType::Timestamp
    | SqlType::TimestampTz => {
      let value = decode_v2_i64(raw).map_err(|_| AnyDbTupleError::InvalidLength {
        kind: "signed v2 integer",
        actual: raw.len(),
      })?;
      sink.update(&(value as u64).to_le_bytes());
    }
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Oid => {
      let value = decode_v2_u64(raw).map_err(|_| AnyDbTupleError::InvalidLength {
        kind: "unsigned v2 integer",
        actual: raw.len(),
      })?;
      sink.update(&value.to_le_bytes());
    }
    SqlType::Float4 | SqlType::Float8 => {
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
    _ => {
      let len = u32::try_from(raw.len()).map_err(|_| AnyDbTupleError::InvalidLength {
        kind: "column value",
        actual: raw.len(),
      })?;
      sink.update(&len.to_le_bytes());
      sink.update(raw);
    }
  }
  Ok(())
}

/// Looks up the catalog column addressed by one raw row identifier.
///
/// `TableMeta::column_li` is stored in ascending `col_id` order, so the
/// checksum pass does not allocate a lookup table.
fn checksum_column(meta: &TableMeta, id: i64) -> StdResult<&ColumnMeta, AnyDbTupleError> {
  let key = u32::try_from(id).map_err(|_| AnyDbTupleError::InvalidColumnId(id))?;
  match meta
    .column_li
    .binary_search_by_key(&key, |column| column.col_id.get())
  {
    Ok(index) => Ok(&meta.column_li[index]),
    // A descriptor that is not id-ordered still decodes correctly, at the
    // cost of one linear scan during checksum verification.
    Err(_) => meta
      .column_li
      .iter()
      .find(|column| column.col_id.get() == key)
      .ok_or(AnyDbTupleError::InvalidColumnId(id)),
  }
}

/// Materializes a column default, or `NULL` when none is configured.
pub fn default_value(column: &ColumnMeta) -> Result<OwnedDatum> {
  match &column.default_val {
    Some(default) => Ok(default.clone()),
    None => Ok(OwnedDatum::Null),
  }
}
