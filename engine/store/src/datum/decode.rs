//! Row v2 decoding, checksum verification and column-default resolution.

use core::{result::Result as StdResult, str::from_utf8};

use anydb_base::{ColId, JsonbDoc, OwnedDatum, SqlArray, SqlDecimal, SqlInterval, SqlType};
use anydb_catalog::{ColumnMeta, TableMeta};
use anydb_tuple::{
  ChecksumSink, Error as AnyDbTupleError, MyTime, RowV2, decode_comparable_f64, decode_numeric,
  decode_v2_i64, decode_v2_u64,
};
use hipstr::{LocalHipByt, LocalHipStr};
use ipnet::IpNet;
use jiff::Timestamp;
use uuid::Uuid;

use super::{LOCAL_DECIMAL_TAG, decode_v2_col, default_value};
use crate::error::{Error, Result};

/// Interprets a signed datum through the declared type.
pub(super) fn int_datum(value: i64, pg_type: SqlType) -> Result<OwnedDatum> {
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
pub(super) fn uint_datum(value: u64, pg_type: SqlType) -> Result<OwnedDatum> {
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
pub(super) fn bytea_datum(raw: &[u8], pg_type: SqlType) -> Result<OwnedDatum> {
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

/// Unpacks one packed `date` into Unix days.
pub(super) fn unpack_date(time: MyTime) -> Result<i32> {
  time
    .to_unix_day()
    .map_err(|_| Error::CorruptRow("packed date"))
}

/// Unpacks one packed `timestamp` into Unix microseconds.
pub(super) fn unpack_timestamp(time: MyTime) -> Result<Timestamp> {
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
pub(super) fn push_checksum_stream_v2(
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
