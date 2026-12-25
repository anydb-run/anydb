//! Row v2 decoding, checksum verification and column-default resolution.

use core::str::from_utf8;

use anydb_base::{
  ColId, JsonbDoc, OwnedDatum, SqlArray, SqlInterval, SqlType, apply_numeric_scale,
};
use anydb_catalog::{ColumnMeta, TableMeta};
use anydb_tuple::{RowCell, RowKeyAad, RowV2, decode_bool_i64, decode_decimal};
use hipstr::{LocalHipByt, LocalHipStr};
use ipnet::IpNet;
use jiff::Timestamp;
use smallvec::SmallVec;
use uuid::Uuid;

use super::{decode_v2_col, default_value};
use crate::error::{Error, Result};

/// Interprets a signed datum through the declared type.
pub(super) fn int_datum(value: i64, pg_type: SqlType) -> Result<OwnedDatum> {
  Ok(match pg_type {
    SqlType::Bool => {
      OwnedDatum::Bool(decode_bool_i64(value).ok_or(Error::CorruptRow("bool out of range"))?)
    }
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
    SqlType::Regproc
    | SqlType::Regprocedure
    | SqlType::Regoper
    | SqlType::Regoperator
    | SqlType::Regclass
    | SqlType::Regtype
    | SqlType::Regconfig
    | SqlType::Regdictionary
    | SqlType::Regnamespace
    | SqlType::Regrole
    | SqlType::Regcollation => OwnedDatum::Oid(
      u32::try_from(value).map_err(|_| Error::CorruptRow("register type out of range"))?,
    ),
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
    | SqlType::TsQuery => OwnedDatum::Text(LocalHipStr::from(
      from_utf8(raw).map_err(|_| Error::CorruptRow("text payload"))?,
    )),
    SqlType::Bpchar => {
      let text = from_utf8(raw).map_err(|_| Error::CorruptRow("text payload"))?;
      OwnedDatum::Text(LocalHipStr::from(text.trim_end_matches(' ')))
    }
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
    SqlType::Numeric | SqlType::Money => decode_decimal_datum(raw)?,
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
    _ => {
      return Err(Error::Unsupported(
        "unsupported column type for row decoding",
      ));
    }
  })
}

/// Unpacks one wire `timestamp` microsecond count.
pub(super) fn unpack_timestamp(micros: i64) -> Result<Timestamp> {
  Timestamp::from_microsecond(micros).map_err(|_| Error::CorruptRow("timestamp value"))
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

/// Decodes one `numeric` with the shared binary decimal codec.
fn decode_decimal_datum(raw: &[u8]) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Numeric(decode_decimal(raw)?))
}

fn declared_numeric_scale(datum: OwnedDatum, column: &ColumnMeta) -> OwnedDatum {
  apply_numeric_scale(datum, column.numeric_scale())
}

/// Catalog lookup tables shared by every decode of one table.
#[derive(Clone, Copy)]
pub struct RowDecodeCtx<'a> {
  /// Table descriptor owning the row.
  pub meta: &'a TableMeta,
  /// Catalog slot of every column id, or `None` when the id is absent.
  pub col_slot_by_id: &'a [Option<usize>],
}

/// Parsed Row v2 view supporting multi-phase selective column decoding.
pub struct PreparedRow<'a> {
  row: RowV2<'a>,
  meta: &'a TableMeta,
  /// Catalog slot of every column id, or `None` when the id is absent.
  col_slot_by_id: &'a [Option<usize>],
}

impl<'a> PreparedRow<'a> {
  /// Exact byte length of the validated persistent row frame.
  #[inline]
  pub const fn byte_len(&self) -> usize {
    self.row.byte_len()
  }

  /// Writing transaction id stored in the persistent row trailer.
  #[inline]
  pub const fn xmin(&self) -> u32 {
    self.row.extra()
  }

  /// Whether `col_id` is physically stored in this row as a value or SQL `NULL`.
  #[inline]
  pub fn has_col(&self, col_id: ColId) -> Result<bool> {
    let id = i64::from(col_id.get());
    Ok(self.row.get(id)?.is_some() || self.row.is_null(id))
  }

  /// Whether `col_id` is physically stored in this row as a non-null value.
  #[inline]
  pub fn has_non_null(&self, col_id: ColId) -> Result<bool> {
    Ok(self.row.get(i64::from(col_id.get()))?.is_some())
  }

  /// Decodes `projection` into `(ColId, OwnedDatum)` pairs in projection order.
  pub fn decode_row_li(&self, projection: &[ColId]) -> Result<Vec<(ColId, OwnedDatum)>> {
    let value_li = decode_projection(self, projection)?;
    Ok(projection.iter().copied().zip(value_li).collect())
  }

  /// Decodes a single column from the parsed row, falling back to NULL or `missing_val`.
  #[inline]
  pub fn decode_col(&self, col_id: ColId) -> Result<OwnedDatum> {
    let id = i64::from(col_id.get());
    let (pg_type, column) = self.column_for(col_id)?;
    match self.row.get(id)? {
      Some(value) => Ok(declared_numeric_scale(
        decode_v2_col(value, pg_type)?,
        column,
      )),
      None if self.row.is_null(id) => Ok(OwnedDatum::Null),
      None => Ok(declared_numeric_scale(default_value(column)?, column)),
    }
  }

  /// Decodes `(column, slot)` pairs sorted by column identifier in one pass.
  pub fn decode_sorted(&self, slot_li: &[(ColId, usize)], out: &mut [OwnedDatum]) -> Result<()> {
    let mut id_li: SmallVec<[i64; 16]> = SmallVec::with_capacity(slot_li.len());
    id_li.extend(slot_li.iter().map(|(col_id, _)| i64::from(col_id.get())));
    let mut pos = 0_usize;
    self.row.visit_col_li::<Error, _>(&id_li, |_, cell| {
      let &(col_id, slot) = slot_li
        .get(pos)
        .ok_or(Error::CorruptRow("projection slot"))?;
      pos += 1;
      let value = match cell {
        RowCell::Value(raw) => {
          let (pg_type, column) = self.column_for(col_id)?;
          declared_numeric_scale(decode_v2_col(raw, pg_type)?, column)
        }
        RowCell::Null => OwnedDatum::Null,
        RowCell::Absent => {
          let (_, column) = self.column_for(col_id)?;
          declared_numeric_scale(default_value(column)?, column)
        }
      };
      if let Some(target) = out.get_mut(slot) {
        *target = value;
      }
      Ok(())
    })
  }

  /// Decodes only `slot_li` indices from `projection` directly into `out[slot]`.
  pub fn decode_slot_li(
    &self,
    projection: &[ColId],
    slot_li: &[usize],
    out: &mut [OwnedDatum],
  ) -> Result<()> {
    let mut sorted: SmallVec<[(ColId, usize); 16]> = SmallVec::with_capacity(slot_li.len());
    for &slot in slot_li {
      if let Some(&col_id) = projection.get(slot) {
        sorted.push((col_id, slot));
      }
    }
    sorted.sort_unstable_by_key(|(col_id, _)| col_id.get());
    self.decode_sorted(&sorted, out)
  }

  /// Declared type and catalog column of `col_id`, looked up once.
  fn column_for(&self, col_id: ColId) -> Result<(SqlType, &'a ColumnMeta)> {
    let id = i64::from(col_id.get());
    if let Ok(index) = usize::try_from(id)
      && let Some(Some(slot)) = self.col_slot_by_id.get(index)
      && let Some(column) = self.meta.column_li.get(*slot)
    {
      return Ok((column.pg_type, column));
    }
    let column = column_of(self.meta, col_id)?;
    Ok((column.pg_type, column))
  }
}

/// Parses a persistent row and verifies its structure and AAD-bound whole-frame CRC32.
///
/// Verification is part of the first parse, so every later projection or
/// maintenance pass reuses a row that has already been authenticated.
pub fn parse_prepared_row<'a>(
  raw: &'a [u8],
  ctx: RowDecodeCtx<'a>,
  aad: RowKeyAad<'_>,
) -> Result<PreparedRow<'a>> {
  let row = RowV2::parse(raw, aad)?;
  Ok(PreparedRow {
    row,
    meta: ctx.meta,
    col_slot_by_id: ctx.col_slot_by_id,
  })
}

/// Decodes a persistent row, verifying its AAD-bound whole-frame CRC32 and
/// filling absent columns from their catalog default.
pub fn decode_row(
  raw: &[u8],
  projection: &[ColId],
  meta: &TableMeta,
  aad: RowKeyAad<'_>,
) -> Result<Vec<(ColId, OwnedDatum)>> {
  let ctx = RowDecodeCtx {
    meta,
    col_slot_by_id: &[],
  };
  decode_row_with_lookup(raw, projection, ctx, aad)
}

/// Decodes a plain tail-less canonical row produced by `encode_canonical_row`.
///
/// Strictly rejects persistent checksummed frames; never use on persistent
/// storage reads.
pub fn decode_canonical_row(
  raw: &[u8],
  projection: &[ColId],
  meta: &TableMeta,
) -> Result<Vec<(ColId, OwnedDatum)>> {
  let prepared = PreparedRow {
    row: RowV2::parse_plain(raw)?,
    meta,
    col_slot_by_id: &[],
  };
  prepared.decode_row_li(projection)
}

/// Decodes selected columns with the table catalog lookup tables.
pub fn decode_row_with_lookup(
  raw: &[u8],
  projection: &[ColId],
  ctx: RowDecodeCtx<'_>,
  aad: RowKeyAad<'_>,
) -> Result<Vec<(ColId, OwnedDatum)>> {
  let prepared = parse_prepared_row(raw, ctx, aad)?;
  prepared.decode_row_li(projection)
}

/// Decoded `(column, value)` pairs plus the row's writing transaction id.
pub type DecodedRowXmin = (Vec<(ColId, OwnedDatum)>, u32);

/// Decoded dense values plus the row's writing transaction id.
pub type DecodedValueXmin = (Vec<OwnedDatum>, u32);

/// Decodes selected columns together with the row's writing transaction id.
pub fn decode_row_with_xmin(
  raw: &[u8],
  projection: &[ColId],
  ctx: RowDecodeCtx<'_>,
  aad: RowKeyAad<'_>,
) -> Result<DecodedRowXmin> {
  let prepared = parse_prepared_row(raw, ctx, aad)?;
  let row_li = prepared.decode_row_li(projection)?;
  Ok((row_li, prepared.xmin()))
}

/// Decodes `projection` directly into dense values together with the row's
/// writing transaction id.
pub fn decode_row_projected_with_xmin(
  raw: &[u8],
  projection: &[ColId],
  ctx: RowDecodeCtx<'_>,
  aad: RowKeyAad<'_>,
) -> Result<DecodedValueXmin> {
  let prepared = parse_prepared_row(raw, ctx, aad)?;
  Ok((decode_projection(&prepared, projection)?, prepared.xmin()))
}

/// Decodes `projection` directly into dense values without intermediate `(ColId, OwnedDatum)` pairs.
///
/// The row is parsed and its checksum verified even when `projection` is empty.
pub fn decode_row_projected(
  raw: &[u8],
  projection: &[ColId],
  ctx: RowDecodeCtx<'_>,
  aad: RowKeyAad<'_>,
) -> Result<Vec<OwnedDatum>> {
  let prepared = parse_prepared_row(raw, ctx, aad)?;
  decode_projection(&prepared, projection)
}

/// Decodes only `decode_slot_li`, still authenticating the whole stored row.
pub fn decode_row_sparse(
  raw: &[u8],
  projection: &[ColId],
  decode_slot_li: &[usize],
  ctx: RowDecodeCtx<'_>,
  aad: RowKeyAad<'_>,
) -> Result<Vec<OwnedDatum>> {
  let mut out = vec![OwnedDatum::Null; projection.len()];
  let prepared = parse_prepared_row(raw, ctx, aad)?;
  prepared.decode_slot_li(projection, decode_slot_li, &mut out)?;
  Ok(out)
}

/// Decodes `projection` into dense values in projection order.
fn decode_projection(prepared: &PreparedRow<'_>, projection: &[ColId]) -> Result<Vec<OwnedDatum>> {
  let mut slot_li: SmallVec<[(ColId, usize); 16]> = projection.iter().copied().zip(0..).collect();
  slot_li.sort_unstable_by_key(|(col_id, _)| col_id.get());
  let mut out = vec![OwnedDatum::Null; projection.len()];
  prepared.decode_sorted(&slot_li, &mut out)?;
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
