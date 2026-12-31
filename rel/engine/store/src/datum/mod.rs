//! Row v2 codec and SQL datum conversion.
//!
//! Encoding writes the compact Row v2 value form for every non-null column and
//! a CRC32 trailer, then decoding verifies that trailer before presenting the
//! projected columns. A column absent from the row is filled from
//! [`ColumnMeta::missing_val`](anydb_catalog::ColumnMeta::missing_val), which
//! is what makes `ADD COLUMN DEFAULT <const>` a zero-rewrite operation.
//!
//! Temporal and decimal columns use native Row v2 payloads: signed
//! Unix days for `date`, Unix microseconds for `timestamp`/`time` and a compact
//! binary decimal for `numeric`. `jsonb` is stored as its validated indexed
//! binary form and the pushdown guard excludes it from pushdown.

mod decode;

use core::str::from_utf8;

use anydb_base::{
  BitRef, ColId, Datum, OwnedDatum, SqlArray, SqlDecimal, SqlInterval, TsQueryRef, TsVectorRef,
  apply_numeric_scale, decode_inet_bytes, encode_inet_bytes,
};
use anydb_catalog::ColumnMeta;
use anydb_spi_type::{Hash16, Hash32, SqlType};
use anydb_tuple::{
  ColSlotLayout, RowFieldLen, RowKeyAad, RowSchema, TupleBuf, VectorFloat32, VectorFloat32Ref,
  decode_bool_i64, decode_date_wire, decode_v2_i64, decode_v2_u64, dense_row_meta_len,
  encode_date_wire, encode_decimal_value, encode_dense_row_layout_xmin_reserved,
  encode_row_layout_reserved, encode_row_layout_xmin_reserved, encode_v2_i64, encode_v2_u64,
  row_header_len,
};
pub(crate) use decode::build_row_schema;
pub use decode::{
  DecodedRowXmin, DecodedValueXmin, PreparedRow, RowDecodeCtx, decode_canonical_row, decode_row,
  decode_row_projected, decode_row_projected_with_xmin, decode_row_sparse, decode_row_with_lookup,
  decode_row_with_xmin, parse_prepared_row,
};
use decode::{bytea_datum, int_datum, split_interval, split_time_tz, uint_datum, unpack_timestamp};
use hipstr::LocalHipByt;
use smallvec::SmallVec;
use uuid::Uuid;

use crate::error::{Error, Result};

/// Encodes one column value in compact Row Format v2's tagless payload form.
///
/// Row v2 stores the type-specific tagless little-endian layout rather than
/// v1 tags: integers use minimal LE width, `Float4`/`Float8` use 4-byte/8-byte
/// IEEE 754 LE, `TimeTz`/`Interval` use LE fields, `Inet`/`Cidr` use binary
/// `family(1) | prefix(1) | addr(4|16)`, and variable-length values are raw.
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
    OwnedDatum::Float4(value) => out.extend_from_slice(&value.to_le_bytes()),
    OwnedDatum::Float8(value) => out.extend_from_slice(&value.to_le_bytes()),
    OwnedDatum::Text(value) => out.extend_from_slice(value.as_bytes()),
    OwnedDatum::Bytea(value) => out.extend_from_slice(value.as_slice()),
    OwnedDatum::Uuid(value) => out.extend_from_slice(value.as_bytes()),
    OwnedDatum::Hash16(value) => out.extend_from_slice(value.as_bytes()),
    OwnedDatum::Hash32(value) => out.extend_from_slice(value.as_bytes()),
    OwnedDatum::Timestamp(value) => encode_v2_i64(value.as_microsecond(), out),
    OwnedDatum::Date(value) => encode_v2_i64(encode_date_wire(*value), out),
    OwnedDatum::Time(value) => encode_v2_i64(*value, out),
    OwnedDatum::TimeTz(value, offset) => {
      out.extend_from_slice(&value.to_le_bytes());
      out.extend_from_slice(&offset.to_le_bytes());
    }
    OwnedDatum::Interval(value) => {
      out.extend_from_slice(&value.month.to_le_bytes());
      out.extend_from_slice(&value.day.to_le_bytes());
      out.extend_from_slice(&value.micro.to_le_bytes());
    }
    OwnedDatum::Vector(value) => {
      VectorFloat32::from_f32(value)?.encode(out);
    }
    OwnedDatum::Jsonb(value) => out.extend_from_slice(value.as_bytes()),
    OwnedDatum::Inet(value) => encode_inet_bytes(*value, out),
    OwnedDatum::Numeric(value) => encode_numeric(value, out)?,
    OwnedDatum::Array(value) => out.extend_from_slice(value.as_bytes()),
    // `macaddr`, `macaddr8`, `bit`/`varbit` and full-text values are stored as
    // their compact validated wire bytes with no tag prefix.
    OwnedDatum::MacAddr(value) => out.extend_from_slice(value),
    OwnedDatum::MacAddr8(value) => out.extend_from_slice(value),
    OwnedDatum::Bit(value) => out.extend_from_slice(value.as_bytes()),
    OwnedDatum::TsVector(value) => out.extend_from_slice(value.as_bytes()),
    OwnedDatum::TsQuery(value) => out.extend_from_slice(value.as_bytes()),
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
    SqlType::Float4 | SqlType::BinaryFloat => {
      let chunk: [u8; 4] = raw
        .try_into()
        .map_err(|_| Error::CorruptRow("float4 v2 payload"))?;
      OwnedDatum::Float4(f32::from_le_bytes(chunk))
    }
    SqlType::Float8 | SqlType::BinaryDouble => {
      let chunk: [u8; 8] = raw
        .try_into()
        .map_err(|_| Error::CorruptRow("float8 v2 payload"))?;
      OwnedDatum::Float8(f64::from_le_bytes(chunk))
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
    SqlType::Hash16 => {
      let chunk: [u8; 16] = raw
        .try_into()
        .map_err(|_| Error::CorruptRow("hash16 v2 payload"))?;
      OwnedDatum::Hash16(Hash16::new(chunk))
    }
    SqlType::Hash32 => {
      let chunk: [u8; 32] = raw
        .try_into()
        .map_err(|_| Error::CorruptRow("hash32 v2 payload"))?;
      OwnedDatum::Hash32(Box::new(Hash32::new(chunk)))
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

/// Static byte width of a schema-driven fixed-section column, or `None` for variable-width.
#[inline]
pub const fn fixed_col_width(pg_type: SqlType) -> Option<u8> {
  Some(match pg_type {
    SqlType::Bool | SqlType::Int1 | SqlType::Uint1 => 1,
    SqlType::Int2 | SqlType::Uint2 | SqlType::Year => 2,
    SqlType::Int4
    | SqlType::Uint4
    | SqlType::Oid
    | SqlType::Xid
    | SqlType::Cid
    | SqlType::Float4
    | SqlType::BinaryFloat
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
    | SqlType::Regcollation => 4,
    SqlType::Int8
    | SqlType::Uint8
    | SqlType::Set64
    | SqlType::PgLsn
    | SqlType::Xid8
    | SqlType::Float8
    | SqlType::BinaryDouble
    | SqlType::Date
    | SqlType::Timestamp
    | SqlType::TimestampTz
    | SqlType::Time
    | SqlType::MacAddr8 => 8,
    SqlType::MacAddr => 6,
    SqlType::TimeTz => 12,
    SqlType::Int128 | SqlType::Uint128 | SqlType::Uuid | SqlType::Hash16 | SqlType::Interval => 16,
    SqlType::Hash32 => 32,
    _ => return None,
  })
}

fn write_signed_fixed(val: i64, dst: &mut [u8]) -> Result<()> {
  match dst.len() {
    1 => {
      let v = i8::try_from(val).map_err(|_| Error::CorruptRow("fixed int1 overflow"))?;
      dst[0] = v as u8;
    }
    2 => {
      let v = i16::try_from(val).map_err(|_| Error::CorruptRow("fixed int2 overflow"))?;
      dst.copy_from_slice(&v.to_le_bytes());
    }
    4 => {
      let v = i32::try_from(val).map_err(|_| Error::CorruptRow("fixed int4 overflow"))?;
      dst.copy_from_slice(&v.to_le_bytes());
    }
    8 => dst.copy_from_slice(&val.to_le_bytes()),
    _ => return Err(Error::CorruptRow("fixed signed width")),
  }
  Ok(())
}

fn write_unsigned_fixed(val: u64, dst: &mut [u8]) -> Result<()> {
  match dst.len() {
    1 => {
      let v = u8::try_from(val).map_err(|_| Error::CorruptRow("fixed uint1 overflow"))?;
      dst[0] = v;
    }
    2 => {
      let v = u16::try_from(val).map_err(|_| Error::CorruptRow("fixed uint2 overflow"))?;
      dst.copy_from_slice(&v.to_le_bytes());
    }
    4 => {
      let v = u32::try_from(val).map_err(|_| Error::CorruptRow("fixed uint4 overflow"))?;
      dst.copy_from_slice(&v.to_le_bytes());
    }
    8 => dst.copy_from_slice(&val.to_le_bytes()),
    _ => return Err(Error::CorruptRow("fixed unsigned width")),
  }
  Ok(())
}

fn encode_fixed_v2_col(value: &OwnedDatum, width: u8, dst: &mut [u8]) -> Result<()> {
  if dst.len() != usize::from(width) {
    return Err(Error::CorruptRow("fixed slot length"));
  }
  match value {
    OwnedDatum::Bool(v) => write_signed_fixed(i64::from(*v), dst),
    OwnedDatum::Int1(v) => write_signed_fixed(i64::from(*v), dst),
    OwnedDatum::Int2(v) => write_signed_fixed(i64::from(*v), dst),
    OwnedDatum::Int4(v) => write_signed_fixed(i64::from(*v), dst),
    OwnedDatum::Int8(v) => write_signed_fixed(*v, dst),
    OwnedDatum::Timestamp(v) => write_signed_fixed(v.as_microsecond(), dst),
    OwnedDatum::Date(v) => write_signed_fixed(encode_date_wire(*v), dst),
    OwnedDatum::Time(v) => write_signed_fixed(*v, dst),
    OwnedDatum::Uint1(v) => write_unsigned_fixed(u64::from(*v), dst),
    OwnedDatum::Uint2(v) => write_unsigned_fixed(u64::from(*v), dst),
    OwnedDatum::Uint4(v) | OwnedDatum::Oid(v) => write_unsigned_fixed(u64::from(*v), dst),
    OwnedDatum::Uint8(v) => write_unsigned_fixed(*v, dst),
    OwnedDatum::Float4(v) if width == 4 => {
      dst.copy_from_slice(&v.to_le_bytes());
      Ok(())
    }
    OwnedDatum::Float8(v) if width == 8 => {
      dst.copy_from_slice(&v.to_le_bytes());
      Ok(())
    }
    OwnedDatum::Int128(v) if width == 16 => {
      dst.copy_from_slice(&v.get().to_le_bytes());
      Ok(())
    }
    OwnedDatum::Uint128(v) if width == 16 => {
      dst.copy_from_slice(&v.get().to_le_bytes());
      Ok(())
    }
    OwnedDatum::Uuid(v) if width == 16 => {
      dst.copy_from_slice(v.as_bytes());
      Ok(())
    }
    OwnedDatum::Hash16(v) if width == 16 => {
      dst.copy_from_slice(v.as_bytes());
      Ok(())
    }
    OwnedDatum::Hash32(v) if width == 32 => {
      dst.copy_from_slice(v.as_bytes());
      Ok(())
    }
    OwnedDatum::TimeTz(micro, offset) if width == 12 => {
      dst[0..8].copy_from_slice(&micro.to_le_bytes());
      dst[8..12].copy_from_slice(&offset.to_le_bytes());
      Ok(())
    }
    OwnedDatum::Interval(v) if width == 16 => {
      dst[0..4].copy_from_slice(&v.month.to_le_bytes());
      dst[4..8].copy_from_slice(&v.day.to_le_bytes());
      dst[8..16].copy_from_slice(&v.micro.to_le_bytes());
      Ok(())
    }
    OwnedDatum::MacAddr(v) if width == 6 => {
      dst.copy_from_slice(v);
      Ok(())
    }
    OwnedDatum::MacAddr8(v) if width == 8 => {
      dst.copy_from_slice(v);
      Ok(())
    }
    _ => Err(Error::CorruptRow("fixed column type mismatch")),
  }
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
    | SqlType::Bpchar
    | SqlType::Clob
    | SqlType::Citext
    | SqlType::Hstore
    | SqlType::Cstring
    | SqlType::Unknown
    | SqlType::Json
    | SqlType::Xml => Datum::Text(from_utf8(raw).map_err(|_| Error::CorruptRow("text payload"))?),
    SqlType::Bytea | SqlType::Raw | SqlType::Blob => Datum::Bytea(raw),
    SqlType::MacAddr => Datum::MacAddr(
      raw
        .try_into()
        .map_err(|_| Error::CorruptRow("macaddr payload"))?,
    ),
    SqlType::MacAddr8 => Datum::MacAddr8(
      raw
        .try_into()
        .map_err(|_| Error::CorruptRow("macaddr8 payload"))?,
    ),
    SqlType::Bit | SqlType::VarBit => {
      Datum::Bit(BitRef::from_wire(raw).map_err(|_| Error::CorruptRow("bit payload"))?)
    }
    SqlType::TsVector => Datum::TsVector(
      TsVectorRef::from_wire(raw).map_err(|_| Error::CorruptRow("tsvector payload"))?,
    ),
    SqlType::TsQuery => {
      Datum::TsQuery(TsQueryRef::from_wire(raw).map_err(|_| Error::CorruptRow("tsquery payload"))?)
    }
    SqlType::Bool => Datum::Bool(
      decode_bool_i64(decode_v2_i64(raw)?).ok_or(Error::CorruptRow("bool out of range"))?,
    ),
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
    SqlType::Float4 | SqlType::BinaryFloat => {
      let chunk: [u8; 4] = raw
        .try_into()
        .map_err(|_| Error::CorruptRow("float4 v2 payload"))?;
      Datum::Float4(f32::from_le_bytes(chunk))
    }
    SqlType::Float8 | SqlType::BinaryDouble => {
      let chunk: [u8; 8] = raw
        .try_into()
        .map_err(|_| Error::CorruptRow("float8 v2 payload"))?;
      Datum::Float8(f64::from_le_bytes(chunk))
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
    SqlType::Hash16 => {
      Datum::Hash16(Hash16::from_slice(raw).map_err(|_| Error::CorruptRow("hash16"))?)
    }
    SqlType::Hash32 => Datum::Hash32(raw.try_into().map_err(|_| Error::CorruptRow("hash32"))?),
    SqlType::Date => {
      Datum::Date(decode_date_wire(decode_v2_i64(raw)?).ok_or(Error::CorruptRow("date day count"))?)
    }
    SqlType::Timestamp | SqlType::TimestampTz => {
      Datum::Timestamp(unpack_timestamp(decode_v2_i64(raw)?)?)
    }
    SqlType::Time => Datum::Time(decode_v2_i64(raw)?),
    SqlType::TimeTz => {
      let (micro, offset) = split_time_tz(raw)?;
      Datum::TimeTz(micro, offset)
    }
    SqlType::Interval => {
      let (month, day, micro) = split_interval(raw)?;
      Datum::Interval(SqlInterval { month, day, micro })
    }
    SqlType::Inet | SqlType::Cidr => {
      Datum::Inet(decode_inet_bytes(raw).ok_or(Error::CorruptRow("inet payload"))?)
    }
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
const PERSISTENT_TRAILER_LEN: usize = 13;
/// Maximum column identifier encodable in the compact Row v2 layout.
const SMALL_ROW_ID_MAX: u32 = u8::MAX as u32;

/// Encodes one persistent schema-driven dense table row in O(1) fixed/var layout.
///
/// `value_li` must be sorted in ascending `col_id` order and contain live columns
/// matching `schema`; any `schema` column skipped by `value_li` (such as a dropped
/// column) is encoded as `NULL`.
pub fn encode_table_row_xmin_with_cap(
  schema: &RowSchema,
  value_li: &[(ColId, OwnedDatum)],
  xmin: u64,
  aad: RowKeyAad<'_>,
  cap_hint: usize,
) -> Result<Vec<u8>> {
  let stored_col_cnt = schema.len();
  let fixed_len = schema.fixed_len_for(stored_col_cnt).unwrap_or(0);
  let var_cnt = schema.var_cnt_for(stored_col_cnt).unwrap_or(0);
  let reserved_head = dense_row_meta_len(stored_col_cnt, false, var_cnt, false);
  let min_cap = reserved_head
    .saturating_add(fixed_len)
    .saturating_add(var_cnt.saturating_mul(16))
    .saturating_add(PERSISTENT_TRAILER_LEN);
  let mut out = Vec::with_capacity(cap_hint.max(min_cap));
  out.resize(reserved_head + fixed_len, 0);

  let mut bitmap_buf = [0_u8; 64];
  let bitmap_len = stored_col_cnt.div_ceil(8);
  let mut bitmap_vec = if bitmap_len > bitmap_buf.len() {
    vec![0_u8; bitmap_len]
  } else {
    Vec::new()
  };
  let bitmap = if bitmap_vec.is_empty() {
    &mut bitmap_buf[..bitmap_len]
  } else {
    bitmap_vec.as_mut_slice()
  };

  let mut var_len_li: SmallVec<[usize; ENCODE_STACK_CAP]> = SmallVec::with_capacity(var_cnt);
  let mut val_idx = 0_usize;

  for slot in 0..stored_col_cnt {
    let slot_col_id = schema
      .col_id(slot)
      .ok_or(Error::CorruptRow("dense schema slot"))?;
    let val_opt = match value_li.get(val_idx) {
      Some((col_id, datum)) => {
        let id = i64::from(col_id.get());
        if id == slot_col_id {
          val_idx += 1;
          (!matches!(datum, OwnedDatum::Null)).then_some(datum)
        } else if id > slot_col_id {
          None
        } else {
          return Err(Error::CorruptRow("dense row column order mismatch"));
        }
      }
      None => None,
    };

    let layout = schema
      .slot_layout(slot)
      .ok_or(Error::CorruptRow("dense schema layout"))?;
    let Some(datum) = val_opt else {
      bitmap[slot >> 3] |= 1_u8 << (slot & 7);
      if matches!(layout, ColSlotLayout::Var { .. }) {
        var_len_li.push(0);
      }
      continue;
    };

    match layout {
      ColSlotLayout::Fixed { offset, len } => {
        let start = reserved_head + offset;
        let end = start + usize::from(len);
        encode_fixed_v2_col(datum, len, &mut out[start..end])?;
      }
      ColSlotLayout::Var { .. } => {
        let start = out.len();
        encode_v2_col(datum, &mut out)?;
        var_len_li.push(out.len() - start);
      }
    }
  }
  if val_idx != value_li.len() {
    return Err(Error::CorruptRow("dense row trailing column mismatch"));
  }

  let has_null = bitmap.iter().any(|&b| b != 0);
  let active_bitmap: &[u8] = if has_null { &*bitmap } else { &[] };
  encode_dense_row_layout_xmin_reserved(
    schema,
    stored_col_cnt,
    (active_bitmap, &var_len_li),
    &mut out,
    reserved_head,
    (xmin, aad),
  )?;
  Ok(out)
}

/// Encodes one row into a pre-sized buffer with reserved header space,
/// avoiding payload shifts and repeated reallocations on the common path.
fn encode_row_into_with_cap(
  value_li: &[(ColId, OwnedDatum)],
  trailer: Option<(u64, RowKeyAad<'_>)>,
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

/// Encodes one persistent row with the writing 64-bit transaction id and
/// AAD-bound whole-frame CRC32 trailer `header(0x0a) | crc32_le(4) | xmin_le(8)`.
pub fn encode_row_xmin(
  value_li: &[(ColId, OwnedDatum)],
  xmin: u64,
  aad: RowKeyAad<'_>,
) -> Result<Vec<u8>> {
  encode_row_into_with_cap(value_li, Some((xmin, aad)), 0)
}

/// Encodes one persistent row with an initial buffer capacity hint to avoid
/// reallocations when updating an existing row of known size.
pub fn encode_row_xmin_with_cap(
  value_li: &[(ColId, OwnedDatum)],
  xmin: u64,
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
  Ok(column.missing_val.clone().unwrap_or(OwnedDatum::Null))
}
