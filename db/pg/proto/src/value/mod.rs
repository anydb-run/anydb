//! Text and binary codecs for [`Datum`], including extension integers.
//!
//! Integer text is written with [`itoa`], float text with [`zmij`], and every
//! scalar writes straight into the caller's buffer. Scalars are split into
//! `temporal`, `numeric` and `net` submodules, while `array` owns the flat
//! `SqlArray` text and binary codecs.

mod array;
mod decode;
mod fts;
mod fts_query;
mod net;
mod numeric;
mod record;
mod temporal;

use core::{
  cell::RefCell,
  fmt::{self, Write as _},
  result::Result as StdResult,
  str,
};
use std::net::IpAddr;

use anydb_base::{
  Datum, JsonbDoc, OidMap, OwnedDatum, SqlArray, SqlArrayBuilder, SqlArrayRef, SqlDecimal,
  SqlInterval, parse_fixed_offset, parse_inet, parse_pg_bool, write_date, write_mac, write_time,
  write_time_tz,
};
use anydb_hash::{Hash16, Hash32};
use anydb_int::{
  ExtInt, Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128,
};
use anydb_spi_type::{BitRef, SqlType, TsQueryRef, TsVectorRef};
pub use array::{
  decode_array_binary, decode_array_text, decode_pg_array_binary, decode_pg_array_binary_with,
  decode_pg_array_binary_with_limit, decode_pg_array_text, encode_array_binary, encode_array_text,
  write_pg_array_binary, write_pg_array_binary_oid,
};
use array::{decode_pg_array_binary_with_buf, decode_pg_array_text_with_buf};
use fts::{
  decode_tsvector_binary, parse_tsquery_text, parse_tsvector_text, write_tsquery_text,
  write_tsvector_binary, write_tsvector_text,
};
use fts_query::{decode_tsquery_binary, write_tsquery_binary};
use ipnet::IpNet;
use itoa::Buffer as ItoaBuffer;
use jiff::{
  Error as JiffError, Timestamp,
  fmt::{Write as JiffWrite, strtime::BrokenDownTime},
  tz::{Offset, TimeZone},
};
use net::{
  parse_macaddr, parse_macaddr8, read_inet_binary, read_macaddr8_binary, require_cidr, write_cidr,
  write_inet, write_inet_binary,
};
pub use numeric::NumericBudget;
use numeric::{read_numeric_binary, write_numeric_binary};
pub use pg_temporal_wire::{PG_EPOCH_UNIX_DAY, PG_EPOCH_UNIX_MICRO};
pub use record::{
  ArrayDimHead, ArrayHead, RECORD_ARRAY_OID, RECORD_OID, RecordArrayData, RecordField,
  RecordFieldHead, RecordFieldValue, RecordHead, UNKNOWN_OID, decode_record_array_binary,
  decode_record_binary, encode_record_array_binary, encode_record_array_shaped,
  encode_record_binary,
};
use smallvec::SmallVec;
use temporal::{
  decode_date, decode_interval, decode_time_tz, decode_timestamp, encode_date_binary,
  encode_interval_binary, encode_time_tz_binary, encode_timestamp_binary, parse_date,
  parse_interval, parse_time_of_day, parse_time_tz, parse_timestamp, parse_timestamp_tz,
  write_timestamp,
};
use uuid::Uuid;
use zmij::Buffer as ZmijBuffer;

use crate::{
  buf::{Reader, nullable_len},
  error::{ProtoError, Result},
  limit::MAX_ARRAY_LEN,
  oid::FormatCode,
  repl::PgLsn,
};

/// IPv4 family code used by the PostgreSQL `inet` binary format.
const PGSQL_AF_INET: u8 = 2;
/// IPv6 family code used by the PostgreSQL `inet` binary format.
const PGSQL_AF_INET6: u8 = 3;

/// Adapts a byte buffer to `core::fmt::Write` so values format without a heap
/// intermediate.
struct VecWriter<'a>(&'a mut Vec<u8>);

impl fmt::Write for VecWriter<'_> {
  fn write_str(&mut self, text: &str) -> fmt::Result {
    self.0.extend_from_slice(text.as_bytes());
    Ok(())
  }
}

impl JiffWrite for VecWriter<'_> {
  fn write_str(&mut self, text: &str) -> StdResult<(), JiffError> {
    self.0.extend_from_slice(text.as_bytes());
    Ok(())
  }
}

/// Writes a scalar in PostgreSQL text format.
pub fn encode_datum_text(datum: Datum<'_>, out: &mut Vec<u8>) -> Result<()> {
  match datum {
    Datum::Null => return Err(ProtoError::BadValue("null datum")),
    Datum::Bool(value) => out.push(if value { b't' } else { b'f' }),
    Datum::Int1(value) => push_int(out, value),
    Datum::Uint1(value) => push_int(out, value),
    Datum::Int2(value) => push_int(out, value),
    Datum::Uint2(value) => push_int(out, value),
    Datum::Int4(value) => push_int(out, value),
    Datum::Uint4(value) => push_int(out, value),
    Datum::Int8(value) => push_int(out, value),
    Datum::Uint8(value) => push_int(out, value),
    Datum::Int128(value) => push_int(out, value.get()),
    Datum::Uint128(value) => push_int(out, value.get()),
    Datum::Float4(value) => write_f32(out, value),
    Datum::Float8(value) => write_f64(out, value),
    Datum::Text(value) => out.extend_from_slice(value.as_bytes()),
    Datum::Bytea(value) => pg_bytea::write(value, out),
    Datum::Uuid(value) => out.extend_from_slice(
      value
        .as_hyphenated()
        .encode_lower(&mut Uuid::encode_buffer())
        .as_bytes(),
    ),
    Datum::Hash16(value) => {
      let mut buf = [0_u8; Hash16::PG_TEXT_LEN];
      let len = value.write_pg_hex_buf(&mut buf);
      out.extend_from_slice(&buf[..len]);
    }
    Datum::Hash32(value) => {
      let mut buf = [0_u8; Hash32::PG_TEXT_LEN];
      let len = Hash32::new(*value).write_pg_hex_buf(&mut buf);
      out.extend_from_slice(&buf[..len]);
    }
    Datum::Timestamp(value) => write_timestamp(out, value)?,
    Datum::Date(epoch_day) => {
      write_date(&mut VecWriter(out), epoch_day).map_err(|_| ProtoError::BadValue("date"))?
    }
    Datum::Time(micro) => {
      write_time(&mut VecWriter(out), micro).map_err(|_| ProtoError::BadValue("time"))?
    }
    Datum::TimeTz(micro, offset) => write_time_tz(&mut VecWriter(out), micro, offset)
      .map_err(|_| ProtoError::BadValue("timetz"))?,
    Datum::Interval(value) => {
      write!(VecWriter(out), "{value}").map_err(|_| ProtoError::BadValue("interval"))?;
    }
    Datum::Vector(value) => write_vector(out, value),
    Datum::Oid(value) => push_int(out, value),
    Datum::Jsonb(view) => view
      .try_write_json(out)
      .map_err(|_| ProtoError::BadValue("jsonb"))?,
    Datum::Inet(value) => write_inet(out, &value)?,
    Datum::Numeric(value) => value.write_text_bytes(out),
    Datum::Array(arr) => arr
      .try_write_pg_text(out)
      .map_err(|_| ProtoError::BadValue("array"))?,
    Datum::MacAddr(bytes) => {
      let _ = write_mac(&mut VecWriter(out), &bytes);
    }
    Datum::MacAddr8(bytes) => {
      let _ = write_mac(&mut VecWriter(out), &bytes);
    }
    Datum::Bit(bits) => write_bit_text(out, bits),
    Datum::TsVector(tsvec) => write_tsvector_text(out, tsvec)?,
    Datum::TsQuery(tsq) => write_tsquery_text(out, tsq)?,
  }
  Ok(())
}

/// Writes a scalar in PostgreSQL binary format.
pub fn encode_datum_binary(datum: Datum<'_>, out: &mut Vec<u8>) -> Result<()> {
  match datum {
    Datum::Null => return Err(ProtoError::BadValue("null datum")),
    Datum::Bool(value) => out.push(u8::from(value)),
    Datum::Int1(value) => out.push(value as u8),
    Datum::Uint1(value) => out.push(value),
    Datum::Int2(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Uint2(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Int4(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Uint4(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Int8(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Uint8(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Int128(value) => out.extend_from_slice(&value.get().to_be_bytes()),
    Datum::Uint128(value) => out.extend_from_slice(&value.get().to_be_bytes()),
    Datum::Float4(value) => out.extend_from_slice(&value.to_bits().to_be_bytes()),
    Datum::Float8(value) => out.extend_from_slice(&value.to_bits().to_be_bytes()),
    Datum::Text(value) => out.extend_from_slice(value.as_bytes()),
    Datum::Bytea(value) => out.extend_from_slice(value),
    Datum::Uuid(value) => out.extend_from_slice(value.as_bytes()),
    Datum::Hash16(value) => out.extend_from_slice(value.as_bytes()),
    Datum::Hash32(value) => out.extend_from_slice(value),
    Datum::Timestamp(value) => encode_timestamp_binary(out, value)?,
    Datum::Date(epoch_day) => encode_date_binary(out, epoch_day)?,
    Datum::Time(micro) => out.extend_from_slice(&micro.to_be_bytes()),
    Datum::TimeTz(micro, offset) => encode_time_tz_binary(out, micro, offset)?,
    Datum::Interval(value) => encode_interval_binary(out, value),
    Datum::Vector(value) => {
      let dim = u16::try_from(value.len()).map_err(|_| ProtoError::BadValue("vector"))?;
      out.extend_from_slice(&dim.to_be_bytes());
      out.extend_from_slice(&0_u16.to_be_bytes());
      for item in value {
        out.extend_from_slice(&item.to_bits().to_be_bytes());
      }
    }
    Datum::Oid(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Jsonb(view) => {
      // The binary `jsonb` format starts with a version byte.
      let start = out.len();
      out.push(1);
      if view.try_write_json(out).is_err() {
        out.truncate(start);
        return Err(ProtoError::BadValue("jsonb"));
      }
    }
    Datum::Inet(value) => write_inet_binary(out, &value, false),
    Datum::Numeric(value) => write_numeric_binary(out, value)?,
    Datum::Array(arr) => write_pg_array_binary(arr, out)?,
    Datum::MacAddr(bytes) => out.extend_from_slice(&bytes),
    Datum::MacAddr8(bytes) => out.extend_from_slice(&bytes),
    Datum::Bit(bits) => write_bit_binary_ref(out, bits)?,
    Datum::TsVector(tsvec) => write_tsvector_binary(out, tsvec)?,
    Datum::TsQuery(tsq) => write_tsquery_binary(out, tsq)?,
  }
  Ok(())
}

/// Writes a `vector` value in pgvector's text form: `[x,y,z]`.
fn write_vector(out: &mut Vec<u8>, value: &[f32]) {
  let mut buf = ZmijBuffer::new();
  out.push(b'[');
  for (index, item) in value.iter().enumerate() {
    if index != 0 {
      out.push(b',');
    }
    out.extend_from_slice(buf.format(*item).as_bytes());
  }
  out.push(b']');
}

/// Writes a scalar in the requested wire format.
#[inline]
pub fn encode_datum(datum: Datum<'_>, format: FormatCode, out: &mut Vec<u8>) -> Result<()> {
  match format {
    FormatCode::Text => encode_datum_text(datum, out),
    FormatCode::Binary => encode_datum_binary(datum, out),
  }
}

/// Writes a scalar in the requested wire format, using the column type where
/// `Datum` alone cannot distinguish it.
///
/// Two cases need the column type: `inet` versus `cidr` both arrive as
/// [`Datum::Inet`], but their text prefix and binary `is_cidr` flag differ; and
/// `timestamptz` shares [`Datum::Timestamp`], but its text form appends the
/// `+00` UTC offset.
pub fn encode_datum_typed(
  sql_type: SqlType,
  datum: Datum<'_>,
  format: FormatCode,
  out: &mut Vec<u8>,
) -> Result<()> {
  encode_datum_typed_tz(sql_type, datum, format, out, None)
}

/// Session time zone prepared once and reused for every result cell.
///
/// The wrapper keeps the wire codec independent from the engine's dependency
/// graph while still parsing an IANA name or numeric offset only once.
#[derive(Debug, Clone)]
pub struct TimeZoneSpec(TimeZone);

impl TimeZoneSpec {
  /// Parses an IANA name or numeric offset, falling back to UTC.
  pub fn parse(raw: &str) -> Self {
    let raw = raw.trim();
    if let Ok(zone) = TimeZone::get(raw) {
      return Self(zone);
    }
    if let Some(sec) = parse_fixed_offset(raw)
      && let Some(zone) = Self::from_seconds(sec)
    {
      return zone;
    }
    // `UTC+8` and `GMT-5` are POSIX zones, whose offset sign is inverted.
    if let Ok(zone) = TimeZone::posix(raw) {
      return Self(zone);
    }
    Self(TimeZone::UTC)
  }

  /// Fixed-offset zone built from seconds east of UTC.
  pub fn from_seconds(sec: i32) -> Option<Self> {
    Offset::from_seconds(sec)
      .ok()
      .map(|offset| Self(TimeZone::fixed(offset)))
  }
}

/// Writes a scalar in the requested wire format under a session time zone.
///
/// `timestamptz` text carries the numeric offset of `time_zone`; `None` keeps
/// the stateless UTC rendering.
pub fn encode_datum_typed_tz(
  sql_type: SqlType,
  datum: Datum<'_>,
  format: FormatCode,
  out: &mut Vec<u8>,
  time_zone: Option<&TimeZoneSpec>,
) -> Result<()> {
  if let Some(actual) = datum.sql_type()
    && !datum_matches(sql_type, actual)
    // An `unknown` declaration defers to the concrete element type carried by
    // a packed array value.
    && !(sql_type == SqlType::Unknown && matches!(datum, Datum::Array(_)))
  {
    return Err(ProtoError::BadValue("datum type"));
  }
  // A text-like array such as `name[]` or `text[]` shares one storage layout,
  // and a composite array keeps an opaque payload; the declared element OID is
  // written by the array encoder, so equivalent payloads are accepted here.
  if let Datum::Array(arr) = datum
    && let Some(expected_elem) = sql_type.array_element()
    && arr.elem_type() != expected_elem
    && !array_elem_compatible(expected_elem, arr.elem_type())
  {
    return Err(ProtoError::BadValue("array element type"));
  }
  if let Datum::Timestamp(value) = datum
    && sql_type == SqlType::TimestampTz
    && format == FormatCode::Text
  {
    write_timestamp_tz(out, value, time_zone)?;
    return Ok(());
  }
  if let Datum::Array(arr) = datum
    && format == FormatCode::Text
    && let Some(elem_type) = typed_array_elem(sql_type, arr.elem_type())
  {
    write_typed_array_text(arr, Some(elem_type), out, time_zone)?;
    return Ok(());
  }
  match (sql_type, format, datum) {
    (SqlType::Bit | SqlType::VarBit, FormatCode::Binary, Datum::Text(bits)) => {
      write_bit_binary(out, bits)
    }
    (SqlType::MacAddr, FormatCode::Binary, Datum::Text(text)) => {
      out.extend_from_slice(&parse_macaddr(text)?);
      Ok(())
    }
    (SqlType::MacAddr8, FormatCode::Binary, Datum::Text(text)) => {
      out.extend_from_slice(&parse_macaddr8(text)?);
      Ok(())
    }
    (SqlType::Hash16, FormatCode::Binary, Datum::Text(text)) => {
      let parsed = Hash16::parse_text(text).map_err(|_| ProtoError::BadValue("hash16"))?;
      out.extend_from_slice(parsed.as_bytes());
      Ok(())
    }
    (SqlType::Hash32, FormatCode::Binary, Datum::Text(text)) => {
      let parsed = Hash32::parse_text(text).map_err(|_| ProtoError::BadValue("hash32"))?;
      out.extend_from_slice(parsed.as_bytes());
      Ok(())
    }
    (SqlType::TsVector, FormatCode::Binary, Datum::Text(text)) => with_fts_wire_scratch(|wire| {
      parse_tsvector_text(text, wire)?;
      let tsvec = TsVectorRef::from_wire(wire).map_err(|_| ProtoError::BadValue("tsvector"))?;
      write_tsvector_binary(out, tsvec)
    }),
    (SqlType::TsQuery, FormatCode::Binary, Datum::Text(text)) => with_fts_wire_scratch(|wire| {
      parse_tsquery_text(text, wire)?;
      let tsq = TsQueryRef::from_wire(wire).map_err(|_| ProtoError::BadValue("tsquery"))?;
      write_tsquery_binary(out, tsq)
    }),
    (SqlType::PgLsn, FormatCode::Text, Datum::Uint8(raw)) => {
      write!(VecWriter(out), "{}", PgLsn(raw)).map_err(|_| ProtoError::BadValue("pg lsn"))
    }
    (SqlType::Cidr, FormatCode::Text, Datum::Inet(net)) => write_cidr(out, &net),
    (SqlType::Cidr, FormatCode::Binary, Datum::Inet(net)) => {
      // `cidr_recv` rejects host bits, so truncate before encoding.
      write_inet_binary(out, &net.trunc(), true);
      Ok(())
    }
    (SqlType::Inet, FormatCode::Text, Datum::Inet(net)) => write_inet(out, &net),
    (_, FormatCode::Binary, Datum::Array(arr)) if sql_type.is_array() => {
      let elem_oid = OidMap::oid(sql_type.array_element().unwrap_or_else(|| arr.elem_type()));
      write_pg_array_binary_oid(arr, elem_oid.0, out)
    }
    _ => encode_datum(datum, format, out),
  }
}

/// Whether a packed array element may stand in for a declared element type.
pub(crate) fn array_elem_compatible(expected: SqlType, actual: SqlType) -> bool {
  fn text_like(ty: SqlType) -> bool {
    matches!(
      ty,
      SqlType::Text
        | SqlType::Varchar
        | SqlType::Bpchar
        | SqlType::Char
        | SqlType::Name
        | SqlType::Cstring
        | SqlType::Citext
        | SqlType::Hstore
        | SqlType::Unknown
    )
  }
  expected == actual
    || (text_like(expected) && text_like(actual))
    || (matches!(expected, SqlType::Bit | SqlType::VarBit)
      && matches!(actual, SqlType::Bit | SqlType::VarBit))
    || (expected == SqlType::Record
      && matches!(
        actual,
        SqlType::Bytea | SqlType::Text | SqlType::Unknown | SqlType::Record
      ))
}

/// Renders a `timestamptz` as wall-clock text plus its numeric UTC offset.
fn write_timestamp_tz(
  out: &mut Vec<u8>,
  timestamp: Timestamp,
  time_zone: Option<&TimeZoneSpec>,
) -> Result<()> {
  let Some(time_zone) = time_zone else {
    write_timestamp(out, timestamp)?;
    out.extend_from_slice(b"+00");
    return Ok(());
  };
  let offset = time_zone.0.to_offset(timestamp).seconds();
  let local_micro = timestamp
    .as_microsecond()
    .checked_add(i64::from(offset).saturating_mul(1_000_000))
    .ok_or(ProtoError::BadValue("timestamptz"))?;
  let local =
    Timestamp::from_microsecond(local_micro).map_err(|_| ProtoError::BadValue("timestamptz"))?;
  write_timestamp(out, local)?;
  write_utc_offset(out, offset);
  Ok(())
}

/// Appends one PostgreSQL numeric UTC offset, such as `+08` or `-05:30`.
fn write_utc_offset(out: &mut Vec<u8>, offset: i32) {
  let sign = if offset < 0 { '-' } else { '+' };
  let abs = offset.unsigned_abs();
  let hour = abs / 3_600;
  let minute = (abs % 3_600) / 60;
  let second = abs % 60;
  let _ = write!(VecWriter(out), "{sign}{hour:02}");
  if minute != 0 || second != 0 {
    let _ = write!(VecWriter(out), ":{minute:02}");
  }
  if second != 0 {
    let _ = write!(VecWriter(out), ":{second:02}");
  }
}

/// Element type whose text needs [`encode_datum_typed_tz`] rather than the
/// shared array writer.
///
/// `timestamptz[]` and `cidr[]` cannot use the shared array text writer: the
/// former appends a UTC offset and the latter truncates host bits. A
/// polymorphic `anyarray`/`unknown` declaration inherits the concrete element
/// type carried by the array value itself.
fn typed_array_elem(declared: SqlType, actual: SqlType) -> Option<SqlType> {
  match declared {
    SqlType::TimestampTzArray => Some(SqlType::TimestampTz),
    SqlType::CidrArray => Some(SqlType::Cidr),
    SqlType::AnyArray | SqlType::Unknown
      if matches!(
        actual,
        SqlType::TimestampTz | SqlType::Cidr | SqlType::TsVector | SqlType::TsQuery
      ) =>
    {
      Some(actual)
    }
    _ => None,
  }
}

/// Maximum array dimensionality, mirroring the storage codec.
const MAX_ARRAY_NDIM: usize = 6;
/// Maximum scratch capacity retained in thread-local buffers.
const MAX_TLS_SCRATCH_CAP: usize = 64 * 1024;

/// Runs `f` with a reusable bounded thread-local wire scratch buffer.
fn with_fts_wire_scratch<R>(f: impl FnOnce(&mut Vec<u8>) -> Result<R>) -> Result<R> {
  thread_local! {
    static FTS_WIRE_SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
  }
  FTS_WIRE_SCRATCH.with(|cell| {
    if let Ok(mut guard) = cell.try_borrow_mut() {
      guard.clear();
      let res = f(&mut guard);
      guard.clear();
      if guard.capacity() > MAX_TLS_SCRATCH_CAP {
        guard.shrink_to(MAX_TLS_SCRATCH_CAP);
      }
      res
    } else {
      let mut local = Vec::new();
      f(&mut local)
    }
  })
}

/// Renders an array whose elements need the typed scalar codec.
///
/// Multi-dimensional arrays keep their nested braces: `{{a,b},{c,d}}`.
fn write_typed_array_text(
  arr: SqlArrayRef<'_>,
  elem_type: Option<SqlType>,
  out: &mut Vec<u8>,
  time_zone: Option<&TimeZoneSpec>,
) -> Result<()> {
  let Some(elem_type) = elem_type else {
    return encode_datum(Datum::Array(arr), FormatCode::Text, out);
  };
  let len = arr.len();
  if len == 0 {
    out.extend_from_slice(b"{}");
    return Ok(());
  }
  let ndim = arr.ndim();
  if ndim == 0 || ndim > MAX_ARRAY_NDIM {
    return Err(ProtoError::BadValue("array dims"));
  }
  let mut dim_li = [0_usize; MAX_ARRAY_NDIM];
  let mut total = 1_usize;
  for (index, slot) in dim_li.iter_mut().enumerate().take(ndim) {
    let raw_dim = arr
      .dim_len(index)
      .ok_or(ProtoError::BadValue("array dims"))?;
    let dim_len = usize::try_from(raw_dim).map_err(|_| ProtoError::BadValue("array dims"))?;
    *slot = dim_len;
    total = total.checked_mul(dim_len).ok_or(ProtoError::TooLarge)?;
  }
  if total != len {
    return Err(ProtoError::BadValue("array dims"));
  }
  let start = out.len();
  let mut flat = 0_usize;
  let mut writer = TypedArrayText {
    out,
    time_zone,
    scratch: Vec::new(),
  };
  let res = writer.dim(arr, &dim_li[..ndim], &mut flat, elem_type);
  if res.is_err() {
    out.truncate(start);
  }
  res
}

/// Nested typed-array text writer with one reusable element buffer.
struct TypedArrayText<'a> {
  out: &'a mut Vec<u8>,
  time_zone: Option<&'a TimeZoneSpec>,
  scratch: Vec<u8>,
}

impl TypedArrayText<'_> {
  /// Writes one nested array dimension, consuming the flat element index.
  fn dim(
    &mut self,
    arr: SqlArrayRef<'_>,
    dim_li: &[usize],
    flat: &mut usize,
    elem_type: SqlType,
  ) -> Result<()> {
    self.out.push(b'{');
    let count = dim_li.first().copied().unwrap_or(0);
    for index in 0..count {
      if index != 0 {
        self.out.push(b',');
      }
      if dim_li.len() > 1 {
        self.dim(arr, &dim_li[1..], flat, elem_type)?;
        continue;
      }
      let value = arr
        .get_owned(*flat)
        .ok_or(ProtoError::BadValue("array element"))?;
      *flat += 1;
      if matches!(value, OwnedDatum::Null) {
        self.out.extend_from_slice(b"NULL");
        continue;
      }
      self.scratch.clear();
      encode_datum_typed_tz(
        elem_type,
        value.as_datum(),
        FormatCode::Text,
        &mut self.scratch,
        self.time_zone,
      )?;
      write_quoted_array_elem(&self.scratch, self.out);
    }
    self.out.push(b'}');
    Ok(())
  }
}

/// Quotes one array element with PostgreSQL's array-literal rules.
fn write_quoted_array_elem(elem: &[u8], out: &mut Vec<u8>) {
  let needs_quote = elem.is_empty()
    || elem.eq_ignore_ascii_case(b"NULL")
    || elem
      .iter()
      .any(|byte| matches!(byte, b'{' | b'}' | b',' | b'"' | b'\\') || byte.is_ascii_whitespace());
  if !needs_quote {
    out.extend_from_slice(elem);
    return;
  }
  out.push(b'"');
  for &byte in elem {
    if matches!(byte, b'"' | b'\\') {
      out.push(b'\\');
    }
    out.push(byte);
  }
  out.push(b'"');
}

/// Writes PostgreSQL's binary `bit`/`varbit` form: a bit count followed by
/// MSB-first packed bytes.
fn write_bit_binary(out: &mut Vec<u8>, bits: &str) -> Result<()> {
  let bit_cnt = i32::try_from(bits.len()).map_err(|_| ProtoError::BadValue("varbit"))?;
  out.extend_from_slice(&bit_cnt.to_be_bytes());
  let mut byte = 0_u8;
  let mut used = 0_u8;
  for bit in bits.bytes() {
    match bit {
      b'0' => byte <<= 1,
      b'1' => {
        byte = (byte << 1) | 1;
      }
      _ => return Err(ProtoError::BadValue("varbit")),
    }
    used += 1;
    if used == 8 {
      out.push(byte);
      byte = 0;
      used = 0;
    }
  }
  if used > 0 {
    out.push(byte << (8 - used));
  }
  Ok(())
}

/// Writes a compact [`BitRef`] in PostgreSQL text (`'0'`/`'1'`) form.
fn write_bit_text(out: &mut Vec<u8>, bits: BitRef<'_>) {
  let bit_cnt = bits.bit_len();
  let payload = bits.payload();
  out.reserve(usize::try_from(bit_cnt).unwrap_or(0));
  for (idx, &byte) in payload.iter().enumerate() {
    let rem = bit_cnt.saturating_sub((idx as u64) * 8);
    let used = rem.min(8) as u32;
    for shift in (8 - used..8).rev() {
      out.push(if (byte & (1 << shift)) == 0 {
        b'0'
      } else {
        b'1'
      });
    }
  }
}

/// Writes a compact [`BitRef`] in PostgreSQL `varbit_send` binary wire form.
fn write_bit_binary_ref(out: &mut Vec<u8>, bits: BitRef<'_>) -> Result<()> {
  let bit_cnt = i32::try_from(bits.bit_len()).map_err(|_| ProtoError::BadValue("varbit"))?;
  out.extend_from_slice(&bit_cnt.to_be_bytes());
  out.extend_from_slice(bits.payload());
  Ok(())
}

/// Whether a decoded `Datum::sql_type()` value satisfies target schema type `sql_type`.
#[must_use]
pub fn datum_matches(sql_type: SqlType, actual: SqlType) -> bool {
  match sql_type {
    SqlType::Char
    | SqlType::Name
    | SqlType::Varchar
    | SqlType::Bpchar
    | SqlType::Cstring
    | SqlType::Json
    | SqlType::Unknown
    | SqlType::Citext
    | SqlType::Hstore
    // Geometric, monetary and catalog types travel through the engine as text.
    | SqlType::Point
    | SqlType::Lseg
    | SqlType::Path
    | SqlType::Box
    | SqlType::Polygon
    | SqlType::Line
    | SqlType::Circle
    | SqlType::Money
    | SqlType::Xml
    | SqlType::AclItem
    | SqlType::Int2Vector
    | SqlType::OidVector => actual == SqlType::Text,
    SqlType::Bit | SqlType::VarBit => matches!(actual, SqlType::Bit | SqlType::VarBit | SqlType::Text),
    SqlType::MacAddr => matches!(actual, SqlType::MacAddr | SqlType::Text),
    SqlType::MacAddr8 => matches!(actual, SqlType::MacAddr8 | SqlType::Text),
    SqlType::Hash16 => matches!(actual, SqlType::Hash16 | SqlType::Text | SqlType::Bytea),
    SqlType::Hash32 => matches!(actual, SqlType::Hash32 | SqlType::Text | SqlType::Bytea),
    SqlType::TsVector => matches!(actual, SqlType::TsVector | SqlType::Text),
    SqlType::TsQuery => matches!(actual, SqlType::TsQuery | SqlType::Text),
    SqlType::TimestampTz => actual == SqlType::Timestamp,
    SqlType::Cidr => actual == SqlType::Inet,
    SqlType::Oid => actual == SqlType::Oid || actual == SqlType::Uint4,
    SqlType::Xid | SqlType::Cid => actual == SqlType::Uint4,
    SqlType::PgLsn => actual == SqlType::Uint8,
    SqlType::AnyArray => actual == SqlType::AnyArray,
    // `record` and `record[]` parameters and results travel through the engine
    // as their opaque wire payload, so either a byte string or text satisfies
    // the declared type.
    SqlType::Record => matches!(actual, SqlType::Bytea | SqlType::Text),
    SqlType::RecordArray => {
      matches!(actual, SqlType::Bytea | SqlType::Text | SqlType::AnyArray)
    }
    // A concrete array type still accepts an array datum, whose element type
    // is carried by the packed value rather than by `Datum::sql_type()`.
    other if other.is_array() => actual == SqlType::AnyArray,
    _ => actual == sql_type,
  }
}

pub use decode::{DecodeBuf, decode_jsonb_binary, decode_jsonb_text};

#[inline]
fn raw_str(raw: &[u8]) -> Result<&str> {
  Ok(str::from_utf8(raw)?)
}

#[inline]
fn push_int<T: itoa::Integer>(out: &mut Vec<u8>, value: T) {
  out.extend_from_slice(ItoaBuffer::new().format(value).as_bytes());
}

fn write_f32(out: &mut Vec<u8>, value: f32) {
  if value.is_nan() {
    out.extend_from_slice(b"NaN");
  } else if value.is_infinite() {
    out.extend_from_slice(if value.is_sign_negative() {
      &b"-Infinity"[..]
    } else {
      &b"Infinity"[..]
    });
  } else {
    out.extend_from_slice(ZmijBuffer::new().format_finite(value).as_bytes());
  }
}

fn write_f64(out: &mut Vec<u8>, value: f64) {
  if value.is_nan() {
    out.extend_from_slice(b"NaN");
  } else if value.is_infinite() {
    out.extend_from_slice(if value.is_sign_negative() {
      &b"-Infinity"[..]
    } else {
      &b"Infinity"[..]
    });
  } else {
    out.extend_from_slice(ZmijBuffer::new().format_finite(value).as_bytes());
  }
}

#[inline]
fn fixed<const N: usize>(raw: &[u8]) -> Result<[u8; N]> {
  raw.try_into().map_err(|_| ProtoError::Eof {
    need: N,
    got: raw.len(),
  })
}
