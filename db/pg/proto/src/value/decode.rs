//! Scalar decoders that borrow the input or use [`DecodeBuf`] scratch.

use core::{mem::size_of, str::FromStr};

use anydb_int::ExtIntError;

use super::*;

/// Scratch storage for decoding values that cannot borrow the input.
///
/// Text and byte strings borrow directly from the message. A `numeric` value
/// borrows the buffer's internal slot, a hex or octal `bytea` literal uses the
/// internal byte buffer, a `vector` uses the float buffer, `bit`/`varbit`
/// uses the bit buffer, and `tsvector`/`tsquery` use the compact FTS buffer.
#[derive(Debug, Default)]
pub struct DecodeBuf {
  numeric: Option<SqlDecimal>,
  bytea: Vec<u8>,
  vector: Vec<f32>,
  bit: Vec<u8>,
  ts_wire: Vec<u8>,
  array: Option<SqlArray>,
  jsonb: Option<JsonbDoc>,
  hash32: Option<Hash32>,
}

impl DecodeBuf {
  /// Creates an empty buffer.
  #[inline]
  pub fn new() -> Self {
    Self::default()
  }

  /// Clears every scratch slot before decoding one value.
  #[inline]
  fn reset(&mut self) {
    self.numeric = None;
    self.bytea.clear();
    self.vector.clear();
    self.bit.clear();
    self.ts_wire.clear();
    self.array = None;
    self.jsonb = None;
    self.hash32 = None;
  }

  /// Clears every scratch slot and caps retained heap capacity for TLS reuse.
  #[inline]
  pub(super) fn reset_bounded(&mut self) {
    self.reset();
    cap_vec(&mut self.bytea);
    cap_vec(&mut self.vector);
    cap_vec(&mut self.bit);
    cap_vec(&mut self.ts_wire);
  }

  /// Decodes one non-NULL value in text format.
  pub fn decode_text<'a>(&'a mut self, sql_type: SqlType, raw: &'a [u8]) -> Result<Datum<'a>> {
    self.reset();
    match sql_type {
      SqlType::Bool => parse_pg_bool(raw_str(raw)?)
        .map(Datum::Bool)
        .ok_or(ProtoError::BadValue("bool")),
      SqlType::Int1 => {
        parse_ext(raw, sql_type.name(), Int8::parse_text).map(|v| Datum::Int1(v.get()))
      }
      SqlType::Uint1 => {
        parse_ext(raw, sql_type.name(), Uint8::parse_text).map(|v| Datum::Uint1(v.get()))
      }
      SqlType::Int2 => {
        parse_ext(raw, sql_type.name(), Int16::parse_text).map(|v| Datum::Int2(v.get()))
      }
      SqlType::Uint2 => {
        parse_ext(raw, sql_type.name(), Uint16::parse_text).map(|v| Datum::Uint2(v.get()))
      }
      SqlType::Int4 => {
        parse_ext(raw, sql_type.name(), Int32::parse_text).map(|v| Datum::Int4(v.get()))
      }
      SqlType::Uint4 => {
        parse_ext(raw, sql_type.name(), Uint32::parse_text).map(|v| Datum::Uint4(v.get()))
      }
      SqlType::Oid => {
        parse_ext(raw, sql_type.name(), Uint32::parse_text).map(|v| Datum::Oid(v.get()))
      }
      SqlType::Xid | SqlType::Cid => {
        parse_ext(raw, sql_type.name(), Uint32::parse_text).map(|v| Datum::Uint4(v.get()))
      }
      SqlType::Int8 => {
        parse_ext(raw, sql_type.name(), Int64::parse_text).map(|v| Datum::Int8(v.get()))
      }
      SqlType::Uint8 => {
        parse_ext(raw, sql_type.name(), Uint64::parse_text).map(|v| Datum::Uint8(v.get()))
      }
      SqlType::Int128 => {
        parse_ext(raw, sql_type.name(), Int128::parse_text).map(|v| Datum::Int128(v.get().into()))
      }
      SqlType::Uint128 => {
        parse_ext(raw, sql_type.name(), Uint128::parse_text).map(|v| Datum::Uint128(v.get().into()))
      }
      SqlType::Float4 => parse_f32(raw_str(raw)?).map(Datum::Float4),
      SqlType::Float8 => parse_f64(raw_str(raw)?).map(Datum::Float8),
      SqlType::Text
      | SqlType::Char
      | SqlType::Name
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Cstring
      | SqlType::Citext
      | SqlType::Hstore
      | SqlType::Unknown => Ok(Datum::Text(raw_str(raw)?)),
      SqlType::Json => {
        let text = raw_str(raw)?;
        validate_json(text.as_bytes())?;
        Ok(Datum::Text(text))
      }
      SqlType::Record => Ok(Datum::Text(raw_str(raw)?)),
      SqlType::RecordArray => Ok(Datum::Text(raw_str(raw)?)),
      SqlType::Bytea => pg_bytea::decode(raw, &mut self.bytea)
        .map(Datum::Bytea)
        .map_err(|_| ProtoError::BadValue("bytea")),
      SqlType::Uuid => Uuid::parse_str(raw_str(raw)?)
        .map(Datum::Uuid)
        .map_err(|_| ProtoError::BadValue("uuid")),
      SqlType::Hash16 => Hash16::parse_bytes_hex(raw)
        .map(Datum::Hash16)
        .map_err(|_| ProtoError::BadValue("hash16")),
      SqlType::Hash32 => {
        self.hash32 =
          Some(Hash32::parse_bytes_hex(raw).map_err(|_| ProtoError::BadValue("hash32"))?);
        match self.hash32.as_ref() {
          Some(hash) => Ok(Datum::Hash32(hash.as_bytes())),
          None => Err(ProtoError::BadValue("hash32")),
        }
      }
      SqlType::Timestamp => parse_timestamp(raw_str(raw)?).map(Datum::Timestamp),
      SqlType::TimestampTz => parse_timestamp_tz(raw_str(raw)?).map(Datum::Timestamp),
      SqlType::Date => parse_date(raw_str(raw)?).map(Datum::Date),
      SqlType::Time => parse_time_of_day(raw_str(raw)?).map(Datum::Time),
      SqlType::TimeTz => {
        let (micro, offset) = parse_time_tz(raw_str(raw)?)?;
        Ok(Datum::TimeTz(micro, offset))
      }
      SqlType::Interval => parse_interval(raw_str(raw)?).map(Datum::Interval),
      SqlType::Vector => {
        let value_li = parse_vector(raw_str(raw)?, &mut self.vector)?;
        Ok(Datum::Vector(value_li))
      }
      SqlType::Jsonb => {
        self.jsonb =
          Some(JsonbDoc::from_json_bytes(raw).map_err(|_| ProtoError::BadValue("jsonb"))?);
        match self.jsonb.as_ref() {
          Some(doc) => Ok(Datum::Jsonb(doc.as_ref())),
          None => Err(ProtoError::BadValue("jsonb")),
        }
      }
      SqlType::PgLsn => parse_lsn(raw_str(raw)?).map(Datum::Uint8),
      SqlType::MacAddr => parse_macaddr(raw_str(raw)?).map(Datum::MacAddr),
      SqlType::MacAddr8 => parse_macaddr8(raw_str(raw)?).map(Datum::MacAddr8),
      SqlType::Bit | SqlType::VarBit => {
        encode_bit_text(raw_str(raw)?, &mut self.bit)?;
        BitRef::from_wire(&self.bit)
          .map(Datum::Bit)
          .map_err(|_| ProtoError::BadValue("varbit"))
      }
      SqlType::TsVector => {
        parse_tsvector_text(raw_str(raw)?, &mut self.ts_wire)?;
        TsVectorRef::from_wire(&self.ts_wire)
          .map(Datum::TsVector)
          .map_err(|_| ProtoError::BadValue("tsvector"))
      }
      SqlType::TsQuery => {
        parse_tsquery_text(raw_str(raw)?, &mut self.ts_wire)?;
        TsQueryRef::from_wire(&self.ts_wire)
          .map(Datum::TsQuery)
          .map_err(|_| ProtoError::BadValue("tsquery"))
      }
      SqlType::Inet => parse_inet(raw_str(raw)?)
        .map(Datum::Inet)
        .ok_or(ProtoError::BadValue("inet")),
      SqlType::Cidr => {
        let net = parse_inet(raw_str(raw)?).ok_or(ProtoError::BadValue("inet"))?;
        require_cidr(net).map(Datum::Inet)
      }
      SqlType::Numeric => {
        let value = raw_str(raw)?
          .trim_ascii()
          .parse::<SqlDecimal>()
          .map_err(|_| ProtoError::BadValue("numeric"))?;
        self.numeric = Some(value);
        match self.numeric.as_ref() {
          Some(value) => Ok(Datum::Numeric(value)),
          None => Err(ProtoError::BadValue("numeric")),
        }
      }
      other if other.is_array() => {
        let elem_ty = other
          .array_element()
          .ok_or(ProtoError::BadValue("array element type"))?;
        let arr = if elem_ty.is_array() {
          decode_pg_array_text(elem_ty, raw)?
        } else {
          decode_pg_array_text_with_buf(elem_ty, raw, self)?
        };
        self.array = Some(arr);
        match self.array.as_ref() {
          Some(arr) => Ok(Datum::Array(arr.as_ref())),
          None => Err(ProtoError::BadValue("array")),
        }
      }
      _ => Err(ProtoError::Unsupported(sql_type.name(), "text")),
    }
  }

  /// Decodes one non-NULL value in binary format.
  pub fn decode_binary<'a>(&'a mut self, sql_type: SqlType, raw: &'a [u8]) -> Result<Datum<'a>> {
    self.reset();
    match sql_type {
      SqlType::Bool => match raw {
        [0] => Ok(Datum::Bool(false)),
        [1] => Ok(Datum::Bool(true)),
        _ => Err(ProtoError::BadValue("bool")),
      },
      SqlType::Int1 => Ok(Datum::Int1(i8::from_be_bytes(fixed(raw)?))),
      SqlType::Uint1 => Ok(Datum::Uint1(fixed::<1>(raw)?[0])),
      SqlType::Int2 => Ok(Datum::Int2(i16::from_be_bytes(fixed(raw)?))),
      SqlType::Uint2 => Ok(Datum::Uint2(u16::from_be_bytes(fixed(raw)?))),
      SqlType::Int4 => Ok(Datum::Int4(i32::from_be_bytes(fixed(raw)?))),
      SqlType::Uint4 | SqlType::Xid | SqlType::Cid => {
        Ok(Datum::Uint4(u32::from_be_bytes(fixed(raw)?)))
      }
      SqlType::Oid => Ok(Datum::Oid(u32::from_be_bytes(fixed(raw)?))),
      SqlType::Int8 => Ok(Datum::Int8(i64::from_be_bytes(fixed(raw)?))),
      SqlType::Uint8 => Ok(Datum::Uint8(u64::from_be_bytes(fixed(raw)?))),
      SqlType::Int128 => Ok(Datum::Int128(i128::from_be_bytes(fixed(raw)?).into())),
      SqlType::Uint128 => Ok(Datum::Uint128(u128::from_be_bytes(fixed(raw)?).into())),
      SqlType::Float4 => Ok(Datum::Float4(f32::from_bits(u32::from_be_bytes(fixed(
        raw,
      )?)))),
      SqlType::Float8 => Ok(Datum::Float8(f64::from_bits(u64::from_be_bytes(fixed(
        raw,
      )?)))),
      SqlType::Text
      | SqlType::Char
      | SqlType::Name
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Cstring
      | SqlType::Citext
      | SqlType::Hstore
      | SqlType::Unknown => Ok(Datum::Text(raw_str(raw)?)),
      SqlType::Json => {
        let text = raw_str(raw)?;
        validate_json(text.as_bytes())?;
        Ok(Datum::Text(text))
      }
      SqlType::Record => {
        decode_record_binary(raw)?;
        Ok(Datum::Bytea(raw))
      }
      SqlType::RecordArray => {
        decode_record_array_binary(raw)?;
        Ok(Datum::Bytea(raw))
      }
      SqlType::Bytea => Ok(Datum::Bytea(raw)),
      SqlType::Uuid => Ok(Datum::Uuid(Uuid::from_bytes(fixed(raw)?))),
      SqlType::Hash16 => Ok(Datum::Hash16(Hash16::new(fixed(raw)?))),
      SqlType::Hash32 => {
        self.hash32 = Some(Hash32::new(fixed(raw)?));
        match self.hash32.as_ref() {
          Some(hash) => Ok(Datum::Hash32(hash.as_bytes())),
          None => Err(ProtoError::BadValue("hash32")),
        }
      }
      SqlType::Timestamp | SqlType::TimestampTz => decode_timestamp(raw),
      SqlType::Date => decode_date(raw),
      SqlType::Time => Ok(Datum::Time(i64::from_be_bytes(fixed(raw)?))),
      SqlType::TimeTz => decode_time_tz(raw),
      SqlType::Interval => decode_interval(raw),
      SqlType::Vector => {
        let value_li = decode_vector(raw, &mut self.vector)?;
        Ok(Datum::Vector(value_li))
      }
      SqlType::Jsonb => match raw.split_first() {
        // The binary `jsonb` payload starts with its format version.
        Some((&1, body)) => {
          self.jsonb =
            Some(JsonbDoc::from_json_bytes(body).map_err(|_| ProtoError::BadValue("jsonb"))?);
          match self.jsonb.as_ref() {
            Some(doc) => Ok(Datum::Jsonb(doc.as_ref())),
            None => Err(ProtoError::BadValue("jsonb")),
          }
        }
        _ => Err(ProtoError::BadValue("jsonb")),
      },
      SqlType::PgLsn => Ok(Datum::Uint8(u64::from_be_bytes(fixed(raw)?))),
      SqlType::MacAddr => Ok(Datum::MacAddr(fixed(raw)?)),
      SqlType::MacAddr8 => read_macaddr8_binary(raw).map(Datum::MacAddr8),
      SqlType::Bit | SqlType::VarBit => {
        decode_var_bit_wire(raw, &mut self.bit)?;
        BitRef::from_wire(&self.bit)
          .map(Datum::Bit)
          .map_err(|_| ProtoError::BadValue("varbit"))
      }
      SqlType::TsVector => {
        decode_tsvector_binary(raw, &mut self.ts_wire)?;
        TsVectorRef::from_wire(&self.ts_wire)
          .map(Datum::TsVector)
          .map_err(|_| ProtoError::BadValue("tsvector"))
      }
      SqlType::TsQuery => {
        decode_tsquery_binary(raw, &mut self.ts_wire)?;
        TsQueryRef::from_wire(&self.ts_wire)
          .map(Datum::TsQuery)
          .map_err(|_| ProtoError::BadValue("tsquery"))
      }
      SqlType::Inet => read_inet_binary(raw).map(Datum::Inet),
      SqlType::Cidr => require_cidr(read_inet_binary(raw)?).map(Datum::Inet),
      SqlType::Numeric => {
        self.numeric = Some(read_numeric_binary(raw)?);
        match self.numeric.as_ref() {
          Some(value) => Ok(Datum::Numeric(value)),
          None => Err(ProtoError::BadValue("numeric")),
        }
      }
      SqlType::AnyArray => {
        let arr = decode_pg_array_binary_with_buf(raw, self)?;
        self.array = Some(arr);
        match self.array.as_ref() {
          Some(arr) => Ok(Datum::Array(arr.as_ref())),
          None => Err(ProtoError::BadValue("array")),
        }
      }
      other if other.is_array() => {
        let expected_elem = other
          .array_element()
          .ok_or(ProtoError::BadValue("array element type"))?;
        let arr = decode_pg_array_binary_with_buf(raw, self)?;
        if !array_elem_compatible(expected_elem, arr.as_ref().elem_type()) {
          return Err(ProtoError::BadValue("array element type"));
        }
        self.array = Some(arr);
        match self.array.as_ref() {
          Some(arr) => Ok(Datum::Array(arr.as_ref())),
          None => Err(ProtoError::BadValue("array")),
        }
      }
      _ => Err(ProtoError::Unsupported(sql_type.name(), "binary")),
    }
  }

  /// Decodes one non-NULL value in the requested format.
  #[inline]
  pub fn decode<'a>(
    &'a mut self,
    sql_type: SqlType,
    format: FormatCode,
    raw: &'a [u8],
  ) -> Result<Datum<'a>> {
    match format {
      FormatCode::Text => self.decode_text(sql_type, raw),
      FormatCode::Binary => self.decode_binary(sql_type, raw),
    }
  }
}

/// Rejects malformed JSON input with a lightweight syntax check.
///
/// `json` keeps its original text, but a malformed document must fail at the
/// protocol boundary instead of reaching the expression evaluator.
#[inline]
fn validate_json(raw: &[u8]) -> Result<()> {
  JsonbDoc::from_json_bytes(raw)
    .map(|_| ())
    .map_err(|_| ProtoError::BadValue("json"))
}

#[inline]
fn parse_ext<T>(
  raw: &[u8],
  ty_name: &'static str,
  parse: impl Fn(&str) -> StdResult<T, ExtIntError>,
) -> Result<T> {
  let text = raw_str(raw)?;
  parse(text).map_err(|err| match err {
    ExtIntError::OutOfRange => ProtoError::OutOfRange(ty_name),
    _ => ProtoError::BadValue(ty_name),
  })
}

fn parse_f32(text: &str) -> Result<f32> {
  let text = text.trim_ascii();
  if text.eq_ignore_ascii_case("nan") {
    return Ok(f32::NAN);
  }
  if text.eq_ignore_ascii_case("infinity")
    || text.eq_ignore_ascii_case("inf")
    || text.eq_ignore_ascii_case("+infinity")
    || text.eq_ignore_ascii_case("+inf")
  {
    return Ok(f32::INFINITY);
  }
  if text.eq_ignore_ascii_case("-infinity") || text.eq_ignore_ascii_case("-inf") {
    return Ok(f32::NEG_INFINITY);
  }
  text.parse().map_err(|_| ProtoError::BadValue("float4"))
}

fn parse_f64(text: &str) -> Result<f64> {
  let text = text.trim_ascii();
  if text.eq_ignore_ascii_case("nan") {
    return Ok(f64::NAN);
  }
  if text.eq_ignore_ascii_case("infinity")
    || text.eq_ignore_ascii_case("inf")
    || text.eq_ignore_ascii_case("+infinity")
    || text.eq_ignore_ascii_case("+inf")
  {
    return Ok(f64::INFINITY);
  }
  if text.eq_ignore_ascii_case("-infinity") || text.eq_ignore_ascii_case("-inf") {
    return Ok(f64::NEG_INFINITY);
  }
  text.parse().map_err(|_| ProtoError::BadValue("float8"))
}

const MAX_VECTOR_DIM: usize = 16_000;

/// Parses pgvector's `[x,y,z]` text form.
fn parse_vector<'a>(text: &'a str, scratch: &'a mut Vec<f32>) -> Result<&'a [f32]> {
  let inner = text
    .trim_ascii()
    .strip_prefix('[')
    .and_then(|rest| rest.strip_suffix(']'))
    .ok_or(ProtoError::BadValue("vector"))?;
  scratch.clear();
  if inner.trim_ascii().is_empty() {
    return Err(ProtoError::BadValue("vector"));
  }
  for part in inner.split(',') {
    if scratch.len() >= MAX_VECTOR_DIM {
      return Err(ProtoError::BadValue("vector"));
    }
    let value = part
      .trim_ascii()
      .parse::<f32>()
      .map_err(|_| ProtoError::BadValue("vector"))?;
    if !value.is_finite() {
      return Err(ProtoError::BadValue("vector"));
    }
    scratch.push(if value == 0.0 { 0.0 } else { value });
  }
  Ok(scratch.as_slice())
}

/// Decodes pgvector's binary form: `i16_be(dim)`, `i16_be(reserved = 0)`, then `f32_be[]`.
fn decode_vector<'a>(raw: &'a [u8], scratch: &'a mut Vec<f32>) -> Result<&'a [f32]> {
  let mut r = Reader::new(raw);
  let dim_i16 = r.i16()?;
  let Ok(dim) = usize::try_from(dim_i16) else {
    return Err(ProtoError::BadValue("vector"));
  };
  if dim == 0 || dim > MAX_VECTOR_DIM {
    return Err(ProtoError::BadValue("vector"));
  }
  let reserved = r.u16()?;
  if reserved != 0 {
    return Err(ProtoError::BadValue("vector"));
  }
  let need = dim.checked_mul(4).ok_or(ProtoError::BadValue("vector"))?;
  if r.remaining() != need {
    return Err(ProtoError::BadValue("vector"));
  }
  scratch.clear();
  scratch.reserve(dim);
  for _ in 0..dim {
    let value = f32::from_bits(r.u32()?);
    if !value.is_finite() {
      return Err(ProtoError::BadValue("vector"));
    }
    scratch.push(if value == 0.0 { 0.0 } else { value });
  }
  r.finish()?;
  Ok(scratch.as_slice())
}

/// Parses `pg_lsn` text through [`PgLsn`], the single LSN parser.
fn parse_lsn(text: &str) -> Result<u64> {
  Ok(PgLsn::from_str(text.trim_ascii())?.as_u64())
}

#[inline]
fn cap_vec<T>(buf: &mut Vec<T>) {
  let max_elems = MAX_TLS_SCRATCH_CAP / size_of::<T>().max(1);
  if buf.capacity() > max_elems {
    buf.shrink_to(max_elems);
  }
}

#[inline]
fn push_bit_var_u64(out: &mut Vec<u8>, mut value: u64) {
  while value > 0x7f {
    out.push((value.to_le_bytes()[0] & 0x7f) | 0x80);
    value >>= 7;
  }
  out.push(value.to_le_bytes()[0]);
}

/// Packs a `'0'`/`'1'` text bit string into compact [`BitRef`] wire bytes.
fn encode_bit_text(bits: &str, out: &mut Vec<u8>) -> Result<()> {
  let bit_cnt = u64::try_from(bits.len()).map_err(|_| ProtoError::BadValue("varbit"))?;
  let byte_cnt = bits.len().div_ceil(8);
  out.clear();
  out.reserve(10 + byte_cnt);
  push_bit_var_u64(out, bit_cnt);
  let mut byte = 0_u8;
  let mut used = 0_u8;
  for bit in bits.bytes() {
    match bit {
      b'0' => byte <<= 1,
      b'1' => byte = (byte << 1) | 1,
      _ => {
        out.clear();
        return Err(ProtoError::BadValue("varbit"));
      }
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

/// Decodes PG `varbit_recv` binary bytes into compact [`BitRef`] wire bytes.
fn decode_var_bit_wire(raw: &[u8], out: &mut Vec<u8>) -> Result<()> {
  let mut r = Reader::new(raw);
  let bit_cnt = r.i32()?;
  let bit_cnt =
    usize::try_from(bit_cnt).map_err(|_| ProtoError::BadNumber("varbit", i64::from(bit_cnt)))?;
  let bit_cnt_u64 = u64::try_from(bit_cnt).map_err(|_| ProtoError::BadValue("varbit"))?;
  let byte_cnt = bit_cnt.div_ceil(8);
  let byte_li = r.take(byte_cnt)?;
  r.finish()?;
  out.clear();
  out.reserve(10 + byte_cnt);
  push_bit_var_u64(out, bit_cnt_u64);
  out.extend_from_slice(byte_li);
  let rem = bit_cnt % 8;
  if rem != 0
    && let Some(last) = out.last_mut()
  {
    *last &= !((1_u8 << (8 - rem)) - 1);
  }
  Ok(())
}

/// Decodes raw UTF-8 JSON text into an indexed binary [`JsonbDoc`].
pub fn decode_jsonb_text(raw: &[u8]) -> Result<JsonbDoc> {
  JsonbDoc::from_json_bytes(raw).map_err(|_| ProtoError::BadValue("jsonb"))
}

/// Decodes PostgreSQL wire binary `jsonb` (`[0x01, JSON...]`) into [`JsonbDoc`].
pub fn decode_jsonb_binary(raw: &[u8]) -> Result<JsonbDoc> {
  match raw.split_first() {
    Some((&1, body)) => JsonbDoc::from_json_bytes(body).map_err(|_| ProtoError::BadValue("jsonb")),
    _ => Err(ProtoError::BadValue("jsonb")),
  }
}
