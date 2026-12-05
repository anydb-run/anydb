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

use core::{fmt::Write as _, result::Result as StdResult, str::from_utf8};

use anydb_base::{ColId, JsonbDoc, OwnedDatum, PgArray, PgInterval, PgNumeric, SqlType};
use anydb_catalog::{ColumnMeta, TableMeta};
use anydb_tuple::{
  ChecksumSink, Error as AnyDbTupleError, RowChecksumSpec, RowColumn, RowV2, decode_comparable_f64,
  encode_row_with_checksum_stream, encode_value_f64,
};
use hipstr::{LocalHipByt, LocalHipStr};
use ipnet::IpNet;
use jiff::{Timestamp, civil::Date, tz::TimeZone};
use smallvec::SmallVec;
use uuid::Uuid;

use crate::error::{Error, Result};

/// Microseconds in one day.
const MICRO_PER_DAY: i64 = 86_400_000_000;
/// Bits of the packed MySQL time value.
const PACKED_YEAR_SHIFT: u32 = 50;
const PACKED_MONTH_SHIFT: u32 = 46;
const PACKED_DAY_SHIFT: u32 = 41;
const PACKED_HOUR_SHIFT: u32 = 36;
const PACKED_MINUTE_SHIFT: u32 = 30;
const PACKED_SECOND_SHIFT: u32 = 24;
/// Bytes needed for a decimal group of `0..=9` digits.
const DEC_DIG_2_BYTES: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
/// Decimal digits in one binary group.
const DEC_DIGITS_PER_WORD: usize = 9;
/// Largest `numeric` precision TiKV `MyDecimal` accepts.
const DEC_MAX_PRECISION: usize = 65;
/// Largest `numeric` scale TiKV `MyDecimal` accepts.
const DEC_MAX_FRACTION: usize = 30;
/// Local-only textual decimal payload marker (never a valid MyDecimal header).
const LOCAL_DECIMAL_TAG: u8 = 0xFF;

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
    // TiKV `TP_TIMESTAMP`/`TP_DATE` carry the packed MySQL `Time` as a
    // little-endian `u64`, not the Unix epoch offset.
    OwnedDatum::Timestamp(value) => {
      out.extend_from_slice(&pack_timestamp(value.as_microsecond())?.to_le_bytes());
    }
    OwnedDatum::Date(value) => {
      out.extend_from_slice(&pack_date(*value)?.to_le_bytes());
    }
    // TiKV `TP_DURATION` carries nanoseconds.
    OwnedDatum::Time(value) => {
      out.extend_from_slice(&value.saturating_mul(1_000).to_le_bytes());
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
    OwnedDatum::Jsonb(value) => out.extend_from_slice(value.as_slice()),
    OwnedDatum::Inet(value) => out.extend_from_slice(value.to_string().as_bytes()),
    OwnedDatum::Numeric(value) => encode_my_decimal(value, out)?,
    OwnedDatum::Array(value) => out.extend_from_slice(value.as_bytes()),
  }
  Ok(())
}

/// Decodes one tagless Row Format v2 column payload.
pub fn decode_v2_col(raw: &[u8], pg_type: SqlType) -> Result<OwnedDatum> {
  if pg_type.is_array() {
    return Ok(OwnedDatum::Array(
      PgArray::from_raw_bytes(LocalHipByt::from(raw)).ok_or(Error::CorruptRow("array payload"))?,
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
    | SqlType::Set64 => uint_datum(decode_v2_u64(raw)?, pg_type)?,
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
    SqlType::Date => OwnedDatum::Date(unpack_date(raw)?),
    SqlType::Timestamp | SqlType::TimestampTz => OwnedDatum::Timestamp(unpack_timestamp(raw)?),
    SqlType::Time => {
      let nanos: [u8; 8] = raw
        .try_into()
        .map_err(|_| Error::CorruptRow("duration v2 payload"))?;
      OwnedDatum::Time(i64::from_le_bytes(nanos) / 1_000)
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
    SqlType::Uint4 => {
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
        .or_else(|| JsonbDoc::from_json_bytes(raw).ok())
        .ok_or(Error::CorruptRow("jsonb payload"))?;
      OwnedDatum::Jsonb(doc.into_bytes())
    }
    SqlType::Inet | SqlType::Cidr => OwnedDatum::Inet(
      from_utf8(raw)
        .ok()
        .and_then(|text| text.parse::<IpNet>().ok())
        .ok_or(Error::CorruptRow("inet payload"))?,
    ),
    // `money` uses the numeric payload; casts and arithmetic treat it that way.
    SqlType::Numeric | SqlType::Money => decode_my_decimal(raw)?,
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

/// Packs one `date` into the MySQL `Time` layout TiKV stores.
fn pack_date(days: i32) -> Result<u64> {
  let micros = i64::from(days)
    .checked_mul(MICRO_PER_DAY)
    .ok_or(Error::CorruptRow("date out of range"))?;
  pack_micros(micros)
}

/// Packs one `timestamp` into the MySQL `Time` layout TiKV stores.
fn pack_timestamp(micros: i64) -> Result<u64> {
  pack_micros(micros)
}

/// Packs Unix microseconds as a UTC MySQL `Time` value.
fn pack_micros(micros: i64) -> Result<u64> {
  let stamp =
    Timestamp::from_microsecond(micros).map_err(|_| Error::CorruptRow("temporal value"))?;
  let zoned = stamp.to_zoned_datetime(TimeZone::UTC);
  Ok(pack_civil(CivilTime {
    year: u64::try_from(zoned.year()).map_err(|_| Error::CorruptRow("temporal year"))?,
    month: u64::try_from(zoned.month()).map_err(|_| Error::CorruptRow("temporal month"))?,
    day: u64::try_from(zoned.day()).map_err(|_| Error::CorruptRow("temporal day"))?,
    hour: u64::try_from(zoned.hour()).map_err(|_| Error::CorruptRow("temporal hour"))?,
    minute: u64::try_from(zoned.minute()).map_err(|_| Error::CorruptRow("temporal minute"))?,
    second: u64::try_from(zoned.second()).map_err(|_| Error::CorruptRow("temporal second"))?,
    micro: u64::try_from(zoned.subsec_nanosecond() / 1_000)
      .map_err(|_| Error::CorruptRow("temporal microsecond"))?,
  }))
}

/// One civil date-time used to build a packed MySQL `Time`.
struct CivilTime {
  year: u64,
  month: u64,
  day: u64,
  hour: u64,
  minute: u64,
  second: u64,
  micro: u64,
}

/// Packs one civil time into the TiKV MySQL `Time` bit layout.
const fn pack_civil(time: CivilTime) -> u64 {
  (time.year << PACKED_YEAR_SHIFT)
    | (time.month << PACKED_MONTH_SHIFT)
    | (time.day << PACKED_DAY_SHIFT)
    | (time.hour << PACKED_HOUR_SHIFT)
    | (time.minute << PACKED_MINUTE_SHIFT)
    | (time.second << PACKED_SECOND_SHIFT)
    | time.micro
}

/// Reads one fixed-width packed time payload.
fn unpack_packed(raw: &[u8]) -> Result<u64> {
  let chunk: [u8; 8] = raw
    .try_into()
    .map_err(|_| Error::CorruptRow("packed time width"))?;
  Ok(u64::from_le_bytes(chunk))
}

/// Rebuilds the UTC midnight microseconds of one packed time.
fn unpack_midnight(packed: u64) -> Result<i64> {
  let year = i16::try_from((packed >> PACKED_YEAR_SHIFT) & 0x3fff)
    .map_err(|_| Error::CorruptRow("packed year"))?;
  let month = i8::try_from((packed >> PACKED_MONTH_SHIFT) & 0xf)
    .map_err(|_| Error::CorruptRow("packed month"))?;
  let day = i8::try_from((packed >> PACKED_DAY_SHIFT) & 0x1f)
    .map_err(|_| Error::CorruptRow("packed day"))?;
  Ok(
    Date::new(year, month, day)
      .map_err(|_| Error::CorruptRow("packed date"))?
      .to_zoned_datetime(TimeZone::UTC)
      .map_err(|_| Error::CorruptRow("packed date"))?
      .timestamp()
      .as_microsecond(),
  )
}

/// Unpacks one packed `date` into Unix days.
fn unpack_date(raw: &[u8]) -> Result<i32> {
  let packed = unpack_packed(raw)?;
  let midnight = unpack_midnight(packed)?;
  i32::try_from(midnight.div_euclid(MICRO_PER_DAY))
    .map_err(|_| Error::CorruptRow("date out of range"))
}

/// Unpacks one packed `timestamp` into Unix microseconds.
fn unpack_timestamp(raw: &[u8]) -> Result<Timestamp> {
  let packed = unpack_packed(raw)?;
  let midnight = unpack_midnight(packed)?;
  let hour = ((packed >> PACKED_HOUR_SHIFT) & 0x1f) as i64;
  let minute = ((packed >> PACKED_MINUTE_SHIFT) & 0x3f) as i64;
  let second = ((packed >> PACKED_SECOND_SHIFT) & 0x3f) as i64;
  let micro = (packed & 0xff_ffff) as i64;
  let offset = hour
    .checked_mul(3_600_000_000)
    .and_then(|value| value.checked_add(minute.checked_mul(60_000_000)?))
    .and_then(|value| value.checked_add(second.checked_mul(1_000_000)?))
    .and_then(|value| value.checked_add(micro))
    .ok_or(Error::CorruptRow("timestamp out of range"))?;
  let micros = midnight
    .checked_add(offset)
    .ok_or(Error::CorruptRow("timestamp out of range"))?;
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

/// Whether the plain decimal text exceeds the MyDecimal precision limits.
fn decimal_text_overflows(text: &[u8]) -> bool {
  let Ok(text) = from_utf8(text) else {
    return true;
  };
  let body = text.strip_prefix('-').unwrap_or(text);
  let (int_raw, frac) = match body.split_once('.') {
    Some((int_part, frac_part)) => (int_part, frac_part),
    None => (body, ""),
  };
  let int_digits = int_raw.trim_start_matches('0');
  let int_cnt = if int_digits.is_empty() {
    1
  } else {
    int_digits.len()
  };
  int_cnt.saturating_add(frac.len()) > DEC_MAX_PRECISION || frac.len() > DEC_MAX_FRACTION
}

/// Encodes one `numeric` as a TiKV `MyDecimal` binary payload.
fn encode_my_decimal(value: &PgNumeric, out: &mut Vec<u8>) -> Result<()> {
  let mut text_buf = Vec::new();
  value.write_text_bytes(&mut text_buf);
  // Non-finite and over-precision values cannot be represented by MyDecimal.
  // Such columns are never eligible for TiKV pushdown (`column_supported`
  // requires a bounded precision), so a tagged local text payload keeps the
  // row writable without corrupting the native path.
  if value.is_nan() || value.is_infinite() || decimal_text_overflows(&text_buf) {
    out.push(LOCAL_DECIMAL_TAG);
    out.extend_from_slice(&text_buf);
    return Ok(());
  }
  let text = from_utf8(&text_buf).map_err(|_| Error::CorruptRow("numeric text"))?;
  let (negative, body) = match text.strip_prefix('-') {
    Some(rest) => (true, rest),
    None => (false, text),
  };
  let (int_raw, frac_digits) = match body.split_once('.') {
    Some((int_part, frac_part)) => (int_part, frac_part),
    None => (body, ""),
  };
  let int_trim = int_raw.trim_start_matches('0');
  let int_digits = if int_trim.is_empty() { "0" } else { int_trim };
  let int_cnt = int_digits.len();
  let frac_cnt = frac_digits.len();
  let precision = int_cnt.saturating_add(frac_cnt);
  if precision > DEC_MAX_PRECISION || frac_cnt > DEC_MAX_FRACTION {
    return Err(Error::Unsupported("numeric precision exceeds MyDecimal"));
  }
  out.push(u8::try_from(precision).map_err(|_| Error::CorruptRow("numeric precision"))?);
  out.push(u8::try_from(frac_cnt).map_err(|_| Error::CorruptRow("numeric scale"))?);
  let mut payload = Vec::new();
  write_decimal_int(int_digits, &mut payload)?;
  write_decimal_fraction(frac_digits, &mut payload)?;
  if negative {
    for byte in &mut payload {
      *byte = !*byte;
    }
  }
  if let Some(first) = payload.first_mut() {
    *first ^= 0x80;
  }
  out.extend_from_slice(&payload);
  Ok(())
}

/// Writes the integer digit groups of a decimal payload.
fn write_decimal_int(digit_str: &str, out: &mut Vec<u8>) -> Result<()> {
  let leading = digit_str.len() % DEC_DIGITS_PER_WORD;
  let mut pos = 0;
  if leading > 0 {
    write_decimal_group(&digit_str[..leading], out)?;
    pos = leading;
  }
  while pos < digit_str.len() {
    write_decimal_group(&digit_str[pos..pos + DEC_DIGITS_PER_WORD], out)?;
    pos += DEC_DIGITS_PER_WORD;
  }
  Ok(())
}

/// Writes the fractional digit groups of a decimal payload.
fn write_decimal_fraction(digit_str: &str, out: &mut Vec<u8>) -> Result<()> {
  let mut pos = 0;
  while pos < digit_str.len() {
    let end = (pos + DEC_DIGITS_PER_WORD).min(digit_str.len());
    write_decimal_group(&digit_str[pos..end], out)?;
    pos = end;
  }
  Ok(())
}

/// Writes one group of at most nine decimal digits big-endian.
fn write_decimal_group(digit_str: &str, out: &mut Vec<u8>) -> Result<()> {
  let value: u32 = digit_str
    .parse()
    .map_err(|_| Error::CorruptRow("numeric digits"))?;
  let size = DEC_DIG_2_BYTES[digit_str.len()];
  let raw = value.to_be_bytes();
  out.extend_from_slice(&raw[4 - size..]);
  Ok(())
}

/// Decodes a TiKV `MyDecimal` payload back into a [`PgNumeric`].
fn decode_my_decimal(raw: &[u8]) -> Result<OwnedDatum> {
  let first = *raw.first().ok_or(Error::CorruptRow("decimal header"))?;
  if first == LOCAL_DECIMAL_TAG {
    let text = from_utf8(raw.get(1..).unwrap_or_default())
      .map_err(|_| Error::CorruptRow("decimal text payload"))?;
    let value: PgNumeric = text
      .parse()
      .map_err(|_| Error::CorruptRow("numeric payload"))?;
    return Ok(OwnedDatum::Numeric(value));
  }
  let precision = usize::from(first);
  let fraction = usize::from(*raw.get(1).ok_or(Error::CorruptRow("decimal header"))?);
  if precision < fraction || precision > DEC_MAX_PRECISION || fraction > DEC_MAX_FRACTION {
    return Err(Error::CorruptRow("decimal header"));
  }
  let int_cnt = precision - fraction;
  let payload = raw.get(2..).ok_or(Error::CorruptRow("decimal payload"))?;
  if payload.is_empty() {
    return Err(Error::CorruptRow("decimal payload"));
  }
  let mask = if payload.first().is_some_and(|byte| byte & 0x80 != 0) {
    0_u32
  } else {
    u32::MAX
  };
  let negative = mask != 0;
  let mut pos = 0_usize;
  let mut first = true;
  let mut int_text = String::new();
  let leading = int_cnt % DEC_DIGITS_PER_WORD;
  if leading > 0 {
    let value = read_decimal_word(payload, &mut pos, DEC_DIG_2_BYTES[leading], &mut first)? ^ mask;
    write!(&mut int_text, "{value:0width$}", width = leading)
      .map_err(|_| Error::CorruptRow("decimal text"))?;
  }
  for _ in 0..(int_cnt / DEC_DIGITS_PER_WORD) {
    let value = read_decimal_word(payload, &mut pos, 4, &mut first)? ^ mask;
    if value > 999_999_999 {
      return Err(Error::CorruptRow("decimal word"));
    }
    write!(&mut int_text, "{value:09}").map_err(|_| Error::CorruptRow("decimal text"))?;
  }
  let int_text = int_text.trim_start_matches('0');
  let int_text = if int_text.is_empty() { "0" } else { int_text };
  let mut frac_text = String::new();
  for _ in 0..(fraction / DEC_DIGITS_PER_WORD) {
    let value = read_decimal_word(payload, &mut pos, 4, &mut first)? ^ mask;
    if value > 999_999_999 {
      return Err(Error::CorruptRow("decimal word"));
    }
    write!(&mut frac_text, "{value:09}").map_err(|_| Error::CorruptRow("decimal text"))?;
  }
  let trailing = fraction % DEC_DIGITS_PER_WORD;
  if trailing > 0 {
    let value = read_decimal_word(payload, &mut pos, DEC_DIG_2_BYTES[trailing], &mut first)? ^ mask;
    let scale = 10_u32
      .checked_pow(u32::try_from(DEC_DIGITS_PER_WORD - trailing).unwrap_or(0))
      .ok_or(Error::CorruptRow("decimal scale"))?;
    let scaled = value
      .checked_mul(scale)
      .ok_or(Error::CorruptRow("decimal scale"))?;
    if scaled > 999_999_999 {
      return Err(Error::CorruptRow("decimal word"));
    }
    write!(&mut frac_text, "{scaled:09}").map_err(|_| Error::CorruptRow("decimal text"))?;
  }
  frac_text.truncate(fraction);
  let mut text = String::with_capacity(int_text.len() + frac_text.len() + 1);
  text.push_str(int_text);
  if !frac_text.is_empty() {
    text.push('.');
    text.push_str(&frac_text);
  }
  if negative && text != "0" {
    text.insert(0, '-');
  }
  let value: PgNumeric = text
    .parse()
    .map_err(|_| Error::CorruptRow("numeric payload"))?;
  Ok(OwnedDatum::Numeric(value))
}

/// Reads one decimal word, applying the sign flag to the first word.
fn read_decimal_word(raw: &[u8], pos: &mut usize, size: usize, first: &mut bool) -> Result<u32> {
  let end = pos
    .checked_add(size)
    .ok_or(Error::CorruptRow("decimal word"))?;
  let buf = raw
    .get(*pos..end)
    .ok_or(Error::CorruptRow("decimal word"))?;
  *pos = end;
  let mut head = buf[0];
  if *first {
    head ^= 0x80;
    *first = false;
  }
  Ok(match size {
    1 => u32::from(head),
    2 => (u32::from(head) << 8) | u32::from(buf[1]),
    3 => (u32::from(head) << 16) | (u32::from(buf[1]) << 8) | u32::from(buf[2]),
    _ => u32::from_be_bytes(
      buf
        .try_into()
        .map_err(|_| Error::CorruptRow("decimal word"))?,
    ),
  })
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
    let ty = value.as_datum().sql_type().unwrap_or(SqlType::Text);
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
  type_li.sort_unstable_by_key(|(id, _)| *id);
  Ok(encode_row_with_checksum_stream(
    &col_li,
    RowChecksumSpec::new(0, None),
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
  /// Decodes a single column from the parsed row, falling back to NULL or catalog default.
  #[inline]
  pub fn decode_col(&self, col_id: ColId) -> Result<OwnedDatum> {
    let id = i64::from(col_id.get());
    let direct = usize::try_from(id)
      .ok()
      .and_then(|index| self.col_type_by_id.get(index))
      .copied()
      .filter(|kind| *kind != SqlType::Unknown);
    let column = if direct.is_some() {
      None
    } else {
      Some(column_of(self.meta, col_id)?)
    };
    let pg_type = direct.unwrap_or_else(|| {
      column
        .map(|column| column.pg_type)
        .unwrap_or(SqlType::Unknown)
    });
    match self.row.get(id)? {
      Some(value) => decode_v2_col(value, pg_type),
      None if self.row.is_null(id) => Ok(OwnedDatum::Null),
      None => default_value(column_of(self.meta, col_id)?),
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

/// Looks up one catalog column by identifier.
fn column_of(meta: &TableMeta, col_id: ColId) -> Result<&ColumnMeta> {
  let key = col_id.get();
  match meta
    .column_li
    .binary_search_by_key(&key, |column| column.col_id.get())
  {
    Ok(index) => Ok(&meta.column_li[index]),
    Err(_) => meta
      .column_li
      .iter()
      .find(|column| column.col_id == col_id)
      .ok_or(Error::MissingColumn(col_id)),
  }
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
    | SqlType::Set64 => {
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
    // Packed time and duration payloads are already the canonical eight bytes.
    SqlType::Date | SqlType::Timestamp | SqlType::TimestampTz | SqlType::Time => {
      let chunk: [u8; 8] = raw.try_into().map_err(|_| AnyDbTupleError::InvalidLength {
        kind: "temporal v2 payload",
        actual: raw.len(),
      })?;
      sink.update(&chunk);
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
