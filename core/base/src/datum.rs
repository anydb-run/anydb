//! Zero-copy scalar values and the owned counterpart.

use core::{cmp::Ordering, fmt, str::from_utf8};

use hipstr::{LocalHipByt, LocalHipStr};
use ipnet::{IpNet, Ipv4Net, Ipv6Net};
use jiff::{
  Error as JiffError, Timestamp,
  fmt::{Write as JiffWrite, strtime::BrokenDownTime},
};
use uuid::Uuid;

use crate::{
  array::{SqlArray, SqlArrayRef},
  json::{JsonbDoc, JsonbRef},
  numeric::{CompactI128, CompactU128, SqlDecimal},
  sql_type::SqlType,
};

/// Compares two network values in PostgreSQL `inet` order.
///
/// The common network prefix is the major key, then the mask length, then the
/// whole unmasked address. `IpNet` derives a different order that compares the
/// full address first, so expression evaluation would otherwise disagree with
/// the index key order and PostgreSQL range scans.
pub fn inet_cmp(left: &IpNet, right: &IpNet) -> Ordering {
  match (left, right) {
    (IpNet::V4(left), IpNet::V4(right)) => inet_cmp_v4(left, right),
    (IpNet::V6(left), IpNet::V6(right)) => inet_cmp_v6(left, right),
    (IpNet::V4(_), IpNet::V6(_)) => Ordering::Less,
    (IpNet::V6(_), IpNet::V4(_)) => Ordering::Greater,
  }
}

/// Microseconds after UTC midnight for a `timetz` value and its east offset.
#[inline]
pub(crate) fn timetz_utc(micro: i64, offset: i32) -> i128 {
  i128::from(micro) - i128::from(offset) * 1_000_000
}

/// Compares two `timetz` values in PostgreSQL `timetz` order.
///
/// Offsets are seconds east of UTC while PostgreSQL stores its zone field west
/// of UTC, so equal UTC instants order the larger east offset first.
pub fn timetz_cmp(a_micro: i64, a_off: i32, b_micro: i64, b_off: i32) -> Ordering {
  timetz_utc(a_micro, a_off)
    .cmp(&timetz_utc(b_micro, b_off))
    .then_with(|| b_off.cmp(&a_off))
}

/// PostgreSQL order for two IPv4 networks.
fn inet_cmp_v4(left: &Ipv4Net, right: &Ipv4Net) -> Ordering {
  let left_addr = left.addr().octets();
  let right_addr = right.addr().octets();
  let common = left.prefix_len().min(right.prefix_len());
  cmp_inet_prefix(&left_addr, &right_addr, common)
    .then_with(|| left.prefix_len().cmp(&right.prefix_len()))
    .then_with(|| cmp_inet_prefix(&left_addr, &right_addr, 32))
}

/// PostgreSQL order for two IPv6 networks.
fn inet_cmp_v6(left: &Ipv6Net, right: &Ipv6Net) -> Ordering {
  let left_addr = left.addr().octets();
  let right_addr = right.addr().octets();
  let common = left.prefix_len().min(right.prefix_len());
  cmp_inet_prefix(&left_addr, &right_addr, common)
    .then_with(|| left.prefix_len().cmp(&right.prefix_len()))
    .then_with(|| cmp_inet_prefix(&left_addr, &right_addr, 128))
}

/// Compares the leading `bits` bits of two address byte slices.
fn cmp_inet_prefix(left: &[u8], right: &[u8], bits: u8) -> Ordering {
  let full = usize::from(bits / 8);
  let ordering = left[..full].cmp(&right[..full]);
  let tail = bits % 8;
  if ordering != Ordering::Equal || tail == 0 {
    return ordering;
  }
  // Both slices cover the partial byte because every address is at least as
  // wide as any valid prefix length for its family.
  let shift = 8 - tail;
  (left[full] >> shift).cmp(&(right[full] >> shift))
}

/// Calendar interval in PostgreSQL's three independent fields.
///
/// Months and days are calendar quantities, not fixed durations: one month may
/// be 28 or 31 days and a day may be 23 or 25 hours across a DST change. Only
/// `micro` is an absolute duration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SqlInterval {
  /// Months, signed.
  pub month: i32,
  /// Days, signed.
  pub day: i32,
  /// Microseconds, signed.
  pub micro: i64,
}

/// Microseconds in one second.
const MICRO_PER_SEC: i64 = 1_000_000;

/// Seconds in one day.
pub const SEC_PER_DAY: i64 = 86_400;

/// Microseconds in one day.
pub const MICRO_PER_DAY: i64 = SEC_PER_DAY * MICRO_PER_SEC;

impl SqlInterval {
  /// Comparable microsecond span using PostgreSQL's `interval_cmp` rule:
  /// one month counts as 30 days and one day as 24 hours.
  #[inline]
  pub fn cmp_micro(self) -> i128 {
    i128::from(self.month) * 30 * i128::from(MICRO_PER_DAY)
      + i128::from(self.day) * i128::from(MICRO_PER_DAY)
      + i128::from(self.micro)
  }
}

impl fmt::Display for SqlInterval {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    // PostgreSQL `EncodeInterval` under `INTSTYLE_POSTGRES` splits months into
    // years and months, prints singular units for a magnitude of one, and
    // prefixes a positive component with `+` once an earlier component was
    // negative.
    let mut separator = "";
    let mut after_negative = false;
    let year = self.month / 12;
    let mon = self.month % 12;
    for (value, unit) in [(year, "year"), (mon, "mon"), (self.day, "day")] {
      if value == 0 {
        continue;
      }
      f.write_str(separator)?;
      if after_negative && value > 0 {
        f.write_str("+")?;
      }
      let plural = if value.unsigned_abs() == 1 { "" } else { "s" };
      write!(f, "{value} {unit}{plural}")?;
      after_negative |= value < 0;
      separator = " ";
    }
    if self.micro != 0 || separator.is_empty() {
      f.write_str(separator)?;
      if after_negative && self.micro > 0 {
        f.write_str("+")?;
      }
      write_time(f, self.micro)?;
    }
    Ok(())
  }
}

/// Converts a Unix-epoch day count to a proleptic Gregorian `(year, month, day)`.
///
/// Uses Howard Hinnant's civil-from-days algorithm, valid for every `i32` day
/// count.
#[inline]
const fn civil_from_day(epoch_day: i32) -> (i64, u32, u32) {
  let shifted = epoch_day as i64 + 719_468;
  let era = if shifted >= 0 {
    shifted
  } else {
    shifted - 146_096
  } / 146_097;
  let day_of_era = shifted - era * 146_097;
  let year_of_era =
    (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
  let year = year_of_era + era * 400;
  let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
  let month_index = (5 * day_of_year + 2) / 153;
  let day = (day_of_year - (153 * month_index + 2) / 5 + 1) as u32;
  let month = if month_index < 10 {
    month_index + 3
  } else {
    month_index - 9
  } as u32;
  (if month <= 2 { year + 1 } else { year }, month, day)
}

/// Writes a Unix-epoch `epoch_day` as PostgreSQL `date` text.
pub fn write_date(out: &mut impl fmt::Write, epoch_day: i32) -> fmt::Result {
  // PostgreSQL stores the infinities in the extreme day-count sentinels.
  if epoch_day == i32::MAX {
    return out.write_str("infinity");
  }
  if epoch_day == i32::MIN {
    return out.write_str("-infinity");
  }
  let (year, month, day_of_month) = civil_from_day(epoch_day);
  if year > 0 {
    write!(out, "{year:04}-{month:02}-{day_of_month:02}")
  } else {
    // PostgreSQL prints years before 1 AD with a BC suffix and no year zero.
    write!(out, "{:04}-{month:02}-{day_of_month:02} BC", 1 - year)
  }
}

/// Writes microseconds since the Unix epoch as PostgreSQL `timestamp` text.
///
/// Trailing zeros in the fractional part are trimmed and a whole-second value
/// omits the decimal point, matching PostgreSQL's output.
pub fn write_timestamp(out: &mut impl fmt::Write, micro: i64) -> fmt::Result {
  struct StringWriter<'a>(&'a mut String);

  impl JiffWrite for StringWriter<'_> {
    #[inline]
    fn write_str(&mut self, text: &str) -> Result<(), JiffError> {
      self.0.push_str(text);
      Ok(())
    }
  }

  let stamp = Timestamp::from_microsecond(micro).map_err(|_| fmt::Error)?;
  let mut text = String::with_capacity(32);
  BrokenDownTime::from(stamp)
    .format("%Y-%m-%d %H:%M:%S%.6f", &mut StringWriter(&mut text))
    .map_err(|_| fmt::Error)?;
  if let Some(dot) = text.find('.') {
    while text.len() > dot + 1 && text.ends_with('0') {
      text.pop();
    }
    if text.len() == dot + 1 {
      text.truncate(dot);
    }
  }
  out.write_str(&text)
}

/// Writes microseconds since midnight as PostgreSQL `time` text.
pub fn write_time(out: &mut impl fmt::Write, micro: i64) -> fmt::Result {
  let sign = if micro < 0 { "-" } else { "" };
  let absolute = micro.unsigned_abs();
  let second = absolute / MICRO_PER_SEC as u64;
  let fraction = absolute % MICRO_PER_SEC as u64;
  write!(
    out,
    "{sign}{:02}:{:02}:{:02}",
    second / 3_600,
    second % 3_600 / 60,
    second % 60
  )?;
  if fraction != 0 {
    let mut scratch = [0_u8; 6];
    let mut value = fraction;
    for slot in scratch.iter_mut().rev() {
      *slot = b'0' + (value % 10) as u8;
      value /= 10;
    }
    let digit_cnt = scratch
      .iter()
      .rposition(|byte| *byte != b'0')
      .map_or(0, |last| last + 1);
    out.write_char('.')?;
    // The array always contains six ASCII digits.
    out.write_str(from_utf8(&scratch[..digit_cnt]).map_err(|_| fmt::Error)?)?;
  }
  Ok(())
}

/// Writes `time` plus a UTC offset (seconds east) as PostgreSQL `timetz` text.
///
/// The seconds field is printed only when the offset is not a whole number of
/// minutes, matching PostgreSQL's `EncodeTimezone`.
pub fn write_time_tz(out: &mut impl fmt::Write, micro: i64, offset_sec: i32) -> fmt::Result {
  write_time(out, micro)?;
  let sign = if offset_sec < 0 { '-' } else { '+' };
  let absolute = offset_sec.unsigned_abs();
  write!(
    out,
    "{sign}{:02}:{:02}",
    absolute / 3_600,
    absolute % 3_600 / 60
  )?;
  let second_of_minute = absolute % 60;
  if second_of_minute != 0 {
    write!(out, ":{second_of_minute:02}")?;
  }
  Ok(())
}

/// Writes `raw` as lowercase PostgreSQL hex `bytea` text (`\x<hex>`).
pub fn write_hex_bytea(raw: &[u8], out: &mut Vec<u8>) {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  out.reserve(2 + raw.len().saturating_mul(2));
  out.extend_from_slice(b"\\x");
  for &byte in raw {
    out.push(HEX[usize::from(byte >> 4)]);
    out.push(HEX[usize::from(byte & 0x0f)]);
  }
}

/// A borrowed scalar value.
///
/// Text and byte strings borrow from the record buffer, so decoding a row
/// performs no allocation. `Numeric` borrows the parsed value for the same
/// reason.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Datum<'a> {
  /// SQL `NULL`.
  Null,
  /// `bool`.
  Bool(bool),
  /// Signed 8-bit integer.
  Int1(i8),
  /// Unsigned 8-bit integer.
  Uint1(u8),
  /// `int2`.
  Int2(i16),
  /// Unsigned 16-bit integer.
  Uint2(u16),
  /// `int4`.
  Int4(i32),
  /// Unsigned 32-bit integer.
  Uint4(u32),
  /// `int8`.
  Int8(i64),
  /// Unsigned 64-bit integer.
  Uint8(u64),
  /// Signed 128-bit integer, packed without 16-byte alignment padding.
  Int128(CompactI128),
  /// Unsigned 128-bit integer, packed without 16-byte alignment padding.
  Uint128(CompactU128),
  /// `float4`.
  Float4(f32),
  /// `float8`.
  Float8(f64),
  /// `text`.
  Text(&'a str),
  /// `bytea`.
  Bytea(&'a [u8]),
  /// `uuid`.
  Uuid(Uuid),
  /// `timestamp` in microseconds since the Unix epoch.
  Timestamp(Timestamp),
  /// `date` as days since the Unix epoch (1970-01-01).
  ///
  /// This differs from PostgreSQL's internal representation, which counts
  /// days from 2000-01-01; a wire encoder applies the epoch offset.
  Date(i32),
  /// `time` as microseconds since midnight.
  Time(i64),
  /// `timetz` as microseconds since midnight plus the offset east of UTC in
  /// seconds (`UTC+08:00` is `28_800`).
  TimeTz(i64, i32),
  /// `interval`.
  Interval(SqlInterval),
  /// `vector`: a dense `float4` vector.
  Vector(&'a [f32]),
  /// Engine-neutral 32-bit catalog object identifier.
  Oid(u32),
  /// `jsonb`, stored as a validated indexed binary reader.
  Jsonb(JsonbRef<'a>),
  /// `inet` or `cidr`.
  Inet(IpNet),
  /// `numeric`.
  Numeric(&'a SqlDecimal),
  /// Flat packed array (`anyarray` family).
  Array(SqlArrayRef<'a>),
}

impl<'a> Datum<'a> {
  /// Whether this is SQL `NULL`.
  #[inline]
  pub const fn is_null(self) -> bool {
    matches!(self, Self::Null)
  }

  /// SQL type of a non-null value.
  #[inline]
  pub const fn sql_type(self) -> Option<SqlType> {
    Some(match self {
      Self::Null => return None,
      Self::Bool(_) => SqlType::Bool,
      Self::Int1(_) => SqlType::Int1,
      Self::Uint1(_) => SqlType::Uint1,
      Self::Int2(_) => SqlType::Int2,
      Self::Uint2(_) => SqlType::Uint2,
      Self::Int4(_) => SqlType::Int4,
      Self::Uint4(_) => SqlType::Uint4,
      Self::Int8(_) => SqlType::Int8,
      Self::Uint8(_) => SqlType::Uint8,
      Self::Int128(_) => SqlType::Int128,
      Self::Uint128(_) => SqlType::Uint128,
      Self::Float4(_) => SqlType::Float4,
      Self::Float8(_) => SqlType::Float8,
      Self::Text(_) => SqlType::Text,
      Self::Bytea(_) => SqlType::Bytea,
      Self::Uuid(_) => SqlType::Uuid,
      Self::Timestamp(_) => SqlType::Timestamp,
      Self::Date(_) => SqlType::Date,
      Self::Time(_) => SqlType::Time,
      Self::TimeTz(..) => SqlType::TimeTz,
      Self::Interval(_) => SqlType::Interval,
      Self::Vector(_) => SqlType::Vector,
      Self::Oid(_) => SqlType::Oid,
      Self::Jsonb(_) => SqlType::Jsonb,
      Self::Inet(_) => SqlType::Inet,
      Self::Numeric(_) => SqlType::Numeric,
      Self::Array(_) => SqlType::AnyArray,
    })
  }

  /// Borrowed text, if this is a `text` value.
  #[inline]
  pub const fn as_text(self) -> Option<&'a str> {
    match self {
      Self::Text(text) => Some(text),
      _ => None,
    }
  }

  /// Copies the value into its owning representation.
  pub fn into_owned(self) -> OwnedDatum {
    match self {
      Self::Null => OwnedDatum::Null,
      Self::Bool(value) => OwnedDatum::Bool(value),
      Self::Int1(value) => OwnedDatum::Int1(value),
      Self::Uint1(value) => OwnedDatum::Uint1(value),
      Self::Int2(value) => OwnedDatum::Int2(value),
      Self::Uint2(value) => OwnedDatum::Uint2(value),
      Self::Int4(value) => OwnedDatum::Int4(value),
      Self::Uint4(value) => OwnedDatum::Uint4(value),
      Self::Int8(value) => OwnedDatum::Int8(value),
      Self::Uint8(value) => OwnedDatum::Uint8(value),
      Self::Int128(value) => OwnedDatum::Int128(value),
      Self::Uint128(value) => OwnedDatum::Uint128(value),
      Self::Float4(value) => OwnedDatum::Float4(value),
      Self::Float8(value) => OwnedDatum::Float8(value),
      Self::Text(value) => OwnedDatum::Text(LocalHipStr::from(value)),
      Self::Bytea(value) => OwnedDatum::Bytea(LocalHipByt::from(value)),
      Self::Uuid(value) => OwnedDatum::Uuid(value),
      Self::Timestamp(value) => OwnedDatum::Timestamp(value),
      Self::Date(value) => OwnedDatum::Date(value),
      Self::Time(value) => OwnedDatum::Time(value),
      Self::TimeTz(value, offset) => OwnedDatum::TimeTz(value, offset),
      Self::Interval(value) => OwnedDatum::Interval(value),
      Self::Vector(value) => OwnedDatum::Vector(value.to_vec()),
      Self::Oid(value) => OwnedDatum::Oid(value),
      Self::Jsonb(value) => OwnedDatum::Jsonb(JsonbDoc::from_ref(&value)),
      Self::Inet(value) => OwnedDatum::Inet(value),
      Self::Numeric(value) => OwnedDatum::Numeric(value.clone()),
      Self::Array(value) => OwnedDatum::Array(SqlArray::from_validated(LocalHipByt::from(
        value.as_bytes(),
      ))),
    }
  }
}

/// An owning scalar value.
#[derive(Debug, Clone, PartialEq)]
pub enum OwnedDatum {
  /// SQL `NULL`.
  Null,
  /// `bool`.
  Bool(bool),
  /// Signed 8-bit integer.
  Int1(i8),
  /// Unsigned 8-bit integer.
  Uint1(u8),
  /// `int2`.
  Int2(i16),
  /// Unsigned 16-bit integer.
  Uint2(u16),
  /// `int4`.
  Int4(i32),
  /// Unsigned 32-bit integer.
  Uint4(u32),
  /// `int8`.
  Int8(i64),
  /// Unsigned 64-bit integer.
  Uint8(u64),
  /// Signed 128-bit integer, packed without 16-byte alignment padding.
  Int128(CompactI128),
  /// Unsigned 128-bit integer, packed without 16-byte alignment padding.
  Uint128(CompactU128),
  /// `float4`.
  Float4(f32),
  /// `float8`.
  Float8(f64),
  /// `text`.
  Text(LocalHipStr<'static>),
  /// `bytea`.
  Bytea(LocalHipByt<'static>),
  /// `uuid`.
  Uuid(Uuid),
  /// `timestamp` in microseconds since the Unix epoch.
  Timestamp(Timestamp),
  /// `date` as days since the Unix epoch (1970-01-01).
  Date(i32),
  /// `time` as microseconds since midnight.
  Time(i64),
  /// `timetz` as microseconds since midnight plus the offset east of UTC.
  TimeTz(i64, i32),
  /// `interval`.
  Interval(SqlInterval),
  /// `vector`.
  Vector(Vec<f32>),
  /// Engine-neutral 32-bit catalog object identifier.
  Oid(u32),
  /// `jsonb`, stored as a validated indexed binary document.
  Jsonb(JsonbDoc),
  /// `inet` or `cidr`.
  Inet(IpNet),
  /// `numeric`.
  Numeric(SqlDecimal),
  /// Flat packed array (`anyarray` family).
  Array(SqlArray),
}

impl OwnedDatum {
  /// Builds a `timestamp` from microseconds since the Unix epoch.
  pub fn timestamp_micros(micro: i64) -> Option<Self> {
    Timestamp::from_microsecond(micro).ok().map(Self::Timestamp)
  }

  /// Whether this is SQL `NULL`.
  #[inline]
  pub const fn is_null(&self) -> bool {
    matches!(self, Self::Null)
  }

  /// Borrows the value as a [`Datum`].
  pub fn as_datum(&self) -> Datum<'_> {
    match self {
      Self::Null => Datum::Null,
      Self::Bool(value) => Datum::Bool(*value),
      Self::Int1(value) => Datum::Int1(*value),
      Self::Uint1(value) => Datum::Uint1(*value),
      Self::Int2(value) => Datum::Int2(*value),
      Self::Uint2(value) => Datum::Uint2(*value),
      Self::Int4(value) => Datum::Int4(*value),
      Self::Uint4(value) => Datum::Uint4(*value),
      Self::Int8(value) => Datum::Int8(*value),
      Self::Uint8(value) => Datum::Uint8(*value),
      Self::Int128(value) => Datum::Int128(*value),
      Self::Uint128(value) => Datum::Uint128(*value),
      Self::Float4(value) => Datum::Float4(*value),
      Self::Float8(value) => Datum::Float8(*value),
      Self::Text(value) => Datum::Text(value.as_str()),
      Self::Bytea(value) => Datum::Bytea(value.as_slice()),
      Self::Uuid(value) => Datum::Uuid(*value),
      Self::Timestamp(value) => Datum::Timestamp(*value),
      Self::Date(value) => Datum::Date(*value),
      Self::Time(value) => Datum::Time(*value),
      Self::TimeTz(value, offset) => Datum::TimeTz(*value, *offset),
      Self::Interval(value) => Datum::Interval(*value),
      Self::Vector(value) => Datum::Vector(value.as_slice()),
      Self::Oid(value) => Datum::Oid(*value),
      Self::Jsonb(value) => Datum::Jsonb(value.as_ref()),
      Self::Inet(value) => Datum::Inet(*value),
      Self::Numeric(value) => Datum::Numeric(value),
      Self::Array(value) => Datum::Array(value.as_ref()),
    }
  }

  /// SQL type of a non-null value.
  #[inline]
  pub fn sql_type(&self) -> Option<SqlType> {
    self.as_datum().sql_type()
  }
}

impl From<Datum<'_>> for OwnedDatum {
  #[inline]
  fn from(datum: Datum<'_>) -> Self {
    datum.into_owned()
  }
}
