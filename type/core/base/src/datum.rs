//! Zero-copy scalar values and the owned counterpart.

use core::{
  cmp::Ordering,
  fmt,
  mem::size_of,
  net::{IpAddr, Ipv4Addr, Ipv6Addr},
  str::from_utf8,
};

use anydb_hash::{Hash16, Hash32};
pub use anydb_spi_type::timetz_cmp;
pub(crate) use anydb_spi_type::timetz_utc;
use anydb_spi_type::{
  BitRef, InetAddr, OwnedBit, OwnedTsQuery, OwnedTsVector, SqlType, TsQueryRef, TsVectorRef,
};
use hipstr::{LocalHipByt, LocalHipStr};
use ipnet::IpNet;
use jiff::{
  Error as JiffError, Timestamp,
  fmt::{Write as JiffWrite, strtime::BrokenDownTime},
};
use uuid::Uuid;

use crate::{
  array::{SqlArray, SqlArrayRef},
  json::{JsonbDoc, JsonbRef},
  numeric::{CompactI128, CompactU128, SqlDecimal},
};

/// Compares two network values in PostgreSQL `inet` order via [`anydb_spi_type::InetAddr::cmp_pg`].
pub fn inet_cmp(left: &IpNet, right: &IpNet) -> Ordering {
  to_spi_inet(left).cmp_pg(to_spi_inet(right))
}

/// Parses PostgreSQL `inet` text, defaulting bare IPv4/IPv6 addresses to `/32` or `/128`.
#[must_use]
pub fn parse_inet(raw: &str) -> Option<IpNet> {
  let trimmed = raw.trim();
  if let Ok(net) = trimmed.parse::<IpNet>() {
    return Some(net);
  }
  let ip: IpAddr = trimmed.parse().ok()?;
  let prefix_len = if ip.is_ipv4() { 32 } else { 128 };
  IpNet::new(ip, prefix_len).ok()
}

/// Writes colon-separated lowercase hexadecimal octets for a MAC address (`macaddr` or `macaddr8`).
pub fn write_mac(out: &mut impl fmt::Write, bytes: &[u8]) -> fmt::Result {
  for (idx, &byte) in bytes.iter().enumerate() {
    if idx != 0 {
      out.write_char(':')?;
    }
    let mut pair = [0_u8; 2];
    pg_bytea::encode_hex_into_fixed(&[byte], &mut pair).ok_or(fmt::Error)?;
    out.write_str(from_utf8(&pair).map_err(|_| fmt::Error)?)?;
  }
  Ok(())
}

/// Encodes an `inet` / `cidr` value into its compact binary payload.
///
/// The layout is `family(1) | prefix(1) | address(4|16)`.
pub fn encode_inet_bytes(net: IpNet, out: &mut Vec<u8>) {
  match net {
    IpNet::V4(v4) => {
      out.push(4);
      out.push(v4.prefix_len());
      out.extend_from_slice(&v4.addr().octets());
    }
    IpNet::V6(v6) => {
      out.push(6);
      out.push(v6.prefix_len());
      out.extend_from_slice(&v6.addr().octets());
    }
  }
}

/// Decodes one compact binary `inet` / `cidr` payload.
///
/// Returns `None` for an unknown family, an invalid prefix or any trailing
/// bytes after the address.
#[must_use]
pub fn decode_inet_bytes(slice: &[u8]) -> Option<IpNet> {
  let [family, prefix, addr @ ..] = slice else {
    return None;
  };
  match (*family, addr.len()) {
    (4, 4) => {
      let octets: [u8; 4] = addr.try_into().ok()?;
      IpNet::new(Ipv4Addr::from(octets).into(), *prefix).ok()
    }
    (6, 16) => {
      let octets: [u8; 16] = addr.try_into().ok()?;
      IpNet::new(Ipv6Addr::from(octets).into(), *prefix).ok()
    }
    _ => None,
  }
}

#[inline]
fn to_spi_inet(net: &IpNet) -> InetAddr {
  match net {
    IpNet::V4(v4) => InetAddr::V4 {
      addr: v4.addr().octets(),
      prefix: v4.prefix_len(),
    },
    IpNet::V6(v6) => InetAddr::V6 {
      addr: v6.addr().octets(),
      prefix: v6.prefix_len(),
    },
  }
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

/// Maximum magnitude of a PostgreSQL `timetz` offset in seconds (`±15:59:59`).
pub(crate) const MAX_TZ_OFFSET_SEC: i32 = 15 * 3_600 + 59 * 60 + 59;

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

/// Writes a Unix-epoch `epoch_day` as PostgreSQL `date` text.
pub fn write_date(out: &mut impl fmt::Write, epoch_day: i32) -> fmt::Result {
  // PostgreSQL stores the infinities in the extreme day-count sentinels.
  if epoch_day == i32::MAX {
    return out.write_str("infinity");
  }
  if epoch_day == i32::MIN {
    return out.write_str("-infinity");
  }
  if pg_temporal_wire::PgDate::Finite(epoch_day)
    .to_pg_day()
    .is_err()
  {
    return Err(fmt::Error);
  }
  let Some((year, month, day_of_month)) = pg_temporal_wire::civil_from_day(i64::from(epoch_day))
  else {
    return Err(fmt::Error);
  };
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
  /// 16-byte fixed-width binary hash.
  Hash16(Hash16),
  /// 32-byte fixed-width binary hash.
  Hash32(&'a [u8; 32]),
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
  /// `macaddr`: a 6-byte IEEE 802 MAC address.
  MacAddr([u8; 6]),
  /// `macaddr8`: an 8-byte extended MAC address.
  MacAddr8([u8; 8]),
  /// `bit` or `varbit` wire bytes.
  Bit(BitRef<'a>),
  /// `tsvector` wire bytes.
  TsVector(TsVectorRef<'a>),
  /// `tsquery` wire bytes.
  TsQuery(TsQueryRef<'a>),
}

anydb_spi_type::impl_datum_sql_type!(Datum<'a>);

impl<'a> Datum<'a> {
  /// Whether this is SQL `NULL`.
  #[inline]
  pub const fn is_null(self) -> bool {
    matches!(self, Self::Null)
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
      Self::Hash16(value) => OwnedDatum::Hash16(value),
      Self::Hash32(value) => OwnedDatum::Hash32(Box::new(Hash32::new(*value))),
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
      Self::MacAddr(value) => OwnedDatum::MacAddr(value),
      Self::MacAddr8(value) => OwnedDatum::MacAddr8(value),
      Self::Bit(value) => OwnedDatum::Bit(value.to_owned_buf()),
      Self::TsVector(value) => OwnedDatum::TsVector(value.to_owned_buf()),
      Self::TsQuery(value) => OwnedDatum::TsQuery(value.to_owned_buf()),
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
  /// 16-byte fixed-width binary hash.
  Hash16(Hash16),
  /// 32-byte fixed-width binary hash.
  Hash32(Box<Hash32>),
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
  /// `macaddr`: a 6-byte IEEE 802 MAC address.
  MacAddr([u8; 6]),
  /// `macaddr8`: an 8-byte extended MAC address.
  MacAddr8([u8; 8]),
  /// Owned `bit` or `varbit` wire bytes.
  Bit(OwnedBit),
  /// Owned `tsvector` wire bytes.
  TsVector(OwnedTsVector),
  /// Owned `tsquery` wire bytes.
  TsQuery(OwnedTsQuery),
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
      Self::Hash16(value) => Datum::Hash16(*value),
      Self::Hash32(value) => Datum::Hash32(value.as_bytes()),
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
      Self::MacAddr(value) => Datum::MacAddr(*value),
      Self::MacAddr8(value) => Datum::MacAddr8(*value),
      Self::Bit(value) => Datum::Bit(value.as_view()),
      Self::TsVector(value) => Datum::TsVector(value.as_view()),
      Self::TsQuery(value) => Datum::TsQuery(value.as_view()),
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

const _: () = assert!(size_of::<Datum<'_>>() <= 24);
const _: () = assert!(size_of::<OwnedDatum>() <= 32);
