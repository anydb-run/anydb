//! String and regular-expression built-ins.
//!
//! `memchr::memmem` handles substring search and replacement. Regular
//! expressions are compiled only for user regex operators and the `regexp_*`
//! functions, then cached per evaluation context.

use std::{borrow::Cow, str::from_utf8};

use anydb_base::{Datum, PgNumeric};
use itoa::Buffer as ItoaBuffer;
use jiff::{Timestamp, tz::TimeZone};
use sha2::{Digest, Sha224, Sha256, Sha384, Sha512};

use super::{
  CompiledRegex, EvalCtx,
  ops::{as_i64, as_text, to_numeric, type_name},
};
use crate::{
  error::{Error, Result},
  text,
};

/// Upper bound on one produced text value.
const MAX_RESULT: usize = 1 << 24;

/// `lower`.
pub(crate) fn lower<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let folded = text::lower(as_text(value)?);
  Ok(Datum::Text(ctx.alloc_text(&folded)))
}

/// `upper`.
pub(crate) fn upper<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let folded = text::upper(as_text(value)?);
  Ok(Datum::Text(ctx.alloc_text(&folded)))
}

/// `decode(text, format)` decodes `hex`, `base64` or `escape` input.
pub(crate) fn decode<'a>(
  value: Datum<'a>,
  format: Datum<'_>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  if value.is_null() || format.is_null() {
    return Ok(Datum::Null);
  }
  let body = as_text(value)?;
  let format = as_text(format)?.to_ascii_lowercase();
  let raw = match format.as_str() {
    "hex" => {
      text::hex_decode(body).ok_or_else(|| Error::InvalidArgument("invalid hexadecimal data"))?
    }
    "base64" => base64_decode(body).ok_or_else(|| Error::InvalidArgument("invalid base64 data"))?,
    "escape" => escape_decode(body),
    _ => return Err(Error::InvalidArgument("unrecognized encoding")),
  };
  Ok(Datum::Bytea(ctx.alloc_bytes(&raw)))
}

/// `encode(bytea, format)` for `hex`, `base64` and `escape`.
pub(crate) fn encode<'a>(
  value: Datum<'a>,
  format: Datum<'_>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let Datum::Bytea(raw) = value else {
    return Err(Error::TypeMismatch {
      expected: "bytea",
      actual: type_name(value),
    });
  };
  let text = match as_text(format)?.to_ascii_lowercase().as_str() {
    "hex" => hex_encode(raw),
    "base64" => base64_encode(raw),
    "escape" => escape_encode(raw),
    _ => return Err(Error::InvalidArgument("unrecognized encoding")),
  };
  Ok(Datum::Text(ctx.alloc_text(&text)))
}

/// Lowercase hexadecimal rendering of bytes.
fn hex_encode(raw: &[u8]) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(raw.len() * 2);
  for &byte in raw {
    out.push(HEX[(byte >> 4) as usize] as char);
    out.push(HEX[(byte & 0x0f) as usize] as char);
  }
  out
}

/// Standard padded base64 rendering of bytes.
fn base64_encode(raw: &[u8]) -> String {
  const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut out = String::with_capacity(raw.len().div_ceil(3) * 4);
  for chunk in raw.chunks(3) {
    let first = u32::from(chunk[0]);
    let second = chunk.get(1).copied().map_or(0, u32::from);
    let third = chunk.get(2).copied().map_or(0, u32::from);
    let bits = (first << 16) | (second << 8) | third;
    out.push(TABLE[((bits >> 18) & 0x3f) as usize] as char);
    out.push(TABLE[((bits >> 12) & 0x3f) as usize] as char);
    out.push(if chunk.len() > 1 {
      TABLE[((bits >> 6) & 0x3f) as usize] as char
    } else {
      '='
    });
    out.push(if chunk.len() > 2 {
      TABLE[(bits & 0x3f) as usize] as char
    } else {
      '='
    });
  }
  out
}

/// PostgreSQL `escape` notation: printable ASCII verbatim, backslash doubled.
fn escape_encode(raw: &[u8]) -> String {
  let mut out = String::with_capacity(raw.len() * 2);
  for &byte in raw {
    if byte == b'\\' {
      out.push_str("\\\\");
    } else if (0x20..=0x7e).contains(&byte) {
      out.push(char::from(byte));
    } else {
      out.push('\\');
      out.push(char::from(b'0' + (byte >> 6)));
      out.push(char::from(b'0' + ((byte >> 3) & 0x7)));
      out.push(char::from(b'0' + (byte & 0x7)));
    }
  }
  out
}

/// Normalizes a PostgreSQL encoding name for comparison.
fn encoding_name(raw: &str) -> String {
  raw.trim().to_ascii_uppercase().replace('-', "_")
}

/// `convert_to(text, dest_encoding)`.
pub(crate) fn convert_to<'a>(
  value: Datum<'a>,
  encoding: Datum<'_>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let text = as_text(value)?;
  let enc = encoding_name(as_text(encoding)?);
  let raw = match enc.as_str() {
    "UTF8" | "UTF_8" | "UNICODE" | "SQL_ASCII" => text.as_bytes().to_vec(),
    "LATIN1" | "ISO8859_1" | "ISO_8859_1" => {
      let mut out = Vec::with_capacity(text.len());
      for ch in text.chars() {
        let byte = u8::try_from(u32::from(ch))
          .map_err(|_| Error::InvalidArgument("character cannot be converted to LATIN1"))?;
        out.push(byte);
      }
      out
    }
    _ => return Err(Error::InvalidArgument("unsupported conversion encoding")),
  };
  Ok(Datum::Bytea(ctx.alloc_bytes(&raw)))
}

/// `convert_from(bytea, src_encoding)`.
pub(crate) fn convert_from<'a>(
  value: Datum<'a>,
  encoding: Datum<'_>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let Datum::Bytea(raw) = value else {
    return Err(Error::TypeMismatch {
      expected: "bytea",
      actual: type_name(value),
    });
  };
  let enc = encoding_name(as_text(encoding)?);
  let text = match enc.as_str() {
    "UTF8" | "UTF_8" | "UNICODE" => from_utf8(raw)
      .map_err(|_| Error::InvalidArgument("invalid UTF8 byte sequence"))?
      .to_owned(),
    "SQL_ASCII" => String::from_utf8_lossy(raw).into_owned(),
    "LATIN1" | "ISO8859_1" | "ISO_8859_1" => raw.iter().map(|&byte| char::from(byte)).collect(),
    _ => return Err(Error::InvalidArgument("unsupported conversion encoding")),
  };
  Ok(Datum::Text(ctx.alloc_text(&text)))
}

/// Extracts a `bytea` slice from a datum.
fn as_bytea<'a>(value: Datum<'a>) -> Result<&'a [u8]> {
  match value {
    Datum::Bytea(raw) => Ok(raw),
    other => Err(Error::TypeMismatch {
      expected: "bytea",
      actual: type_name(other),
    }),
  }
}

/// `sha224(bytea)`.
pub(crate) fn sha224<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let out = Sha224::digest(as_bytea(value)?);
  Ok(Datum::Bytea(ctx.alloc_bytes(out.as_slice())))
}

/// `sha256(bytea)`.
pub(crate) fn sha256<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let out = Sha256::digest(as_bytea(value)?);
  Ok(Datum::Bytea(ctx.alloc_bytes(out.as_slice())))
}

/// `sha384(bytea)`.
pub(crate) fn sha384<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let out = Sha384::digest(as_bytea(value)?);
  Ok(Datum::Bytea(ctx.alloc_bytes(out.as_slice())))
}

/// `sha512(bytea)`.
pub(crate) fn sha512<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let out = Sha512::digest(as_bytea(value)?);
  Ok(Datum::Bytea(ctx.alloc_bytes(out.as_slice())))
}

/// Decodes the PostgreSQL `escape` bytea notation.
fn escape_decode(body: &str) -> Vec<u8> {
  let mut out = Vec::with_capacity(body.len());
  let raw = body.as_bytes();
  let mut index = 0;
  while index < raw.len() {
    if raw[index] != b'\\' {
      out.push(raw[index]);
      index += 1;
      continue;
    }
    index += 1;
    if index >= raw.len() {
      out.push(b'\\');
      break;
    }
    if raw[index] == b'\\' {
      out.push(b'\\');
      index += 1;
      continue;
    }
    let mut value = 0u8;
    for _ in 0..3 {
      let Some(digit) = raw.get(index).and_then(|byte| {
        (b'0'..=b'7')
          .contains(byte)
          .then_some(byte.wrapping_sub(b'0'))
      }) else {
        break;
      };
      value = value.saturating_mul(8).saturating_add(digit);
      index += 1;
    }
    out.push(value);
  }
  out
}

/// Decodes standard base64, ignoring whitespace and requiring correct padding.
fn base64_decode(body: &str) -> Option<Vec<u8>> {
  let mut out = Vec::with_capacity(body.len() * 3 / 4);
  let mut buf = 0u32;
  let mut bit_cnt = 0u8;
  for byte in body.bytes() {
    if byte.is_ascii_whitespace() {
      continue;
    }
    let value = match byte {
      b'A'..=b'Z' => byte - b'A',
      b'a'..=b'z' => byte - b'a' + 26,
      b'0'..=b'9' => byte - b'0' + 52,
      b'+' => 62,
      b'/' => 63,
      b'=' => break,
      _ => return None,
    };
    buf = (buf << 6) | u32::from(value);
    bit_cnt += 6;
    if bit_cnt >= 8 {
      bit_cnt -= 8;
      out.push((buf >> bit_cnt) as u8);
      buf &= (1 << bit_cnt) - 1;
    }
  }
  Some(out)
}

/// `to_hex(bigint)` renders the unsigned two's-complement hexadecimal form,
/// matching PostgreSQL's handling of negative inputs.
pub(crate) fn to_hex<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  if value.is_null() {
    return Ok(Datum::Null);
  }
  let text = format!("{:x}", as_i64(value)? as u64);
  Ok(Datum::Text(ctx.alloc_text(&text)))
}

/// `to_char` with PostgreSQL date/time and numeric templates.
///
/// Temporal templates interpret `YYYY`, `MM`, `DD`, `HH24`, `MI`, `SS` and the
/// related PostgreSQL patterns; numeric templates interpret `9`, `0`, `.`,
/// `,`, `FM`, sign directives and quoted literals. Types that PostgreSQL does
/// not format fall back to their stable text rendering.
pub(crate) fn to_char<'a>(
  value: Datum<'a>,
  format: Option<Datum<'a>>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  if value.is_null() || format.is_some_and(Datum::is_null) {
    return Ok(Datum::Null);
  }
  let text = match format.and_then(Datum::as_text) {
    Some(fmt) => format_value(value, fmt)?,
    None => plain_text(value)?,
  };
  Ok(Datum::Text(ctx.alloc_text(&text)))
}

/// Formats one value with a template, falling back to plain text for types
/// without a PostgreSQL formatting template.
fn format_value(value: Datum<'_>, fmt: &str) -> Result<String> {
  match value {
    Datum::Timestamp(stamp) => Ok(render_temporal(&stamp_parts(stamp), fmt)),
    Datum::Date(days) => Ok(render_temporal(&stamp_parts(date_stamp(days)?), fmt)),
    Datum::Time(micro) => Ok(render_temporal(&time_parts(micro, 0), fmt)),
    Datum::TimeTz(micro, offset) => Ok(render_temporal(&time_parts(micro, offset), fmt)),
    other if is_numeric(other) => Ok(render_numeric_value(&to_numeric(other)?, fmt)),
    other => plain_text(other),
  }
}

/// Stable text rendering used when no template applies.
fn plain_text(value: Datum<'_>) -> Result<String> {
  Ok(match value {
    Datum::Text(text) => String::from(text),
    Datum::Bool(flag) => String::from(if flag { "true" } else { "false" }),
    Datum::Int1(value) => value.to_string(),
    Datum::Int2(value) => value.to_string(),
    Datum::Int4(value) => value.to_string(),
    Datum::Int8(value) => value.to_string(),
    Datum::Int128(value) => value.to_string(),
    Datum::Uint1(value) => value.to_string(),
    Datum::Uint2(value) => value.to_string(),
    Datum::Uint4(value) => value.to_string(),
    Datum::Uint8(value) => value.to_string(),
    Datum::Uint128(value) => value.to_string(),
    Datum::Float4(value) => value.to_string(),
    Datum::Float8(value) => value.to_string(),
    Datum::Numeric(value) => value.to_string(),
    Datum::Date(value) => value.to_string(),
    Datum::Time(value) => value.to_string(),
    Datum::Timestamp(value) => value.as_microsecond().to_string(),
    Datum::Uuid(value) => value.to_string(),
    Datum::Inet(value) => value.to_string(),
    Datum::Bytea(value) => String::from_utf8_lossy(value).into_owned(),
    Datum::Jsonb(value) => String::from_utf8_lossy(value).into_owned(),
    other => {
      return Err(Error::TypeMismatch {
        expected: "formattable",
        actual: type_name(other),
      });
    }
  })
}

/// Whether a datum feeds the numeric template formatter.
const fn is_numeric(value: Datum<'_>) -> bool {
  matches!(
    value,
    Datum::Int1(_)
      | Datum::Int2(_)
      | Datum::Int4(_)
      | Datum::Int8(_)
      | Datum::Int128(_)
      | Datum::Uint1(_)
      | Datum::Uint2(_)
      | Datum::Uint4(_)
      | Datum::Uint8(_)
      | Datum::Uint128(_)
      | Datum::Float4(_)
      | Datum::Float8(_)
      | Datum::Numeric(_)
  )
}

/// Microseconds in one day.
const MICROS_PER_DAY: i64 = 86_400_000_000;

/// Converts an epoch day into a UTC midnight timestamp.
fn date_stamp(days: i32) -> Result<Timestamp> {
  let micros = i64::from(days)
    .checked_mul(MICROS_PER_DAY)
    .ok_or(Error::NumericOutOfRange("date"))?;
  Timestamp::from_microsecond(micros).map_err(|_| Error::NumericOutOfRange("date"))
}

/// Calendar and time fields used by temporal templates.
struct StampParts {
  year: i32,
  month: u32,
  day: u32,
  hour: u32,
  minute: u32,
  second: u32,
  nanos: u32,
  weekday: u32,
  day_of_year: u32,
  week: u32,
  iso_week: u32,
  offset_sec: i32,
}

/// Splits one UTC timestamp into template fields.
fn stamp_parts(stamp: Timestamp) -> StampParts {
  let zoned = stamp.to_zoned_datetime(TimeZone::UTC);
  let iso_day = zoned.weekday() as i16;
  let day_of_year = u32::try_from(zoned.day_of_year()).unwrap_or(0);
  StampParts {
    year: i32::from(zoned.year()),
    month: u32::try_from(zoned.month()).unwrap_or(0),
    day: u32::try_from(zoned.day()).unwrap_or(0),
    hour: u32::try_from(zoned.hour()).unwrap_or(0),
    minute: u32::try_from(zoned.minute()).unwrap_or(0),
    second: u32::try_from(zoned.second()).unwrap_or(0),
    nanos: u32::try_from(zoned.subsec_nanosecond()).unwrap_or(0),
    weekday: u32::try_from(iso_day % 7 + 1).unwrap_or(0),
    day_of_year,
    week: day_of_year.saturating_sub(1) / 7 + 1,
    iso_week: u32::try_from(zoned.iso_week_date().week()).unwrap_or(0),
    offset_sec: 0,
  }
}

/// Splits one time-of-day value into template fields.
fn time_parts(micros: i64, offset_sec: i32) -> StampParts {
  let tod = micros.rem_euclid(MICROS_PER_DAY);
  StampParts {
    year: 1970,
    month: 1,
    day: 1,
    hour: u32::try_from(tod / 3_600_000_000).unwrap_or(0),
    minute: u32::try_from(tod / 60_000_000 % 60).unwrap_or(0),
    second: u32::try_from(tod / 1_000_000 % 60).unwrap_or(0),
    nanos: u32::try_from(tod % 1_000_000 * 1_000).unwrap_or(0),
    weekday: 5,
    day_of_year: 1,
    week: 1,
    iso_week: 1,
    offset_sec,
  }
}

const MONTH_FULL: [&str; 12] = [
  "January",
  "February",
  "March",
  "April",
  "May",
  "June",
  "July",
  "August",
  "September",
  "October",
  "November",
  "December",
];
const MONTH_ABBR: [&str; 12] = [
  "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];
const DAY_FULL: [&str; 7] = [
  "Sunday",
  "Monday",
  "Tuesday",
  "Wednesday",
  "Thursday",
  "Friday",
  "Saturday",
];
const DAY_ABBR: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];

/// Renders one temporal template.
fn render_temporal(parts: &StampParts, fmt: &str) -> String {
  let mut out = String::with_capacity(fmt.len() + 8);
  let mut rest = fmt;
  let mut fill = false;
  let mut last_num: Option<i64> = None;
  while !rest.is_empty() {
    if let Some(after) = rest.strip_prefix('"') {
      match after.find('"') {
        Some(end) => {
          out.push_str(&after[..end]);
          rest = &after[end + 1..];
        }
        None => {
          out.push_str(after);
          rest = "";
        }
      }
      continue;
    }
    if let Some(after) = rest.strip_prefix("FM").or_else(|| rest.strip_prefix("fm")) {
      fill = true;
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("HH24") {
      push_num(&mut out, parts.hour, 2, fill);
      last_num = Some(i64::from(parts.hour));
      rest = after;
      continue;
    }
    if let Some(after) = rest
      .strip_prefix("HH12")
      .or_else(|| rest.strip_prefix("HH"))
    {
      let hour = hour12(parts.hour);
      push_num(&mut out, hour, 2, fill);
      last_num = Some(i64::from(hour));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("YYYY") {
      push_num(&mut out, u32::try_from(parts.year).unwrap_or(0), 4, fill);
      last_num = Some(i64::from(parts.year));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("YYY") {
      let year = u32::try_from(parts.year.rem_euclid(1000)).unwrap_or(0);
      push_num(&mut out, year, 3, fill);
      last_num = Some(i64::from(year));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("YY") {
      let year = u32::try_from(parts.year.rem_euclid(100)).unwrap_or(0);
      push_num(&mut out, year, 2, fill);
      last_num = Some(i64::from(year));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix('Y') {
      let year = u32::try_from(parts.year.rem_euclid(10)).unwrap_or(0);
      push_num(&mut out, year, 1, fill);
      last_num = Some(i64::from(year));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("MM") {
      push_num(&mut out, parts.month, 2, fill);
      last_num = Some(i64::from(parts.month));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("MONTH") {
      push_name(
        &mut out,
        month_name(parts.month, 0),
        9,
        fill,
        NameCase::Upper,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("Month") {
      push_name(
        &mut out,
        month_name(parts.month, 0),
        9,
        fill,
        NameCase::Title,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("month") {
      push_name(
        &mut out,
        month_name(parts.month, 0),
        9,
        fill,
        NameCase::Lower,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("MON") {
      push_name(
        &mut out,
        month_name(parts.month, 1),
        0,
        true,
        NameCase::Upper,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("Mon") {
      push_name(
        &mut out,
        month_name(parts.month, 1),
        0,
        true,
        NameCase::Title,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("mon") {
      push_name(
        &mut out,
        month_name(parts.month, 1),
        0,
        true,
        NameCase::Lower,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("DAY") {
      push_name(
        &mut out,
        day_name(parts.weekday, 0),
        9,
        fill,
        NameCase::Upper,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("Day") {
      push_name(
        &mut out,
        day_name(parts.weekday, 0),
        9,
        fill,
        NameCase::Title,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("day") {
      push_name(
        &mut out,
        day_name(parts.weekday, 0),
        9,
        fill,
        NameCase::Lower,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("DY") {
      push_name(
        &mut out,
        day_name(parts.weekday, 1),
        0,
        true,
        NameCase::Upper,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("Dy") {
      push_name(
        &mut out,
        day_name(parts.weekday, 1),
        0,
        true,
        NameCase::Title,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("dy") {
      push_name(
        &mut out,
        day_name(parts.weekday, 1),
        0,
        true,
        NameCase::Lower,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("DDD") {
      push_num(&mut out, parts.day_of_year, 3, fill);
      last_num = Some(i64::from(parts.day_of_year));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("DD") {
      push_num(&mut out, parts.day, 2, fill);
      last_num = Some(i64::from(parts.day));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("MI") {
      push_num(&mut out, parts.minute, 2, fill);
      last_num = Some(i64::from(parts.minute));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("SS") {
      push_num(&mut out, parts.second, 2, fill);
      last_num = Some(i64::from(parts.second));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("MS") {
      push_num(&mut out, parts.nanos / 1_000_000, 3, fill);
      last_num = Some(i64::from(parts.nanos / 1_000_000));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("US") {
      push_num(&mut out, parts.nanos / 1_000, 6, fill);
      last_num = Some(i64::from(parts.nanos / 1_000));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("A.M.") {
      out.push_str(if parts.hour < 12 { "A.M." } else { "P.M." });
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("P.M.") {
      out.push_str(if parts.hour < 12 { "A.M." } else { "P.M." });
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("a.m.") {
      out.push_str(if parts.hour < 12 { "a.m." } else { "p.m." });
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("p.m.") {
      out.push_str(if parts.hour < 12 { "a.m." } else { "p.m." });
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("AM") {
      out.push_str(if parts.hour < 12 { "AM" } else { "PM" });
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("PM") {
      out.push_str(if parts.hour < 12 { "AM" } else { "PM" });
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("am") {
      out.push_str(if parts.hour < 12 { "am" } else { "pm" });
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("pm") {
      out.push_str(if parts.hour < 12 { "am" } else { "pm" });
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("TZ") {
      out.push_str("UTC");
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("tz") {
      out.push_str("utc");
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("OF") {
      out.push_str(&zone_text(parts.offset_sec));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix('Q') {
      push_num(&mut out, parts.month.saturating_sub(1) / 3 + 1, 1, fill);
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("WW") {
      push_num(&mut out, parts.week, 2, fill);
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("IW") {
      push_num(&mut out, parts.iso_week, 2, fill);
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix('D') {
      push_num(&mut out, parts.weekday, 1, fill);
      last_num = Some(i64::from(parts.weekday));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("TH") {
      if let Some(value) = last_num
        && !fill
      {
        out.push_str(ordinal_suffix(value, true));
      }
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("th") {
      if let Some(value) = last_num
        && !fill
      {
        out.push_str(ordinal_suffix(value, false));
      }
      rest = after;
      continue;
    }
    let Some(ch) = rest.chars().next() else {
      break;
    };
    out.push(ch);
    rest = &rest[ch.len_utf8()..];
  }
  out
}

/// 12-hour clock value, where midnight and noon map to 12.
const fn hour12(hour: u32) -> u32 {
  if hour % 12 == 0 { 12 } else { hour % 12 }
}

/// Appends one zero-padded number.
fn push_num(out: &mut String, value: u32, width: usize, fill: bool) {
  let mut buf = ItoaBuffer::new();
  let digits = buf.format(value);
  if !fill {
    for _ in digits.len()..width {
      out.push('0');
    }
  }
  out.push_str(digits);
}

/// Upper/lower/title casing for month and day names.
#[derive(Clone, Copy)]
enum NameCase {
  Upper,
  Title,
  Lower,
}

/// Returns the requested month name form.
fn month_name(month: u32, abbr: usize) -> &'static str {
  let index = usize::try_from(month.saturating_sub(1))
    .unwrap_or(0)
    .min(MONTH_FULL.len() - 1);
  if abbr == 1 {
    MONTH_ABBR[index]
  } else {
    MONTH_FULL[index]
  }
}

/// Returns the requested weekday name form.
fn day_name(weekday: u32, abbr: usize) -> &'static str {
  let index = usize::try_from(weekday.saturating_sub(1))
    .unwrap_or(0)
    .min(DAY_FULL.len() - 1);
  if abbr == 1 {
    DAY_ABBR[index]
  } else {
    DAY_FULL[index]
  }
}

/// Appends one name, padded to `width` in non-fill mode.
fn push_name(out: &mut String, name: &str, width: usize, fill: bool, case: NameCase) {
  let text = match case {
    NameCase::Upper => name.to_ascii_uppercase(),
    NameCase::Title => String::from(name),
    NameCase::Lower => name.to_ascii_lowercase(),
  };
  out.push_str(&text);
  if !fill {
    for _ in text.len()..width {
      out.push(' ');
    }
  }
}

/// Formats one UTC offset for `TZ`/`OF`.
fn zone_text(offset_sec: i32) -> String {
  if offset_sec == 0 {
    return String::from("+00");
  }
  let sign = if offset_sec < 0 { '-' } else { '+' };
  let abs = offset_sec.unsigned_abs();
  format!("{sign}{:02}:{:02}", abs / 3600, abs % 3600 / 60)
}

/// Appends the English ordinal suffix of one value.
fn ordinal_suffix(value: i64, upper: bool) -> &'static str {
  let tail = value.unsigned_abs() % 100;
  let suffix = if (11..=13).contains(&tail) {
    "th"
  } else {
    match tail % 10 {
      1 => "st",
      2 => "nd",
      3 => "rd",
      _ => "th",
    }
  };
  if upper {
    match suffix {
      "st" => "ST",
      "nd" => "ND",
      "rd" => "RD",
      _ => "TH",
    }
  } else {
    suffix
  }
}

/// One parsed numeric template token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NumToken {
  Digit(u8),
  Decimal,
  Group,
  Currency,
  Sign(SignMode),
  Ordinal(bool),
  Roman(bool),
  Literal(char),
  Fill,
}

/// PostgreSQL numeric sign directive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SignMode {
  S,
  Mi,
  Pl,
  Sg,
  Pr,
}

/// Parses a numeric template into tokens.
fn num_token_li(fmt: &str) -> Vec<NumToken> {
  let mut out = Vec::with_capacity(fmt.len());
  let mut rest = fmt;
  while !rest.is_empty() {
    if let Some(after) = rest.strip_prefix("FM").or_else(|| rest.strip_prefix("fm")) {
      out.push(NumToken::Fill);
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("SG").or_else(|| rest.strip_prefix("sg")) {
      out.push(NumToken::Sign(SignMode::Sg));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("MI").or_else(|| rest.strip_prefix("mi")) {
      out.push(NumToken::Sign(SignMode::Mi));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("PL").or_else(|| rest.strip_prefix("pl")) {
      out.push(NumToken::Sign(SignMode::Pl));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("PR").or_else(|| rest.strip_prefix("pr")) {
      out.push(NumToken::Sign(SignMode::Pr));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("TH") {
      out.push(NumToken::Ordinal(true));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("th") {
      out.push(NumToken::Ordinal(false));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("RN") {
      out.push(NumToken::Roman(true));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("rn") {
      out.push(NumToken::Roman(false));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix('S').or_else(|| rest.strip_prefix('s')) {
      out.push(NumToken::Sign(SignMode::S));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix('9') {
      out.push(NumToken::Digit(b'9'));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix('0') {
      out.push(NumToken::Digit(b'0'));
      rest = after;
      continue;
    }
    if let Some(after) = rest
      .strip_prefix('.')
      .or_else(|| rest.strip_prefix('D'))
      .or_else(|| rest.strip_prefix('d'))
    {
      out.push(NumToken::Decimal);
      rest = after;
      continue;
    }
    if let Some(after) = rest
      .strip_prefix(',')
      .or_else(|| rest.strip_prefix('G'))
      .or_else(|| rest.strip_prefix('g'))
    {
      out.push(NumToken::Group);
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix('L') {
      out.push(NumToken::Currency);
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix('"') {
      match after.find('"') {
        Some(end) => {
          for ch in after[..end].chars() {
            out.push(NumToken::Literal(ch));
          }
          rest = &after[end + 1..];
        }
        None => {
          for ch in after.chars() {
            out.push(NumToken::Literal(ch));
          }
          rest = "";
        }
      }
      continue;
    }
    let Some(ch) = rest.chars().next() else {
      break;
    };
    out.push(NumToken::Literal(ch));
    rest = &rest[ch.len_utf8()..];
  }
  out
}

/// Renders one PostgreSQL numeric template.
fn render_numeric_value(value: &PgNumeric, fmt: &str) -> String {
  if value.is_nan() {
    return String::from("NaN");
  }
  if value.is_infinite() {
    return if value.is_negative() {
      String::from("-Infinity")
    } else {
      String::from("Infinity")
    };
  }
  let token_li = num_token_li(fmt);
  let fill = token_li.contains(&NumToken::Fill);
  let mut pre_slots = 0usize;
  let mut post_slots = 0usize;
  let mut after_decimal = false;
  let mut first_digit = None;
  let mut first_sign = None;
  for (index, token) in token_li.iter().enumerate() {
    match token {
      NumToken::Digit(_) => {
        first_digit.get_or_insert(index);
        if after_decimal {
          post_slots += 1;
        } else {
          pre_slots += 1;
        }
      }
      NumToken::Decimal => after_decimal = true,
      NumToken::Sign(_) => {
        first_sign.get_or_insert(index);
      }
      _ => {}
    }
  }
  let sign_prefix = matches!((first_sign, first_digit), (Some(sign), Some(digit)) if sign < digit);
  let sign_mode = token_li.iter().find_map(|token| match token {
    NumToken::Sign(mode) => Some(*mode),
    _ => None,
  });
  let scale = i64::try_from(post_slots).unwrap_or(i64::MAX);
  let rounded = value.round(scale);
  let negative = rounded.is_negative() && !rounded.is_zero();
  let Some(decimal) = rounded.abs_val().to_big_decimal() else {
    return String::new();
  };
  let plain = decimal.to_plain_string();
  let (int_raw, frac_raw) = plain
    .split_once('.')
    .map_or((plain.as_str(), ""), |(int, frac)| (int, frac));
  let int_norm = int_raw.trim_start_matches('0');
  let int_norm = if int_norm.is_empty() { "0" } else { int_norm };
  if int_norm != "0" && int_norm.len() > pre_slots {
    return overflow_text(pre_slots, post_slots);
  }
  let mut frac = String::with_capacity(post_slots.max(frac_raw.len()));
  frac.push_str(frac_raw);
  while frac.len() < post_slots {
    frac.push('0');
  }
  frac.truncate(post_slots);

  let decimal_pos = token_li
    .iter()
    .position(|token| *token == NumToken::Decimal);
  // PostgreSQL suppresses the integer zero of a fractional value unless the
  // template forces it with a `0` placeholder (`to_char(0.5, '9.9')` -> '  .5').
  let has_int_zero_slot = token_li
    .iter()
    .take(decimal_pos.unwrap_or(token_li.len()))
    .any(|token| *token == NumToken::Digit(b'0'));
  let suppress_int_zero = post_slots > 0 && int_norm == "0" && !has_int_zero_slot;
  let post_zero_last = decimal_pos.and_then(|start| {
    token_li[start..]
      .iter()
      .enumerate()
      .filter(|(_, token)| **token == NumToken::Digit(b'0'))
      .map(|(offset, _)| offset)
      .next_back()
  });
  let post_end = if fill {
    let nonzero = frac
      .bytes()
      .rposition(|byte| byte != b'0')
      .map_or(0, |i| i + 1);
    let zero_slots = post_zero_last.map_or(0, |i| i + 1);
    nonzero.max(zero_slots)
  } else {
    post_slots
  };

  let lead = pre_slots.saturating_sub(int_norm.len());
  // PostgreSQL fills every pre-decimal slot from the first `0` placeholder
  // rightward with zeros, and writes the sign just before that run.
  let mut zero_start = None;
  let mut pre_seen = 0usize;
  for token in token_li
    .iter()
    .take_while(|token| **token != NumToken::Decimal)
  {
    match *token {
      NumToken::Digit(b'0') => {
        zero_start = Some(pre_seen);
        break;
      }
      NumToken::Digit(_) => pre_seen += 1,
      _ => {}
    }
  }
  let sign_slot = zero_start.map_or(lead, |start| start.min(lead));
  let mut pre_index = 0usize;
  let mut post_index = 0usize;
  let mut digit_started = false;
  let mut int_written = false;
  let mut decimal_seen = false;
  let mut out = String::with_capacity(fmt.len() + 8);
  for token in &token_li {
    match *token {
      NumToken::Fill => {}
      NumToken::Literal(ch) => out.push(ch),
      NumToken::Digit(_) => {
        if decimal_seen {
          if post_index < post_end {
            let digit = frac.as_bytes().get(post_index).copied().unwrap_or(b'0');
            out.push(char::from(digit));
          }
          post_index += 1;
        } else {
          if !digit_started && pre_index == sign_slot {
            write_leading_sign(&mut out, sign_mode, sign_prefix, negative, fill);
            digit_started = true;
          }
          if pre_index < lead {
            if zero_start.is_some_and(|start| pre_index >= start) {
              out.push('0');
              int_written = true;
            } else if !fill {
              out.push(' ');
            }
          } else {
            if suppress_int_zero {
              if !fill {
                out.push(' ');
              }
            } else {
              let slot = pre_index.saturating_sub(lead);
              let digit = int_norm.as_bytes().get(slot).copied().unwrap_or(b'0');
              out.push(char::from(digit));
              int_written = true;
            }
          }
          pre_index += 1;
        }
      }
      NumToken::Decimal => {
        if post_slots > 0 {
          out.push('.');
        }
        decimal_seen = true;
      }
      NumToken::Group => {
        if decimal_seen || int_written {
          out.push(',');
        } else if !fill {
          out.push(' ');
        }
      }
      NumToken::Currency => out.push('$'),
      NumToken::Sign(mode) => write_sign(&mut out, Some(mode), sign_prefix, negative, fill),
      NumToken::Ordinal(upper) => {
        if !negative {
          out.push_str(ordinal_suffix(int_value(int_norm), upper));
        }
      }
      NumToken::Roman(upper) => out.push_str(&roman_numeral(int_norm, upper)),
    }
  }
  out
}

/// Writes one sign directive at the current position.
fn write_sign(out: &mut String, mode: Option<SignMode>, prefix: bool, negative: bool, fill: bool) {
  match mode {
    None => {
      if negative {
        out.push('-');
      }
    }
    Some(SignMode::S | SignMode::Sg) => {
      if !prefix {
        out.push(if negative { '-' } else { '+' });
      }
    }
    Some(SignMode::Mi) => {
      if negative {
        out.push('-');
      } else if !fill {
        out.push(' ');
      }
    }
    Some(SignMode::Pl) => {
      if negative {
        if !fill {
          out.push(' ');
        }
      } else {
        out.push('+');
      }
    }
    Some(SignMode::Pr) => {
      if negative {
        out.push('>');
      } else if !fill {
        out.push(' ');
      }
    }
  }
}

/// Writes a sign anchored to the first significant digit.
fn write_leading_sign(
  out: &mut String,
  mode: Option<SignMode>,
  prefix: bool,
  negative: bool,
  fill: bool,
) {
  match mode {
    // PostgreSQL reserves one column for the implicit sign, so a positive
    // value still gains a leading space unless fill mode is active.
    None => {
      if negative {
        out.push('-');
      } else if !fill {
        out.push(' ');
      }
    }
    Some(SignMode::S | SignMode::Sg) if prefix => {
      out.push(if negative { '-' } else { '+' });
    }
    Some(SignMode::Pr) if negative => out.push('<'),
    Some(SignMode::Pr) if !fill => out.push(' '),
    _ => {}
  }
}

/// Parses the normalized integer digits as a signed value.
fn int_value(digits: &str) -> i64 {
  digits.parse().unwrap_or(0)
}

/// Builds the overflow rendering of one numeric template.
fn overflow_text(pre_slots: usize, post_slots: usize) -> String {
  let mut out = String::with_capacity(pre_slots + post_slots + 1);
  for _ in 0..pre_slots {
    out.push('#');
  }
  if post_slots > 0 {
    out.push('.');
    for _ in 0..post_slots {
      out.push('#');
    }
  }
  out
}

/// Converts normalized integer digits into a Roman numeral.
fn roman_numeral(digits: &str, upper: bool) -> String {
  const TABLE: [(i32, &str); 13] = [
    (1000, "m"),
    (900, "cm"),
    (500, "d"),
    (400, "cd"),
    (100, "c"),
    (90, "xc"),
    (50, "l"),
    (40, "xl"),
    (10, "x"),
    (9, "ix"),
    (5, "v"),
    (4, "iv"),
    (1, "i"),
  ];
  let Ok(mut value) = digits.parse::<i32>() else {
    return "#".repeat(15);
  };
  if !(1..=3999).contains(&value) {
    return "#".repeat(15);
  }
  let mut out = String::new();
  for (step, symbol) in TABLE {
    while value >= step {
      out.push_str(symbol);
      value -= step;
    }
  }
  if upper {
    out = out.to_ascii_uppercase();
  }
  out
}

/// `casefold`.
pub(crate) fn casefold<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let folded = text::casefold(as_text(value)?);
  Ok(Datum::Text(ctx.alloc_text(&folded)))
}

/// `length` and its aliases count characters.
pub(crate) fn char_length(value: Datum<'_>) -> Result<Datum<'_>> {
  let count = as_text(value)?.chars().count();
  Ok(Datum::Int4(int4(count)?))
}

/// `octet_length`.
pub(crate) fn octet_length(value: Datum<'_>) -> Result<Datum<'_>> {
  let count = match value {
    Datum::Bytea(raw) => raw.len(),
    other => as_text(other)?.len(),
  };
  Ok(Datum::Int4(int4(count)?))
}

/// `bit_length`.
pub(crate) fn bit_length(value: Datum<'_>) -> Result<Datum<'_>> {
  let byte_len = match value {
    Datum::Bytea(raw) => raw.len(),
    other => as_text(other)?.len(),
  };
  let bit_cnt = byte_len
    .checked_mul(8)
    .ok_or(Error::NumericOutOfRange("bit length"))?;
  Ok(Datum::Int4(int4(bit_cnt)?))
}

/// Narrows a `usize` to `int4`.
fn int4(value: usize) -> Result<i32> {
  i32::try_from(value).map_err(|_| Error::NumericOutOfRange("result length"))
}

/// `substr` and `substring`.
pub(crate) fn substr<'a>(
  value: Datum<'a>,
  start: Datum<'_>,
  len: Option<Datum<'_>>,
) -> Result<Datum<'a>> {
  let start = as_i64(start)?;
  let len = len.map(as_i64).transpose()?;
  let slice = text::substr(as_text(value)?, start, len);
  Ok(Datum::Text(slice))
}

/// `position`; the SQL form puts the substring first.
pub(crate) fn position<'a>(needle: Datum<'_>, haystack: Datum<'a>) -> Result<Datum<'a>> {
  let found = text::strpos(as_text(haystack)?, as_text(needle)?);
  Ok(Datum::Int4(int4(found)?))
}

/// `strpos`; the function form puts the string first.
pub(crate) fn strpos<'a>(haystack: Datum<'a>, needle: Datum<'_>) -> Result<Datum<'a>> {
  let found = text::strpos(as_text(haystack)?, as_text(needle)?);
  Ok(Datum::Int4(int4(found)?))
}

/// `replace`.
pub(crate) fn replace<'a>(
  value: Datum<'a>,
  from: Datum<'_>,
  to: Datum<'_>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let replaced = text::replace_all(as_text(value)?, as_text(from)?, as_text(to)?);
  Ok(Datum::Text(ctx.alloc_text(&replaced)))
}

/// `split_part`.
pub(crate) fn split_part<'a>(
  value: Datum<'a>,
  delim: Datum<'_>,
  field: Datum<'_>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let part = text::split_part(as_text(value)?, as_text(delim)?, as_i64(field)?)
    .ok_or(Error::InvalidArgument("split_part field must be positive"))?;
  Ok(Datum::Text(ctx.alloc_text(&part)))
}

/// `like`.
pub(crate) fn like<'a>(
  value: Datum<'a>,
  pattern: Datum<'_>,
  escape: Option<Datum<'_>>,
) -> Result<Datum<'a>> {
  let escape = like_escape(escape)?;
  Ok(Datum::Bool(text::like_match_with(
    as_text(value)?,
    as_text(pattern)?,
    escape,
  )))
}

/// `ilike`.
pub(crate) fn ilike<'a>(
  value: Datum<'a>,
  pattern: Datum<'_>,
  escape: Option<Datum<'_>>,
) -> Result<Datum<'a>> {
  let escape = like_escape(escape)?;
  Ok(Datum::Bool(text::like_match_insensitive_with(
    as_text(value)?,
    as_text(pattern)?,
    escape,
  )))
}

/// Resolves the optional `ESCAPE` argument; `None` keeps the backslash default.
fn like_escape(escape: Option<Datum<'_>>) -> Result<Option<char>> {
  let Some(escape) = escape else {
    return Ok(Some('\\'));
  };
  let mut chars = as_text(escape)?.chars();
  let first = chars.next();
  if first.is_some() && chars.next().is_some() {
    return Err(Error::InvalidArgument(
      "LIKE escape must be a single character",
    ));
  }
  Ok(first)
}

/// `concat`; `NULL` arguments are skipped.
pub(crate) fn concat<'a>(arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let mut out = String::new();
  for datum in arg_li {
    if let Some(part) = text::datum_to_text(*datum) {
      if out.len() + part.len() > MAX_RESULT {
        return Err(Error::InvalidArgument("concat result is too large"));
      }
      out.push_str(&part);
    }
  }
  Ok(Datum::Text(ctx.alloc_text(&out)))
}

/// `concat_ws`; the separator must be non-null and null values are skipped.
pub(crate) fn concat_ws<'a>(arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let (separator, val_li) = arg_li
    .split_first()
    .ok_or(Error::InvalidArgument("concat_ws needs a separator"))?;
  if separator.is_null() {
    return Ok(Datum::Null);
  }
  let separator = as_text(*separator)?;
  let mut out = String::new();
  let mut first = true;
  for datum in val_li {
    let Some(part) = text::datum_to_text(*datum) else {
      continue;
    };
    if !first {
      out.push_str(separator);
    }
    first = false;
    if out.len() + part.len() > MAX_RESULT {
      return Err(Error::InvalidArgument("concat_ws result is too large"));
    }
    out.push_str(&part);
  }
  Ok(Datum::Text(ctx.alloc_text(&out)))
}

/// `repeat`.
pub(crate) fn repeat<'a>(
  value: Datum<'a>,
  count: Datum<'_>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let count = as_i64(count)?;
  if count <= 0 {
    return Ok(Datum::Text(""));
  }
  let source = as_text(value)?;
  let count = usize::try_from(count).map_err(|_| Error::NumericOutOfRange("repeat count"))?;
  let total = source
    .len()
    .checked_mul(count)
    .ok_or(Error::NumericOutOfRange("repeat length"))?;
  if total > MAX_RESULT {
    return Err(Error::InvalidArgument("repeat result is too large"));
  }
  let mut out = String::with_capacity(total);
  for _ in 0..count {
    out.push_str(source);
  }
  Ok(Datum::Text(ctx.alloc_text(&out)))
}

/// `reverse`.
pub(crate) fn reverse<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let reversed: String = as_text(value)?.chars().rev().collect();
  Ok(Datum::Text(ctx.alloc_text(&reversed)))
}

/// `left`.
pub(crate) fn left<'a>(value: Datum<'a>, count: Datum<'_>) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let count = as_i64(count)?;
  let char_cnt = source.chars().count();
  let take = if count >= 0 {
    usize::try_from(count).unwrap_or(usize::MAX).min(char_cnt)
  } else {
    char_cnt.saturating_sub(usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX))
  };
  let end = text::char_offset(source, take);
  Ok(Datum::Text(&source[..end]))
}

/// `right`.
pub(crate) fn right<'a>(value: Datum<'a>, count: Datum<'_>) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let count = as_i64(count)?;
  let char_cnt = source.chars().count();
  let skip = if count >= 0 {
    char_cnt.saturating_sub(usize::try_from(count).unwrap_or(usize::MAX))
  } else {
    usize::try_from(count.unsigned_abs())
      .unwrap_or(usize::MAX)
      .min(char_cnt)
  };
  let begin = text::char_offset(source, skip);
  Ok(Datum::Text(&source[begin..]))
}

/// `btrim`, `trim`, `ltrim` and `rtrim`.
pub(crate) fn trim<'a>(
  value: Datum<'a>,
  char_set: Option<Datum<'_>>,
  left_side: bool,
  right_side: bool,
) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let custom = char_set.map(as_text).transpose()?;
  let predicate = |ch: char| match custom {
    Some(set) => set.contains(ch),
    None => ch.is_whitespace(),
  };
  let trimmed = if left_side && right_side {
    source.trim_matches(predicate)
  } else if left_side {
    source.trim_start_matches(predicate)
  } else {
    source.trim_end_matches(predicate)
  };
  Ok(Datum::Text(trimmed))
}

/// `lpad` and `rpad`.
pub(crate) fn pad<'a>(
  value: Datum<'a>,
  length: Datum<'_>,
  fill: Option<Datum<'_>>,
  on_left: bool,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let target = as_i64(length)?;
  let fill = fill.map(as_text).transpose()?.unwrap_or(" ");
  let target = usize::try_from(target.max(0)).unwrap_or(usize::MAX);
  if target > MAX_RESULT {
    return Err(Error::InvalidArgument("pad result is too large"));
  }
  let source_len = source.chars().count();
  if source_len >= target {
    let end = text::char_offset(source, target);
    return Ok(Datum::Text(ctx.alloc_text(&source[..end])));
  }
  let padding = target - source_len;
  let fill_char_cnt = fill.chars().count();
  if fill_char_cnt == 0 {
    return Ok(Datum::Text(ctx.alloc_text(source)));
  }
  let pad_byte = (padding / fill_char_cnt)
    .saturating_mul(fill.len())
    .saturating_add(text::char_offset(fill, padding % fill_char_cnt));
  let total = source.len().saturating_add(pad_byte);
  if total > MAX_RESULT {
    return Err(Error::InvalidArgument("pad result is too large"));
  }
  let mut out = String::with_capacity(total);
  if on_left {
    out.extend(fill.chars().cycle().take(padding));
    out.push_str(source);
  } else {
    out.push_str(source);
    out.extend(fill.chars().cycle().take(padding));
  }
  Ok(Datum::Text(ctx.alloc_text(&out)))
}

/// `starts_with`.
pub(crate) fn starts_with<'a>(value: Datum<'a>, prefix: Datum<'_>) -> Result<Datum<'a>> {
  Ok(Datum::Bool(as_text(value)?.starts_with(as_text(prefix)?)))
}

/// `ascii`.
pub(crate) fn ascii(value: Datum<'_>) -> Result<Datum<'_>> {
  let first = as_text(value)?.chars().next().unwrap_or('\0');
  Ok(Datum::Int4(first as i32))
}

/// `chr`.
pub(crate) fn chr<'a>(code: Datum<'_>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let code = as_i64(code)?;
  let code = u32::try_from(code).map_err(|_| Error::NumericInvalid("invalid code point"))?;
  if code == 0 {
    return Err(Error::NumericInvalid("null character not permitted"));
  }
  let ch = char::from_u32(code).ok_or(Error::NumericInvalid("invalid code point"))?;
  let mut out = String::with_capacity(4);
  out.push(ch);
  Ok(Datum::Text(ctx.alloc_text(&out)))
}

/// Strips the replacement-only `'g'` flag without allocating unless present.
fn compile_regex_flag(flag: &str) -> Cow<'_, str> {
  if flag.contains('g') {
    Cow::Owned(flag.replace('g', ""))
  } else {
    Cow::Borrowed(flag)
  }
}

/// `regexp_like`.
pub(crate) fn regexp_like<'a>(
  value: Datum<'_>,
  pattern: Datum<'_>,
  flag: Option<Datum<'_>>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let pattern = as_text(pattern)?;
  let flag = regex_flag(flag)?;
  let compile = compile_regex_flag(&flag);
  let matched = ctx.with_compiled_regex(pattern, compile.as_ref(), |compiled| match compiled {
    CompiledRegex::Fast(regex) => Ok(regex.is_match(source)),
    CompiledRegex::Fancy(regex) => Ok(regex.is_match(source)?),
  })?;
  Ok(Datum::Bool(matched))
}

/// `regexp_match` returns the first capture group, or `NULL`.
pub(crate) fn regexp_match<'a>(
  value: Datum<'a>,
  pattern: Datum<'_>,
  flag: Option<Datum<'_>>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let pattern = as_text(pattern)?;
  let flag = regex_flag(flag)?;
  let compile = compile_regex_flag(&flag);
  ctx.with_compiled_regex(pattern, compile.as_ref(), |compiled| {
    let matched = match compiled {
      CompiledRegex::Fast(regex) => regex.captures(source).map(|capture| {
        capture
          .get(1)
          .or_else(|| capture.get(0))
          .map_or("", |hit| hit.as_str())
      }),
      CompiledRegex::Fancy(regex) => regex.captures(source)?.map(|capture| {
        capture
          .get(1)
          .or_else(|| capture.get(0))
          .map_or("", |hit| hit.as_str())
      }),
    };
    let Some(matched) = matched else {
      return Ok(Datum::Null);
    };
    Ok(Datum::Text(ctx.alloc_text(matched)))
  })
}

/// `regexp_replace`.
pub(crate) fn regexp_replace<'a>(
  value: Datum<'a>,
  pattern: Datum<'_>,
  replacement: Datum<'_>,
  flag: Option<Datum<'_>>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let pattern = as_text(pattern)?;
  let replacement = as_text(replacement)?;
  let flag = regex_flag(flag)?;
  let compile = compile_regex_flag(&flag);
  let template = if replacement.contains('\\') {
    Cow::Owned(pg_replace_template(replacement))
  } else {
    Cow::Borrowed(replacement)
  };
  let global = flag.contains('g');
  ctx.with_compiled_regex(pattern, compile.as_ref(), |compiled| {
    let replaced = match compiled {
      CompiledRegex::Fast(regex) => {
        if global {
          regex.replace_all(source, template.as_ref())
        } else {
          regex.replace(source, template.as_ref())
        }
      }
      CompiledRegex::Fancy(regex) => {
        if global {
          regex.replace_all(source, template.as_ref())
        } else {
          regex.replace(source, template.as_ref())
        }
      }
    };
    Ok(Datum::Text(ctx.alloc_text(replaced.as_ref())))
  })
}

/// `regexp_split_to_array` renders the pieces as a PostgreSQL array literal.
pub(crate) fn regexp_split_to_array<'a>(
  value: Datum<'a>,
  pattern: Datum<'_>,
  flag: Option<Datum<'_>>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let pattern = as_text(pattern)?;
  let flag = regex_flag(flag)?;
  let compile = compile_regex_flag(&flag);
  let mut out = String::from("{");
  let mut first = true;
  ctx.with_compiled_regex(pattern, compile.as_ref(), |compiled| match compiled {
    CompiledRegex::Fast(regex) => {
      for piece in regex.split(source) {
        if !first {
          out.push(',');
        }
        first = false;
        push_pg_array_elem(&mut out, piece);
      }
      Ok(())
    }
    CompiledRegex::Fancy(regex) => {
      for piece in regex.split(source) {
        let piece = piece?;
        if !first {
          out.push(',');
        }
        first = false;
        push_pg_array_elem(&mut out, piece);
      }
      Ok(())
    }
  })?;
  out.push('}');
  Ok(Datum::Text(ctx.alloc_text(&out)))
}

/// Appends one PostgreSQL text-array element, quoting delimiters, empty, or `"NULL"`.
fn push_pg_array_elem(out: &mut String, piece: &str) {
  let needs_quote = piece.is_empty()
    || piece.eq_ignore_ascii_case("null")
    || piece
      .bytes()
      .any(|b| b.is_ascii_whitespace() || matches!(b, b'{' | b'}' | b',' | b'"' | b'\\'));
  if !needs_quote {
    out.push_str(piece);
    return;
  }
  out.push('"');
  for ch in piece.chars() {
    if matches!(ch, '"' | '\\') {
      out.push('\\');
    }
    out.push(ch);
  }
  out.push('"');
}

/// PostgreSQL `format(fmt, variadic)`, supporting `%s`, `%I`, `%L` and `%%`.
pub(crate) fn format_text<'a>(arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let (format, val_li) = arg_li
    .split_first()
    .ok_or(Error::InvalidArgument("format needs a format string"))?;
  let raw = as_text(*format)?;
  let mut out = String::with_capacity(raw.len());
  let mut index = 0;
  let mut char_it = raw.chars();
  while let Some(ch) = char_it.next() {
    if ch != '%' {
      out.push(ch);
      continue;
    }
    let Some(spec) = char_it.next() else {
      out.push('%');
      break;
    };
    if spec == '%' {
      out.push('%');
      continue;
    }
    let Some(value) = val_li.get(index).copied() else {
      return Err(Error::InvalidArgument("format argument is missing"));
    };
    index += 1;
    let rendered = text::datum_to_text(value).unwrap_or_default();
    match spec {
      's' => out.push_str(&rendered),
      'I' => {
        out.push('"');
        out.push_str(&rendered.replace('"', "\"\""));
        out.push('"');
      }
      'L' => {
        out.push('\'');
        out.push_str(&rendered.replace('\'', "''"));
        out.push('\'');
      }
      _ => {
        out.push('%');
        out.push(spec);
      }
    }
  }
  Ok(Datum::Text(ctx.alloc_text(&out)))
}

/// Translates PostgreSQL `\N` replacement back-references to `$N`.
fn pg_replace_template(replacement: &str) -> String {
  let mut out = String::with_capacity(replacement.len());
  let mut char_it = replacement.chars();
  while let Some(ch) = char_it.next() {
    if ch != '\\' {
      out.push(ch);
      continue;
    }
    match char_it.next() {
      Some(digit @ '1'..='9') => {
        out.push('$');
        out.push(digit);
      }
      Some('\\') => out.push('\\'),
      Some(other) => {
        out.push('\\');
        out.push(other);
      }
      None => out.push('\\'),
    }
  }
  out
}

/// Validates and normalises regular expression flags.
fn regex_flag(flag: Option<Datum<'_>>) -> Result<String> {
  let Some(flag) = flag else {
    return Ok(String::new());
  };
  let raw = as_text(flag)?;
  let mut out = String::with_capacity(raw.len());
  for ch in raw.chars() {
    match ch {
      'i' | 'm' | 's' | 'x' | 'g' => out.push(ch),
      _ => {
        return Err(Error::InvalidArgument(
          "unsupported regular expression flag",
        ));
      }
    }
  }
  Ok(out)
}
