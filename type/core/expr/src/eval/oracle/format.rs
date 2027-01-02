//! Oracle conversion and formatting built-ins.
//!
//! Date/time templates cover the standard Oracle masks (`YYYY`, `MONTH`,
//! `HH24`, `FF3`, `TZH`, ...) and numeric templates cover the digit, sign,
//! grouping and currency directives (`9`, `0`, `D`, `G`, `S`, `MI`, `PR`,
//! `$`, `L`).

use core::str::FromStr;

use anydb_base::{Datum, MICRO_PER_DAY, SqlDecimal};
use itoa::Buffer as ItoaBuffer;
use jiff::{Timestamp, civil::Date, tz::TimeZone};

use super::{
  super::{
    EvalCtx,
    format_core::{
      self, CivilStamp, MONTH_ABBR, MONTH_FULL, NameCase, day_name, hour12, month_name,
    },
    op::{to_numeric, type_name},
  },
  datetime::{Stamp, shift_day, stamp_of},
  numfmt, req,
};
use crate::{
  error::{Error, InvalidTextData, Result, TypeMismatchData},
  func::FuncId,
  text,
};

/// Days from the Julian epoch to the Unix epoch (`1970-01-01`).
const JULIAN_EPOCH_DAY_OFFSET: i64 = 2_440_588;

/// Oracle `TO_CHAR`.
pub(super) fn to_char<'a>(arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let id = FuncId::OracleToChar;
  let value = req(id, arg_li, 0)?;
  let Some(format) = arg_li.get(1).copied().filter(|value| !value.is_null()) else {
    return Ok(Datum::Text(text::datum_to_text(value).map_or_else(
      || ctx.alloc_text_owned(String::new()),
      |text| ctx.alloc_text_owned(text),
    )));
  };
  let format = format
    .as_text()
    .ok_or(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "text",
      actual: type_name(format),
    })))?;
  let out: Result<String> = match value {
    Datum::Date(_) | Datum::Timestamp(_) => {
      let stamp = stamp_of(value)?;
      Ok(render_datetime(&stamp, format)?)
    }
    Datum::Int1(_)
    | Datum::Uint1(_)
    | Datum::Int2(_)
    | Datum::Uint2(_)
    | Datum::Int4(_)
    | Datum::Uint4(_)
    | Datum::Int8(_)
    | Datum::Uint8(_)
    | Datum::Int128(_)
    | Datum::Uint128(_)
    | Datum::Float4(_)
    | Datum::Float8(_)
    | Datum::Numeric(_) => numfmt::render_numeric(to_numeric(value)?.as_ref(), format),
    other => Ok(
      text::datum_to_text(other).ok_or(Error::TypeMismatch(Box::new(TypeMismatchData {
        expected: "formattable",
        actual: type_name(other),
      })))?,
    ),
  };
  Ok(Datum::Text(ctx.alloc_text_owned(out?)))
}

/// Oracle `TO_NUMBER`.
pub(super) fn to_number<'a>(arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let id = FuncId::OracleToNumber;
  let source = req(id, arg_li, 0)?
    .as_text()
    .ok_or(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "text",
      actual: type_name(req(id, arg_li, 0)?),
    })))?;
  let format = match arg_li.get(1).copied().filter(|value| !value.is_null()) {
    Some(value) => Some(value.as_text().ok_or(Error::TypeMismatch(Box::new(
      TypeMismatchData {
        expected: "text",
        actual: type_name(value),
      },
    )))?),
    None => None,
  };
  let cleaned = match format {
    Some(format) => numfmt::clean_number(source, format)?,
    None => source.trim().to_owned(),
  };
  let value = SqlDecimal::from_str(&cleaned).map_err(|_| {
    Error::InvalidText(Box::new(InvalidTextData {
      ty: "number",
      value: source.to_owned(),
    }))
  })?;
  Ok(Datum::Numeric(ctx.alloc_numeric(value)))
}

/// Renders one temporal value under an Oracle format mask.
fn render_datetime(stamp: &Stamp, format: &str) -> Result<String> {
  let date = stamp.date;
  let part = CivilStamp::from_date_tod(date, stamp.tod);
  let mut out = String::with_capacity(format.len() + 16);
  let mut index = 0usize;
  let mut fill = false;
  while index < format.len() {
    let rest = &format[index..];
    if starts_with_ci(rest, "FM") {
      fill = true;
      index += 2;
      continue;
    }
    if let Some(literal) = rest.strip_prefix('"')
      && let Some(end) = literal.find('"')
    {
      text::push_bounded(&mut out, &literal[..end])?;
      index += end + 2;
      continue;
    }
    let Some((field, next)) = dt_field(format, index) else {
      let ch = rest
        .chars()
        .next()
        .ok_or(Error::InvalidArgument("format"))?;
      let mut buf = [0_u8; 4];
      text::push_bounded(&mut out, ch.encode_utf8(&mut buf))?;
      index += ch.len_utf8();
      continue;
    };
    index = next;
    match field {
      DtField::Year4 => push_padded(&mut out, &part.year.to_string(), 4, '0')?,
      DtField::Year3 => push_padded(&mut out, &(part.year.rem_euclid(1000)).to_string(), 3, '0')?,
      DtField::Year2 | DtField::YearRr => {
        push_padded(&mut out, &(part.year.rem_euclid(100)).to_string(), 2, '0')?
      }
      DtField::Month2 => push_digits(&mut out, part.month, 2, fill)?,
      DtField::MonAbbr => push_name(&mut out, month_name(part.month, true), 3, fill)?,
      DtField::MonFull => push_name(&mut out, month_name(part.month, false), 9, fill)?,
      DtField::Day2 => push_digits(&mut out, part.day, 2, fill)?,
      DtField::DayOfYear => push_padded(&mut out, &part.day_of_year.to_string(), 3, '0')?,
      DtField::DayAbbr => push_name(&mut out, day_name(part.weekday, true), 3, fill)?,
      DtField::DayFull => push_name(&mut out, day_name(part.weekday, false), 9, fill)?,
      DtField::Hour24 => push_digits(&mut out, part.hour, 2, fill)?,
      DtField::Hour12 => push_digits(&mut out, hour12(part.hour), 2, fill)?,
      DtField::Minute => push_digits(&mut out, part.minute, 2, fill)?,
      DtField::Second => push_digits(&mut out, part.second, 2, fill)?,
      DtField::Fraction(digit_cnt) => {
        let frac = format!("{:06}", part.micro);
        let digit_cnt = usize::from(digit_cnt);
        if digit_cnt <= 6 {
          text::push_bounded(&mut out, &frac[..digit_cnt])?;
        } else {
          text::push_bounded(&mut out, &frac)?;
          for _ in 6..digit_cnt {
            out.push('0');
          }
        }
      }
      DtField::Meridiem(dots) => {
        let am = part.hour < 12;
        let value = if dots {
          if am { "A.M." } else { "P.M." }
        } else if am {
          "AM"
        } else {
          "PM"
        };
        text::push_bounded(&mut out, value)?;
      }
      DtField::TzHour | DtField::TzMin => out.push_str("00"),
      DtField::Quarter => push_digits(&mut out, part.quarter, 1, true)?,
      DtField::Week => push_digits(&mut out, part.week, 2, false)?,
      DtField::IsoWeek => push_digits(&mut out, part.iso_week, 2, false)?,
      DtField::Julian => {
        let day_cnt = date
          .to_zoned_datetime(TimeZone::UTC)?
          .timestamp()
          .as_microsecond()
          .div_euclid(MICRO_PER_DAY);
        text::push_bounded(&mut out, &(day_cnt + JULIAN_EPOCH_DAY_OFFSET).to_string())?;
      }
    }
    fill = false;
  }
  Ok(out)
}

/// Appends a zero-padded decimal.
fn push_padded(out: &mut String, value: &str, width: usize, pad: char) -> Result<()> {
  for _ in value.len()..width {
    out.push(pad);
  }
  text::push_bounded(out, value)
}

/// Appends a digit field, honouring `FM`.
fn push_digits(out: &mut String, value: u32, width: usize, fill: bool) -> Result<()> {
  let mut buf = ItoaBuffer::new();
  let rendered = buf.format(value);
  let pad = if fill {
    0
  } else {
    width.saturating_sub(rendered.len())
  };
  if out.len().saturating_add(pad).saturating_add(rendered.len()) > text::MAX_RESULT {
    return Err(Error::InvalidArgument("text result is too large"));
  }
  format_core::push_num(out, value, width, fill);
  Ok(())
}

/// Appends a day or month name, honouring `FM`.
fn push_name(out: &mut String, name: &str, width: usize, fill: bool) -> Result<()> {
  let pad = if fill {
    0
  } else {
    width.saturating_sub(name.len())
  };
  if out.len().saturating_add(pad).saturating_add(name.len()) > text::MAX_RESULT {
    return Err(Error::InvalidArgument("text result is too large"));
  }
  format_core::push_name(out, name, width, fill, NameCase::Upper);
  Ok(())
}

/// One temporal template field.
#[derive(Clone, Copy)]
enum DtField {
  Year4,
  Year3,
  Year2,
  YearRr,
  Month2,
  MonAbbr,
  MonFull,
  Day2,
  DayOfYear,
  DayAbbr,
  DayFull,
  Hour24,
  Hour12,
  Minute,
  Second,
  Fraction(u8),
  Meridiem(bool),
  TzHour,
  TzMin,
  Quarter,
  Week,
  IsoWeek,
  Julian,
}

/// Matches one temporal field at `index`.
fn dt_field(format: &str, index: usize) -> Option<(DtField, usize)> {
  let rest = &format[index..];
  for (needle, field) in [
    ("YYYY", DtField::Year4),
    ("MONTH", DtField::MonFull),
    ("DAY", DtField::DayFull),
    ("HH24", DtField::Hour24),
    ("HH12", DtField::Hour12),
    ("TZH", DtField::TzHour),
    ("TZM", DtField::TzMin),
    ("MON", DtField::MonAbbr),
    ("DDD", DtField::DayOfYear),
    ("DD", DtField::Day2),
    ("DY", DtField::DayAbbr),
    ("YYY", DtField::Year3),
    ("YY", DtField::Year2),
    ("RR", DtField::YearRr),
    ("MM", DtField::Month2),
    ("MI", DtField::Minute),
    ("SS", DtField::Second),
    ("HH", DtField::Hour12),
    ("WW", DtField::Week),
    ("IW", DtField::IsoWeek),
    ("Q", DtField::Quarter),
    ("J", DtField::Julian),
  ] {
    if starts_with_ci(rest, needle) {
      return Some((field, index + needle.len()));
    }
  }
  if let Some(after) = strip_ci(rest, "FF") {
    match after.as_bytes().first() {
      Some(byte) if (b'1'..=b'9').contains(byte) => {
        return Some((DtField::Fraction(byte - b'0'), index + 3));
      }
      _ => return Some((DtField::Fraction(6), index + 2)),
    }
  }
  if starts_with_ci(rest, "A.M.") {
    return Some((DtField::Meridiem(true), index + 4));
  }
  if starts_with_ci(rest, "P.M.") {
    return Some((DtField::Meridiem(true), index + 4));
  }
  if starts_with_ci(rest, "AM") {
    return Some((DtField::Meridiem(false), index + 2));
  }
  if starts_with_ci(rest, "PM") {
    return Some((DtField::Meridiem(false), index + 2));
  }
  None
}

/// Case-insensitive prefix test.
fn starts_with_ci(text: &str, prefix: &str) -> bool {
  text
    .get(..prefix.len())
    .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
}

/// Strips a case-insensitive prefix.
fn strip_ci<'a>(text: &'a str, prefix: &str) -> Option<&'a str> {
  starts_with_ci(text, prefix).then(|| &text[prefix.len()..])
}

/// Parses a temporal value under an Oracle format mask.
pub(super) fn parse_datetime(source: &str, format: &str, ctx: &EvalCtx<'_>) -> Result<Timestamp> {
  let mut state = ParseState::default();
  let mut index = 0usize;
  let mut cursor = Cursor::new(source);
  while index < format.len() {
    let rest = &format[index..];
    if starts_with_ci(rest, "FM") {
      index += 2;
      continue;
    }
    if let Some(literal) = rest.strip_prefix('"')
      && let Some(end) = literal.find('"')
    {
      cursor.expect_literal(&literal[..end])?;
      index += end + 2;
      continue;
    }
    let Some((field, next)) = dt_field(format, index) else {
      let ch = rest
        .chars()
        .next()
        .ok_or(Error::InvalidArgument("format"))?;
      cursor.expect_char(ch)?;
      index += ch.len_utf8();
      continue;
    };
    index = next;
    match field {
      DtField::Year4 => state.year = Some(ParsedYear::Exact(cursor.read_i16(4)?)),
      DtField::Year3 => state.year = Some(ParsedYear::Exact(cursor.read_i16(3)?)),
      DtField::Year2 => {
        // `YY` resolves inside the statement clock's century.
        let raw = cursor.read_i16(2)?;
        state.year = Some(ParsedYear::Century(raw));
      }
      DtField::YearRr => {
        // `RR` resolves relative to the statement clock's two-digit year.
        let raw = cursor.read_i16(2)?;
        state.year = Some(ParsedYear::Rr(raw));
      }
      DtField::Month2 => state.month = Some(cursor.read_i8(2)?),
      DtField::MonAbbr => state.month = Some(cursor.read_month(true)?),
      DtField::MonFull => state.month = Some(cursor.read_month(false)?),
      DtField::Day2 => state.day = Some(cursor.read_i8(2)?),
      DtField::DayOfYear => state.doy = Some(cursor.read_i16(3)?),
      DtField::DayAbbr | DtField::DayFull => {
        cursor.read_alpha();
      }
      DtField::Hour24 => state.hour = Some(cursor.read_hour(false)?),
      DtField::Hour12 => state.hour = Some(cursor.read_hour(true)?),
      DtField::Minute => state.minute = Some(cursor.read_range(2, 59)?),
      DtField::Second => state.second = Some(cursor.read_range(2, 59)?),
      DtField::Fraction(digit_max) => state.micro = Some(cursor.read_fraction(digit_max)?),
      DtField::Meridiem(_) => state.pm = Some(cursor.read_meridiem()?),
      DtField::TzHour => {
        let (negative, hour) = cursor.read_tz_hour()?;
        state.tz_negative = negative;
        state.tz_hour = Some(hour);
      }
      DtField::TzMin => state.tz_min = Some(cursor.read_tz_min()?),
      DtField::Quarter => cursor.skip_bounds(1, 1, 4)?,
      DtField::Week | DtField::IsoWeek => cursor.skip_bounds(2, 1, 53)?,
      DtField::Julian => cursor.skip_bounds(7, 1, 5_373_484)?,
    }
  }
  cursor.skip_ws();
  if cursor.pos < cursor.source.len() {
    return Err(cursor.invalid());
  }
  // A 12-hour clock reading paired with `AM`/`PM` only accepts `1..=12`.
  if state.pm.is_some() && state.hour.is_some_and(|hour| !(1..=12).contains(&hour)) {
    return Err(Error::InvalidText(Box::new(InvalidTextData {
      ty: "date",
      value: source.to_owned(),
    })));
  }
  state.build(source, ctx)
}

/// Strategy for resolving a parsed year once the statement clock is known.
#[derive(Clone, Copy)]
enum ParsedYear {
  Exact(i16),
  Century(i16),
  Rr(i16),
}

/// One partially parsed temporal value.
#[derive(Default)]
struct ParseState {
  year: Option<ParsedYear>,
  month: Option<i8>,
  day: Option<i8>,
  doy: Option<i16>,
  hour: Option<i8>,
  minute: Option<i8>,
  second: Option<i8>,
  micro: Option<i32>,
  pm: Option<bool>,
  tz_negative: bool,
  tz_hour: Option<i32>,
  tz_min: Option<i32>,
}

impl ParseState {
  /// Builds the timestamp, defaulting missing fields to the statement day.
  fn build(self, source: &str, ctx: &EvalCtx<'_>) -> Result<Timestamp> {
    let today = Timestamp::from_microsecond(ctx.now_micro())?
      .to_zoned_datetime(TimeZone::UTC)
      .date();
    let cur_year = today.year();
    let year = match self.year {
      Some(ParsedYear::Exact(year)) => year,
      Some(ParsedYear::Century(raw)) => (cur_year - cur_year.rem_euclid(100)) + raw,
      Some(ParsedYear::Rr(raw)) => {
        let cur_two = cur_year.rem_euclid(100);
        let cur_century = cur_year - cur_two;
        match (cur_two < 50, raw < 50) {
          (true, true) | (false, false) => cur_century + raw,
          (true, false) => cur_century - 100 + raw,
          (false, true) => cur_century + 100 + raw,
        }
      }
      None => cur_year,
    };
    if let Some(doy) = self.doy {
      let y = i32::from(year);
      let is_leap = y.rem_euclid(4) == 0 && (y.rem_euclid(100) != 0 || y.rem_euclid(400) == 0);
      let max_doy = if is_leap { 366 } else { 365 };
      if !(1..=max_doy).contains(&doy) {
        return Err(Error::InvalidText(Box::new(InvalidTextData {
          ty: "date",
          value: source.to_owned(),
        })));
      }
      if self.day.is_none() {
        let start = Date::new(year, 1, 1)?;
        let date = shift_day(start, i64::from(doy) - 1)?;
        return self.finish(date);
      }
    }
    let month = self.month.unwrap_or(today.month());
    let day = self.day.unwrap_or(1);
    let date = Date::new(year, month, day)?;
    self.finish(date)
  }

  /// Combines the calendar date with the parsed time.
  fn finish(self, date: Date) -> Result<Timestamp> {
    let mut hour = i32::from(self.hour.unwrap_or(0));
    if let Some(pm) = self.pm {
      if pm && hour < 12 {
        hour += 12;
      } else if !pm && hour == 12 {
        hour = 0;
      }
    }
    let tod = i64::from(hour) * 3_600_000_000
      + i64::from(self.minute.unwrap_or(0)) * 60_000_000
      + i64::from(self.second.unwrap_or(0)) * 1_000_000
      + i64::from(self.micro.unwrap_or(0));
    let midnight = date
      .to_zoned_datetime(TimeZone::UTC)?
      .timestamp()
      .as_microsecond();
    // The offset converts the parsed wall-clock reading to UTC; `tz_negative`
    // handles `-00:30` where `tz_hour` is `0`.
    let sign = if self.tz_negative { -1_i64 } else { 1_i64 };
    let offset_micro = sign
      * (i64::from(self.tz_hour.unwrap_or(0)) * 60 + i64::from(self.tz_min.unwrap_or(0)))
        .checked_mul(60_000_000)
        .ok_or(Error::NumericOutOfRange("timestamp"))?;
    let micro = midnight
      .checked_add(tod)
      .and_then(|value| value.checked_sub(offset_micro))
      .ok_or(Error::NumericOutOfRange("timestamp"))?;
    Ok(Timestamp::from_microsecond(micro)?)
  }
}

/// Byte cursor over one temporal input string.
struct Cursor<'a> {
  source: &'a str,
  pos: usize,
}

impl<'a> Cursor<'a> {
  const fn new(source: &'a str) -> Self {
    Self { source, pos: 0 }
  }

  /// Skips leading whitespace.
  fn skip_ws(&mut self) {
    while let Some(ch) = self.source[self.pos..].chars().next() {
      if !ch.is_whitespace() {
        break;
      }
      self.pos += ch.len_utf8();
    }
  }

  /// Consumes one literal character, allowing flexible whitespace.
  fn expect_char(&mut self, expected: char) -> Result<()> {
    if expected.is_whitespace() {
      self.skip_ws();
      return Ok(());
    }
    self.skip_ws();
    let Some(ch) = self.source[self.pos..].chars().next() else {
      return Err(Error::InvalidText(Box::new(InvalidTextData {
        ty: "date",
        value: self.source.to_owned(),
      })));
    };
    if ch != expected {
      return Err(Error::InvalidText(Box::new(InvalidTextData {
        ty: "date",
        value: self.source.to_owned(),
      })));
    }
    self.pos += ch.len_utf8();
    Ok(())
  }

  /// Consumes one literal run.
  fn expect_literal(&mut self, literal: &str) -> Result<()> {
    for ch in literal.chars() {
      self.expect_char(ch)?;
    }
    Ok(())
  }

  /// Reads up to `max` decimal digits.
  fn read_digits(&mut self, max: usize) -> Option<&'a str> {
    self.skip_ws();
    let start = self.pos;
    while let Some(byte) = self.source.as_bytes().get(self.pos) {
      if !byte.is_ascii_digit() || self.pos - start >= max {
        break;
      }
      self.pos += 1;
    }
    (self.pos > start).then(|| &self.source[start..self.pos])
  }

  /// Reads one required integer field.
  fn read_i16(&mut self, max: usize) -> Result<i16> {
    let raw = self
      .read_digits(max)
      .ok_or(Error::InvalidText(Box::new(InvalidTextData {
        ty: "date",
        value: self.source.to_owned(),
      })))?;
    raw.parse().map_err(|_| {
      Error::InvalidText(Box::new(InvalidTextData {
        ty: "date",
        value: self.source.to_owned(),
      }))
    })
  }

  /// Reads one required small integer field.
  fn read_i8(&mut self, max: usize) -> Result<i8> {
    let raw = self.read_digits(max).ok_or_else(|| self.invalid())?;
    raw.parse().map_err(|_| self.invalid())
  }

  /// Builds the error used for every malformed temporal input.
  fn invalid(&self) -> Error {
    Error::InvalidText(Box::new(InvalidTextData {
      ty: "date",
      value: self.source.to_owned(),
    }))
  }

  /// Reads one bounded two-digit field.
  fn read_range(&mut self, max: usize, upper: i8) -> Result<i8> {
    let value = self.read_i8(max)?;
    if value < 0 || value > upper {
      return Err(self.invalid());
    }
    Ok(value)
  }

  /// Reads one integer field within `[lower, upper]` and validates its range.
  fn skip_bounds(&mut self, max: usize, lower: i32, upper: i32) -> Result<()> {
    let raw = self.read_digits(max).ok_or_else(|| self.invalid())?;
    let value: i32 = raw.parse().map_err(|_| self.invalid())?;
    if !(lower..=upper).contains(&value) {
      return Err(self.invalid());
    }
    Ok(())
  }

  /// Reads one hour, enforcing `0..=23` or `1..=12` for a 12-hour clock.
  fn read_hour(&mut self, hour12: bool) -> Result<i8> {
    let value = self.read_i8(2)?;
    if hour12 {
      if !(1..=12).contains(&value) {
        return Err(self.invalid());
      }
    } else if !(0..24).contains(&value) {
      return Err(self.invalid());
    }
    Ok(value)
  }

  /// Reads a run of ASCII letters.
  fn read_alpha(&mut self) -> &'a str {
    self.skip_ws();
    let start = self.pos;
    while let Some(byte) = self.source.as_bytes().get(self.pos) {
      if !byte.is_ascii_alphabetic() {
        break;
      }
      self.pos += 1;
    }
    &self.source[start..self.pos]
  }

  /// Reads a month name or abbreviation.
  fn read_month(&mut self, abbr: bool) -> Result<i8> {
    self.skip_ws();
    let start = self.pos;
    let raw = if abbr {
      let mut char_cnt = 0usize;
      while char_cnt < 3 {
        if let Some(byte) = self.source.as_bytes().get(self.pos)
          && byte.is_ascii_alphabetic()
        {
          self.pos += 1;
          char_cnt += 1;
          continue;
        }
        break;
      }
      &self.source[start..self.pos]
    } else {
      self.read_alpha()
    };
    let table: &[&str] = if abbr { &MONTH_ABBR } else { &MONTH_FULL };
    for (index, name) in table.iter().enumerate() {
      if name.len() >= raw.len() && name[..raw.len()].eq_ignore_ascii_case(raw) && !raw.is_empty() {
        return i8::try_from(index + 1).map_err(|_| {
          Error::InvalidText(Box::new(InvalidTextData {
            ty: "date",
            value: self.source.to_owned(),
          }))
        });
      }
    }
    Err(Error::InvalidText(Box::new(InvalidTextData {
      ty: "date",
      value: self.source.to_owned(),
    })))
  }

  /// Reads fractional seconds as microseconds.
  ///
  /// `FF7`..`FF9` parse up to nine input digits but keep only the six that fit
  /// a microsecond, so the result is always `0..=999_999`.
  fn read_fraction(&mut self, digit_max: u8) -> Result<i32> {
    let max_digits = if digit_max >= 7 {
      9
    } else {
      usize::from(digit_max.max(1))
    };
    let raw = self.read_digits(max_digits).ok_or_else(|| self.invalid())?;
    let take = raw.len().min(6);
    let head = raw.get(..take).ok_or_else(|| self.invalid())?;
    let mut value = head.parse::<i32>().map_err(|_| self.invalid())?;
    for _ in take..6 {
      value *= 10;
    }
    Ok(value)
  }

  /// Reads `AM` or `PM`.
  fn read_meridiem(&mut self) -> Result<bool> {
    let raw = self.read_alpha();
    if raw.eq_ignore_ascii_case("AM") {
      Ok(false)
    } else if raw.eq_ignore_ascii_case("PM") {
      Ok(true)
    } else {
      Err(Error::InvalidText(Box::new(InvalidTextData {
        ty: "date",
        value: self.source.to_owned(),
      })))
    }
  }

  /// Reads a signed two-digit time-zone hour alongside its explicit sign.
  ///
  /// `TZH` and `TZM` are parsed separately so a `TZH:TZM` mask consumes the
  /// literal colon instead of letting `TZH` swallow the minutes.
  fn read_tz_hour(&mut self) -> Result<(bool, i32)> {
    self.skip_ws();
    let negative = match self.source.as_bytes().get(self.pos) {
      Some(b'+') => {
        self.pos += 1;
        false
      }
      Some(b'-') => {
        self.pos += 1;
        true
      }
      _ => false,
    };
    let hour = i32::from(self.read_range(2, 23)?);
    Ok((negative, hour))
  }

  /// Reads the two-digit time-zone minutes that follow `TZH`.
  fn read_tz_min(&mut self) -> Result<i32> {
    Ok(i32::from(self.read_range(2, 59)?))
  }
}
