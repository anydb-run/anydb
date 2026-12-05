//! One slice of the text, regular-expression and formatting built-ins.

use anydb_base::{Datum, PgNumeric};
use itoa::Buffer as ItoaBuffer;
use jiff::{Timestamp, tz::TimeZone};

use super::super::{
  EvalCtx,
  ops::{to_numeric, type_name},
};
use crate::{
  error::{Error, Result},
  text::datum_to_text,
};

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
  let text = match format {
    None => datum_to_text(value).ok_or(Error::TypeMismatch {
      expected: "formattable",
      actual: type_name(value),
    })?,
    Some(fmt) => {
      let fmt = fmt.as_text().ok_or(Error::TypeMismatch {
        expected: "text",
        actual: type_name(fmt),
      })?;
      format_value(value, fmt)?
    }
  };
  Ok(Datum::Text(ctx.alloc_text(&text)))
}

/// Formats one value with a template, falling back to plain text for types
/// without a PostgreSQL formatting template.
pub(crate) fn format_value(value: Datum<'_>, fmt: &str) -> Result<String> {
  match value {
    Datum::Timestamp(stamp) => Ok(render_temporal(&stamp_parts(stamp), fmt)),
    Datum::Date(days) => Ok(render_temporal(&stamp_parts(date_stamp(days)?), fmt)),
    Datum::Time(micro) => Ok(render_temporal(&time_parts(micro, 0), fmt)),
    Datum::TimeTz(micro, offset) => Ok(render_temporal(&time_parts(micro, offset), fmt)),
    other if is_numeric(other) => Ok(render_numeric_value(&to_numeric(other)?, fmt)),
    other => datum_to_text(other).ok_or(Error::TypeMismatch {
      expected: "formattable",
      actual: type_name(other),
    }),
  }
}

/// Microseconds in one day.
pub(crate) const MICROS_PER_DAY: i64 = 86_400_000_000;

/// Converts an epoch day into a UTC midnight timestamp.
pub(crate) fn date_stamp(days: i32) -> Result<Timestamp> {
  let micros = i64::from(days)
    .checked_mul(MICROS_PER_DAY)
    .ok_or(Error::NumericOutOfRange("date"))?;
  Timestamp::from_microsecond(micros).map_err(|_| Error::NumericOutOfRange("date"))
}

/// Calendar and time fields used by temporal templates.
pub(crate) struct StampPart {
  year: i32,
  month: u32,
  day: u32,
  hour: u32,
  minute: u32,
  second: u32,
  nano: u32,
  weekday: u32,
  day_of_year: u32,
  week: u32,
  iso_week: u32,
  offset_sec: i32,
}

/// Splits one UTC timestamp into template fields.
pub(crate) fn stamp_parts(stamp: Timestamp) -> StampPart {
  let zoned = stamp.to_zoned_datetime(TimeZone::UTC);
  let iso_day = zoned.weekday() as i16;
  let day_of_year = u32::try_from(zoned.day_of_year()).unwrap_or(0);
  StampPart {
    year: i32::from(zoned.year()),
    month: u32::try_from(zoned.month()).unwrap_or(0),
    day: u32::try_from(zoned.day()).unwrap_or(0),
    hour: u32::try_from(zoned.hour()).unwrap_or(0),
    minute: u32::try_from(zoned.minute()).unwrap_or(0),
    second: u32::try_from(zoned.second()).unwrap_or(0),
    nano: u32::try_from(zoned.subsec_nanosecond()).unwrap_or(0),
    weekday: u32::try_from(iso_day % 7 + 1).unwrap_or(0),
    day_of_year,
    week: day_of_year.saturating_sub(1) / 7 + 1,
    iso_week: u32::try_from(zoned.iso_week_date().week()).unwrap_or(0),
    offset_sec: 0,
  }
}

/// Splits one time-of-day value into template fields.
pub(crate) fn time_parts(micros: i64, offset_sec: i32) -> StampPart {
  let tod = micros.rem_euclid(MICROS_PER_DAY);
  StampPart {
    year: 1970,
    month: 1,
    day: 1,
    hour: u32::try_from(tod / 3_600_000_000).unwrap_or(0),
    minute: u32::try_from(tod / 60_000_000 % 60).unwrap_or(0),
    second: u32::try_from(tod / 1_000_000 % 60).unwrap_or(0),
    nano: u32::try_from(tod % 1_000_000 * 1_000).unwrap_or(0),
    weekday: 5,
    day_of_year: 1,
    week: 1,
    iso_week: 1,
    offset_sec,
  }
}

pub(crate) const MONTH_FULL: [&str; 12] = [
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

pub(crate) const MONTH_ABBR: [&str; 12] = [
  "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

pub(crate) const DAY_FULL: [&str; 7] = [
  "Sunday",
  "Monday",
  "Tuesday",
  "Wednesday",
  "Thursday",
  "Friday",
  "Saturday",
];

pub(crate) const DAY_ABBR: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];

/// Renders one temporal template.
pub(crate) fn render_temporal(parts: &StampPart, fmt: &str) -> String {
  let mut out = String::with_capacity(fmt.len() + 8);
  let mut rest = fmt;
  let mut fill = false;
  let mut last_num: Option<i64> = None;
  while !rest.is_empty() {
    // `FM` applies to the next template field only.
    let fill_now = fill;
    fill = false;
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
      push_num(&mut out, parts.hour, 2, fill_now);
      last_num = Some(i64::from(parts.hour));
      rest = after;
      continue;
    }
    if let Some(after) = rest
      .strip_prefix("HH12")
      .or_else(|| rest.strip_prefix("HH"))
    {
      let hour = hour12(parts.hour);
      push_num(&mut out, hour, 2, fill_now);
      last_num = Some(i64::from(hour));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("YYYY") {
      push_num(
        &mut out,
        u32::try_from(parts.year).unwrap_or(0),
        4,
        fill_now,
      );
      last_num = Some(i64::from(parts.year));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("YYY") {
      let year = u32::try_from(parts.year.rem_euclid(1000)).unwrap_or(0);
      push_num(&mut out, year, 3, fill_now);
      last_num = Some(i64::from(year));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("YY") {
      let year = u32::try_from(parts.year.rem_euclid(100)).unwrap_or(0);
      push_num(&mut out, year, 2, fill_now);
      last_num = Some(i64::from(year));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix('Y') {
      let year = u32::try_from(parts.year.rem_euclid(10)).unwrap_or(0);
      push_num(&mut out, year, 1, fill_now);
      last_num = Some(i64::from(year));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("MM") {
      push_num(&mut out, parts.month, 2, fill_now);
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
      push_num(&mut out, parts.day_of_year, 3, fill_now);
      last_num = Some(i64::from(parts.day_of_year));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("DD") {
      push_num(&mut out, parts.day, 2, fill_now);
      last_num = Some(i64::from(parts.day));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("MI") {
      push_num(&mut out, parts.minute, 2, fill_now);
      last_num = Some(i64::from(parts.minute));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("SS") {
      push_num(&mut out, parts.second, 2, fill_now);
      last_num = Some(i64::from(parts.second));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("MS") {
      push_num(&mut out, parts.nano / 1_000_000, 3, fill_now);
      last_num = Some(i64::from(parts.nano / 1_000_000));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("US") {
      push_num(&mut out, parts.nano / 1_000, 6, fill_now);
      last_num = Some(i64::from(parts.nano / 1_000));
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
      push_num(&mut out, parts.month.saturating_sub(1) / 3 + 1, 1, fill_now);
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("WW") {
      push_num(&mut out, parts.week, 2, fill_now);
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("IW") {
      push_num(&mut out, parts.iso_week, 2, fill_now);
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix('D') {
      push_num(&mut out, parts.weekday, 1, fill_now);
      last_num = Some(i64::from(parts.weekday));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("TH") {
      if let Some(value) = last_num {
        out.push_str(ordinal_suffix(value, true));
      }
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("th") {
      if let Some(value) = last_num {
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

/// Appends one zero-padded number.
pub(crate) fn push_num(out: &mut String, value: u32, width: usize, fill: bool) {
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
pub(crate) enum NameCase {
  Upper,
  Title,
  Lower,
}

/// Returns the requested month name form.
pub(crate) fn month_name(month: u32, abbr: usize) -> &'static str {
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
pub(crate) fn day_name(weekday: u32, abbr: usize) -> &'static str {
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
pub(crate) fn push_name(out: &mut String, name: &str, width: usize, fill: bool, case: NameCase) {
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

/// Formats one UTC offset for `TZ`/`OF` without a formatting allocation.
pub(crate) fn zone_text(offset_sec: i32) -> String {
  let mut out = String::with_capacity(6);
  out.push(if offset_sec < 0 { '-' } else { '+' });
  let abs = offset_sec.unsigned_abs();
  push_two_digit(&mut out, abs / 3600);
  out.push(':');
  push_two_digit(&mut out, abs % 3600 / 60);
  out
}

/// Appends one two-digit decimal component.
pub(crate) fn push_two_digit(out: &mut String, value: u32) {
  let mut buf = ItoaBuffer::new();
  let digits = buf.format(value);
  if digits.len() < 2 {
    out.push('0');
  }
  out.push_str(digits);
}

/// Appends the English ordinal suffix of one value.
pub(crate) fn ordinal_suffix(value: i64, upper: bool) -> &'static str {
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
pub(crate) enum NumToken {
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
pub(crate) enum SignMode {
  S,
  Mi,
  Pl,
  Sg,
  Pr,
}

/// Parses a numeric template into tokens.
pub(crate) fn num_token_li(fmt: &str) -> Vec<NumToken> {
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
pub(crate) fn render_numeric_value(value: &PgNumeric, fmt: &str) -> String {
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
  let mut pre_slot_cnt = 0usize;
  let mut post_slot_cnt = 0usize;
  let mut after_decimal = false;
  let mut first_digit = None;
  let mut first_sign = None;
  for (index, token) in token_li.iter().enumerate() {
    match token {
      NumToken::Digit(_) => {
        first_digit.get_or_insert(index);
        if after_decimal {
          post_slot_cnt += 1;
        } else {
          pre_slot_cnt += 1;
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
  let scale = i64::try_from(post_slot_cnt).unwrap_or(i64::MAX);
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
  if int_norm != "0" && int_norm.len() > pre_slot_cnt {
    return overflow_text(pre_slot_cnt, post_slot_cnt);
  }
  let mut frac = String::with_capacity(post_slot_cnt.max(frac_raw.len()));
  frac.push_str(frac_raw);
  while frac.len() < post_slot_cnt {
    frac.push('0');
  }
  frac.truncate(post_slot_cnt);

  let decimal_pos = token_li
    .iter()
    .position(|token| *token == NumToken::Decimal);
  // PostgreSQL suppresses the integer zero of a fractional value unless the
  // template forces it with a `0` placeholder (`to_char(0.5, '9.9')` -> '  .5').
  let has_int_zero_slot = token_li
    .iter()
    .take(decimal_pos.unwrap_or(token_li.len()))
    .any(|token| *token == NumToken::Digit(b'0'));
  let suppress_int_zero = post_slot_cnt > 0 && int_norm == "0" && !has_int_zero_slot;
  // Indexes are digit slots after the decimal point, not token positions.
  let mut post_zero_last = None;
  if let Some(start) = decimal_pos {
    let mut slot = 0_usize;
    for token in &token_li[start + 1..] {
      match token {
        NumToken::Digit(b'0') => {
          post_zero_last = Some(slot);
          slot += 1;
        }
        NumToken::Digit(_) => slot += 1,
        NumToken::Decimal => break,
        _ => {}
      }
    }
  }
  let post_end = if fill {
    let nonzero = frac
      .bytes()
      .rposition(|byte| byte != b'0')
      .map_or(0, |i| i + 1);
    let zero_slots = post_zero_last.map_or(0, |i| i + 1);
    nonzero.max(zero_slots)
  } else {
    post_slot_cnt
  };

  let lead = pre_slot_cnt.saturating_sub(int_norm.len());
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
        if post_slot_cnt > 0 {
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
pub(crate) fn write_sign(
  out: &mut String,
  mode: Option<SignMode>,
  prefix: bool,
  negative: bool,
  fill: bool,
) {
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
pub(crate) fn write_leading_sign(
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
pub(crate) fn int_value(digit_text: &str) -> i64 {
  digit_text.parse().unwrap_or(0)
}

/// Builds the overflow rendering of one numeric template.
pub(crate) fn overflow_text(pre_slot_cnt: usize, post_slot_cnt: usize) -> String {
  let mut out = String::with_capacity(pre_slot_cnt + post_slot_cnt + 1);
  for _ in 0..pre_slot_cnt {
    out.push('#');
  }
  if post_slot_cnt > 0 {
    out.push('.');
    for _ in 0..post_slot_cnt {
      out.push('#');
    }
  }
  out
}

/// Converts normalized integer digits into a Roman numeral.
pub(crate) fn roman_numeral(digit_text: &str, upper: bool) -> String {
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
  let Ok(mut value) = digit_text.parse::<i32>() else {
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

/// Whether a datum feeds the numeric template formatter.
pub(crate) const fn is_numeric(value: Datum<'_>) -> bool {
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

/// 12-hour clock value, where midnight and noon map to 12.
pub(crate) const fn hour12(hour: u32) -> u32 {
  if hour % 12 == 0 { 12 } else { hour % 12 }
}
