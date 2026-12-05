//! Temporal `to_char` templates.

use itoa::Buffer as ItoaBuffer;
use jiff::{Timestamp, tz::TimeZone};

use crate::error::{Error, Result};

/// Microseconds in one day.
pub(crate) const MICROS_PER_DAY: i64 = 86_400_000_000;

/// Converts an epoch day into a UTC midnight timestamp.
pub(crate) fn date_stamp(day_cnt: i32) -> Result<Timestamp> {
  let micro_us = i64::from(day_cnt)
    .checked_mul(MICROS_PER_DAY)
    .ok_or(Error::NumericOutOfRange("date"))?;
  Timestamp::from_microsecond(micro_us).map_err(|_| Error::NumericOutOfRange("date"))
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
pub(crate) fn stamp_part(stamp: Timestamp) -> StampPart {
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
pub(crate) fn time_part(micro_us: i64, offset_sec: i32) -> StampPart {
  let tod = micro_us.rem_euclid(MICROS_PER_DAY);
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
pub(crate) fn render_temporal(part: &StampPart, fmt: &str) -> String {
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
      push_num(&mut out, part.hour, 2, fill_now);
      last_num = Some(i64::from(part.hour));
      rest = after;
      continue;
    }
    if let Some(after) = rest
      .strip_prefix("HH12")
      .or_else(|| rest.strip_prefix("HH"))
    {
      let hour = hour12(part.hour);
      push_num(&mut out, hour, 2, fill_now);
      last_num = Some(i64::from(hour));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("YYYY") {
      push_num(&mut out, u32::try_from(part.year).unwrap_or(0), 4, fill_now);
      last_num = Some(i64::from(part.year));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("YYY") {
      let year = u32::try_from(part.year.rem_euclid(1000)).unwrap_or(0);
      push_num(&mut out, year, 3, fill_now);
      last_num = Some(i64::from(year));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("YY") {
      let year = u32::try_from(part.year.rem_euclid(100)).unwrap_or(0);
      push_num(&mut out, year, 2, fill_now);
      last_num = Some(i64::from(year));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix('Y') {
      let year = u32::try_from(part.year.rem_euclid(10)).unwrap_or(0);
      push_num(&mut out, year, 1, fill_now);
      last_num = Some(i64::from(year));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("MM") {
      push_num(&mut out, part.month, 2, fill_now);
      last_num = Some(i64::from(part.month));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("MONTH") {
      push_name(
        &mut out,
        month_name(part.month, 0),
        9,
        fill_now,
        NameCase::Upper,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("Month") {
      push_name(
        &mut out,
        month_name(part.month, 0),
        9,
        fill_now,
        NameCase::Title,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("month") {
      push_name(
        &mut out,
        month_name(part.month, 0),
        9,
        fill_now,
        NameCase::Lower,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("MON") {
      push_name(
        &mut out,
        month_name(part.month, 1),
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
        month_name(part.month, 1),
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
        month_name(part.month, 1),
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
        day_name(part.weekday, 0),
        9,
        fill_now,
        NameCase::Upper,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("Day") {
      push_name(
        &mut out,
        day_name(part.weekday, 0),
        9,
        fill_now,
        NameCase::Title,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("day") {
      push_name(
        &mut out,
        day_name(part.weekday, 0),
        9,
        fill_now,
        NameCase::Lower,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("DY") {
      push_name(
        &mut out,
        day_name(part.weekday, 1),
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
        day_name(part.weekday, 1),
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
        day_name(part.weekday, 1),
        0,
        true,
        NameCase::Lower,
      );
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("DDD") {
      push_num(&mut out, part.day_of_year, 3, fill_now);
      last_num = Some(i64::from(part.day_of_year));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("DD") {
      push_num(&mut out, part.day, 2, fill_now);
      last_num = Some(i64::from(part.day));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("MI") {
      push_num(&mut out, part.minute, 2, fill_now);
      last_num = Some(i64::from(part.minute));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("SS") {
      push_num(&mut out, part.second, 2, fill_now);
      last_num = Some(i64::from(part.second));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("MS") {
      push_num(&mut out, part.nano / 1_000_000, 3, fill_now);
      last_num = Some(i64::from(part.nano / 1_000_000));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("US") {
      push_num(&mut out, part.nano / 1_000, 6, fill_now);
      last_num = Some(i64::from(part.nano / 1_000));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("A.M.") {
      out.push_str(if part.hour < 12 { "A.M." } else { "P.M." });
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("P.M.") {
      out.push_str(if part.hour < 12 { "A.M." } else { "P.M." });
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("a.m.") {
      out.push_str(if part.hour < 12 { "a.m." } else { "p.m." });
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("p.m.") {
      out.push_str(if part.hour < 12 { "a.m." } else { "p.m." });
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("AM") {
      out.push_str(if part.hour < 12 { "AM" } else { "PM" });
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("PM") {
      out.push_str(if part.hour < 12 { "AM" } else { "PM" });
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("am") {
      out.push_str(if part.hour < 12 { "am" } else { "pm" });
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("pm") {
      out.push_str(if part.hour < 12 { "am" } else { "pm" });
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
      out.push_str(&zone_text(part.offset_sec));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix('Q') {
      push_num(&mut out, part.month.saturating_sub(1) / 3 + 1, 1, fill_now);
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("WW") {
      push_num(&mut out, part.week, 2, fill_now);
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("IW") {
      push_num(&mut out, part.iso_week, 2, fill_now);
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix('D') {
      push_num(&mut out, part.weekday, 1, fill_now);
      last_num = Some(i64::from(part.weekday));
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
  let digit_text = buf.format(value);
  if !fill {
    for _ in digit_text.len()..width {
      out.push('0');
    }
  }
  out.push_str(digit_text);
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
  let digit_text = buf.format(value);
  if digit_text.len() < 2 {
    out.push('0');
  }
  out.push_str(digit_text);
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

/// 12-hour clock value, where midnight and noon map to 12.
pub(crate) const fn hour12(hour: u32) -> u32 {
  if hour % 12 == 0 { 12 } else { hour % 12 }
}
