//! Temporal `to_char` templates.

use anydb_base::MICRO_PER_DAY;
use jiff::Timestamp;

use crate::{
  error::{Error, Result},
  eval::{
    format_core::{
      CivilStamp, NameCase, day_name, hour12, month_name, ordinal_suffix, push_name, push_num,
    },
    push_two_digit,
  },
};

/// Converts an epoch day into a UTC midnight timestamp.
pub(crate) fn date_stamp(day_cnt: i32) -> Result<Timestamp> {
  let micro_us = i64::from(day_cnt)
    .checked_mul(MICRO_PER_DAY)
    .ok_or(Error::NumericOutOfRange("date"))?;
  Timestamp::from_microsecond(micro_us).map_err(|_| Error::NumericOutOfRange("date"))
}

/// Splits one UTC timestamp into template fields.
pub(crate) fn stamp_part(stamp: Timestamp) -> CivilStamp {
  CivilStamp::from_utc(stamp)
}

/// Splits one time-of-day value into template fields.
pub(crate) fn time_part(micro_us: i64, offset_sec: i32) -> CivilStamp {
  CivilStamp::from_time_tod(micro_us, offset_sec)
}

/// Renders one temporal template.
pub(crate) fn render_temporal(part: &CivilStamp, fmt: &str) -> String {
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
        month_name(part.month, false),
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
        month_name(part.month, false),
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
        month_name(part.month, false),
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
        month_name(part.month, true),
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
        month_name(part.month, true),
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
        month_name(part.month, true),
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
        day_name(part.weekday, false),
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
        day_name(part.weekday, false),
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
        day_name(part.weekday, false),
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
        day_name(part.weekday, true),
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
        day_name(part.weekday, true),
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
        day_name(part.weekday, true),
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
      push_num(&mut out, part.micro / 1_000, 3, fill_now);
      last_num = Some(i64::from(part.micro / 1_000));
      rest = after;
      continue;
    }
    if let Some(after) = rest.strip_prefix("US") {
      push_num(&mut out, part.micro, 6, fill_now);
      last_num = Some(i64::from(part.micro));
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

/// Formats one UTC offset for `TZ`/`OF` without a formatting allocation.
pub(crate) fn zone_text(offset_sec: i32) -> String {
  let mut out = String::with_capacity(6);
  out.push(if offset_sec < 0 { '-' } else { '+' });
  let abs = offset_sec.unsigned_abs();
  push_two_digit(&mut out, u64::from(abs / 3600));
  out.push(':');
  push_two_digit(&mut out, u64::from(abs % 3600 / 60));
  out
}
