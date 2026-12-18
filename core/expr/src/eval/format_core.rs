//! Shared calendar decomposition and numeric template core for `to_char`.
//!
//! PostgreSQL and Oracle spell their masks differently but decompose the same
//! civil timestamp and tokenize the same digit, grouping, currency and sign
//! directives. Keeping that core here means a template bug is fixed once and
//! both dialect renderers stay in lockstep; only casing, padding and the
//! dialect-specific renderer remain at the call site.

use anydb_base::MICRO_PER_DAY;
use itoa::Buffer as ItoaBuffer;
use jiff::{Timestamp, civil::Date, tz::TimeZone};

/// Civil fields shared by every temporal template.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CivilStamp {
  /// Calendar year.
  pub(crate) year: i32,
  /// Month in `1..=12`.
  pub(crate) month: u32,
  /// Day of month in `1..=31`.
  pub(crate) day: u32,
  /// Hour in `0..=24` (`24` only for the `24:00:00` time value).
  pub(crate) hour: u32,
  /// Minute in `0..=59`.
  pub(crate) minute: u32,
  /// Second in `0..=59`.
  pub(crate) second: u32,
  /// Sub-second part in microseconds.
  pub(crate) micro: u32,
  /// ISO weekday shifted so Sunday is `1`, matching PostgreSQL `D`.
  pub(crate) weekday: u32,
  /// Day of year in `1..=366`.
  pub(crate) day_of_year: u32,
  /// Week of year counted from the first day, matching PostgreSQL `WW`.
  pub(crate) week: u32,
  /// ISO week number.
  pub(crate) iso_week: u32,
  /// Quarter in `1..=4`.
  pub(crate) quarter: u32,
  /// UTC offset in seconds, used by PostgreSQL `OF`.
  pub(crate) offset_sec: i32,
}

impl CivilStamp {
  /// Decomposes one UTC instant.
  pub(crate) fn from_utc(stamp: Timestamp) -> Self {
    let zoned = stamp.to_zoned_datetime(TimeZone::UTC);
    let tod = i64::from(zoned.hour()) * 3_600_000_000
      + i64::from(zoned.minute()) * 60_000_000
      + i64::from(zoned.second()) * 1_000_000
      + i64::from(zoned.subsec_nanosecond()) / 1_000;
    Self::from_date_tod(zoned.date(), tod)
  }

  /// Decomposes one civil date and a time-of-day in microseconds.
  ///
  /// `24:00:00` stays on its own day instead of wrapping back to midnight;
  /// every other out-of-range value folds into `[0, MICRO_PER_DAY)`.
  pub(crate) fn from_date_tod(date: Date, tod_micro: i64) -> Self {
    let tod = if (0..=MICRO_PER_DAY).contains(&tod_micro) {
      tod_micro
    } else {
      tod_micro.rem_euclid(MICRO_PER_DAY)
    };
    let day_of_year = u32::try_from(date.day_of_year()).unwrap_or(1);
    let weekday = u32::try_from(date.weekday().to_sunday_zero_offset()).unwrap_or(0) + 1;
    let month = u32::try_from(date.month()).unwrap_or(1);
    Self {
      year: i32::from(date.year()),
      month,
      day: u32::try_from(date.day()).unwrap_or(1),
      hour: u32::try_from(tod / 3_600_000_000).unwrap_or(0),
      minute: u32::try_from(tod / 60_000_000 % 60).unwrap_or(0),
      second: u32::try_from(tod / 1_000_000 % 60).unwrap_or(0),
      micro: u32::try_from(tod % 1_000_000).unwrap_or(0),
      weekday,
      day_of_year,
      week: day_of_year.saturating_sub(1) / 7 + 1,
      iso_week: u32::try_from(date.iso_week_date().week()).unwrap_or(1),
      quarter: (month - 1) / 3 + 1,
      offset_sec: 0,
    }
  }

  /// Decomposes one time-of-day value, keeping the Unix epoch's civil date.
  pub(crate) fn from_time_tod(tod_micro: i64, offset_sec: i32) -> Self {
    let mut fields = Self::from_date_tod(Date::constant(1970, 1, 1), tod_micro);
    fields.offset_sec = offset_sec;
    fields
  }
}

/// Case chosen for a month or day name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NameCase {
  /// `JANUARY`.
  Upper,
  /// `January`.
  Title,
  /// `january`.
  Lower,
}

/// Full month names in title case.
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

/// Abbreviated month names in title case.
pub(crate) const MONTH_ABBR: [&str; 12] = [
  "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

/// Full day names in title case, indexed by Sunday-based weekday.
pub(crate) const DAY_FULL: [&str; 7] = [
  "Sunday",
  "Monday",
  "Tuesday",
  "Wednesday",
  "Thursday",
  "Friday",
  "Saturday",
];

/// Abbreviated day names in title case.
pub(crate) const DAY_ABBR: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];

/// Returns the requested month name form.
pub(crate) fn month_name(month: u32, abbr: bool) -> &'static str {
  let index = usize::try_from(month.saturating_sub(1))
    .unwrap_or(0)
    .min(MONTH_FULL.len() - 1);
  if abbr {
    MONTH_ABBR[index]
  } else {
    MONTH_FULL[index]
  }
}

/// Returns the requested weekday name form for a Sunday-based `weekday`.
pub(crate) fn day_name(weekday: u32, abbr: bool) -> &'static str {
  let index = usize::try_from(weekday.saturating_sub(1))
    .unwrap_or(0)
    .min(DAY_FULL.len() - 1);
  if abbr {
    DAY_ABBR[index]
  } else {
    DAY_FULL[index]
  }
}

/// Appends one name, case-folded and padded to `width` in non-fill mode.
pub(crate) fn push_name(out: &mut String, name: &str, width: usize, fill: bool, case: NameCase) {
  match case {
    NameCase::Upper => out.extend(name.chars().map(|ch| ch.to_ascii_uppercase())),
    NameCase::Title => out.push_str(name),
    NameCase::Lower => out.extend(name.chars().map(|ch| ch.to_ascii_lowercase())),
  }
  if !fill {
    for _ in name.len()..width {
      out.push(' ');
    }
  }
}

/// Appends one zero-padded decimal, suppressing padding in fill mode.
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

/// One parsed numeric template token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NumToken {
  /// `9` or `0` digit placeholder.
  Digit(u8),
  /// Decimal separator `.`, `D` or `d`.
  Decimal,
  /// Group separator `,`, `G` or `g`.
  Group,
  /// Currency symbol `L`.
  Currency,
  /// Sign directive.
  Sign(SignMode),
  /// Ordinal suffix `TH`/`th`.
  Ordinal(bool),
  /// Roman numeral `RN`/`rn`.
  Roman(bool),
  /// Literal character copied verbatim.
  Literal(char),
  /// `FM` fill-mode switch.
  Fill,
}

/// Numeric sign directive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SignMode {
  /// `S`.
  S,
  /// `MI`.
  Mi,
  /// `PL`.
  Pl,
  /// `SG`.
  Sg,
  /// `PR`.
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

/// Parses normalized integer digits as a signed value.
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

/// Rendering of an out-of-range Roman numeral.
pub(crate) const ROMAN_OVERFLOW: &str = "###############";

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
    return String::from(ROMAN_OVERFLOW);
  };
  if !(1..=3999).contains(&value) {
    return String::from(ROMAN_OVERFLOW);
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
