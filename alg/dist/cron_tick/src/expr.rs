//! Pure-Rust cron expression parser and next-fire calculator.
//!
//! Supports 5-field and 6-field Gregorian cron expressions, standard macros,
//! second-level intervals (`[1-59] second[s]`), the `$` last-day-of-month
//! symbol, and one-shot `at <unix_sec>` schedules. Uses exact Gregorian
//! civil-from-day / day-from-civil arithmetic without external datetime crates.

use civil_date::{civil_from_days, days_from_civil, days_in_month};

use crate::error::{Error, Result};

const MAX_TZ_OFFSET_SEC: i32 = 14 * 3600;
const MIN_TZ_OFFSET_SEC: i32 = -12 * 3600;
const SEC_PER_DAY: i64 = 86_400;
const MAX_SEARCH_YEAR: i32 = 2200;
const ALL_WEEK: u8 = 0b0111_1111;
const MAX_INTERVAL_SEC: u32 = 59;
const AT_KEYWORD: &str = "at";
const REBOOT_MACRO: &str = "@reboot";
const SECOND_UNIT: &str = "second";
const SECONDS_UNIT: &str = "seconds";

/// Parsed cron schedule.
///
/// Accepts standard 5-field (`min hour dom month dow`) and 6-field
/// (`sec min hour dom month dow`) expressions, standard macro aliases,
/// `[1-59] second[s]` intervals, and one-shot `at <unix_sec>` schedules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronExpr {
  kind: Kind,
}

/// Schedule body behind [`CronExpr`].
#[derive(Debug, Clone, PartialEq, Eq)]
enum Kind {
  /// Calendar schedule stored as bitmasks.
  Fields(Fields),
  /// Fixed interval in `[1, 59]` seconds aligned to the Unix epoch.
  Interval(u32),
  /// One-shot absolute Unix timestamp.
  At(i64),
}

/// Bitmask representation of a standard 5-field or 6-field cron expression.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Fields {
  sec_mask: u64,
  min_mask: u64,
  hour_mask: u32,
  dom_mask: u32,
  month_mask: u16,
  dow_mask: u8,
  require_both_days: bool,
  /// Day-of-month field contains `$`, matching the last day of each month.
  last_day_of_month: bool,
}

impl CronExpr {
  /// Validates a fixed offset before a schedule is stored or evaluated.
  pub fn validate_tz_offset(offset: i32) -> Result<()> {
    if !(MIN_TZ_OFFSET_SEC..=MAX_TZ_OFFSET_SEC).contains(&offset) {
      return Err(Error::InvalidTz);
    }
    Ok(())
  }

  /// Parses a 5-field, 6-field, standard macro, `N second[s]`, or `at <unix_sec>` expression.
  pub fn parse(raw: &str) -> Result<Self> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case(REBOOT_MACRO) {
      return Err(Error::InvalidExpr(Box::from(
        "@reboot has no calendar fire time",
      )));
    }
    if let Some(kind) = parse_keyword(trimmed)? {
      return Ok(Self { kind });
    }
    Ok(Self {
      kind: Kind::Fields(Fields::parse(trimmed)?),
    })
  }

  /// Computes the smallest Unix timestamp strictly greater than `after_unix_sec` matching this schedule.
  pub fn next_fire_sec(&self, after_unix_sec: i64, tz_offset_sec: i32) -> Result<i64> {
    Self::validate_tz_offset(tz_offset_sec)?;
    match &self.kind {
      Kind::Fields(fields) => fields.next_fire_sec(after_unix_sec, tz_offset_sec),
      Kind::Interval(step) => next_interval_sec(after_unix_sec, *step),
      Kind::At(unix_sec) => {
        if after_unix_sec < *unix_sec {
          Ok(*unix_sec)
        } else {
          Err(Error::InvalidExpr(Box::from(
            "one-shot schedule has already fired",
          )))
        }
      }
    }
  }
}

/// Parses the time-point and second-interval keyword forms, returning `None` for cron fields.
fn parse_keyword(raw: &str) -> Result<Option<Kind>> {
  let mut token_li = raw.split_ascii_whitespace();
  let Some(head) = token_li.next() else {
    return Ok(None);
  };
  let arg = token_li.next();
  if head.eq_ignore_ascii_case(AT_KEYWORD) {
    let Some(ts_raw) = arg else {
      return Err(Error::InvalidExpr(
        format!("missing unix timestamp in `{raw}`").into(),
      ));
    };
    if token_li.next().is_some() {
      return Err(Error::InvalidExpr(
        format!("unexpected token after `{ts_raw}` in `{raw}`").into(),
      ));
    }
    return parse_at(ts_raw).map(|unix_sec| Some(Kind::At(unix_sec)));
  }
  if let Some(unit) = arg
    && is_second_unit(unit)
  {
    if token_li.next().is_some() {
      return Err(Error::InvalidExpr(
        format!("unexpected token after `{unit}` in `{raw}`").into(),
      ));
    }
    return parse_interval(head).map(|step| Some(Kind::Interval(step)));
  }
  Ok(None)
}

fn is_second_unit(raw: &str) -> bool {
  raw.eq_ignore_ascii_case(SECOND_UNIT) || raw.eq_ignore_ascii_case(SECONDS_UNIT)
}

fn parse_interval(raw: &str) -> Result<u32> {
  let step = parse_pos_u32(raw, "bad second interval")?;
  if !(1..=MAX_INTERVAL_SEC).contains(&step) {
    return Err(Error::InvalidExpr(
      format!("second interval `{step}` outside [1, {MAX_INTERVAL_SEC}]").into(),
    ));
  }
  Ok(step)
}

fn parse_at(raw: &str) -> Result<i64> {
  raw
    .parse::<i64>()
    .map_err(|_| Error::InvalidExpr(format!("bad unix timestamp `{raw}`").into()))
}

/// Advances to the next epoch-aligned multiple of `step` seconds.
fn next_interval_sec(after_unix_sec: i64, step: u32) -> Result<i64> {
  let step = i64::from(step);
  let next_q = after_unix_sec
    .div_euclid(step)
    .checked_add(1)
    .ok_or_else(|| Error::InvalidExpr(Box::from("timestamp overflow")))?;
  next_q
    .checked_mul(step)
    .ok_or_else(|| Error::InvalidExpr(Box::from("timestamp overflow")))
}

impl Fields {
  fn parse(raw: &str) -> Result<Self> {
    let expanded = expand_macro(raw);
    let mut part_li = [""; 6];
    let mut len = 0_usize;
    for part in expanded.split_ascii_whitespace() {
      if len == 6 {
        return Err(Error::InvalidExpr(
          format!("expected 5 or 6 fields, got `{raw}`").into(),
        ));
      }
      part_li[len] = part;
      len += 1;
    }
    let (sec_str, min_str, hour_str, dom_str, month_str, dow_str) = match len {
      5 => (
        "0", part_li[0], part_li[1], part_li[2], part_li[3], part_li[4],
      ),
      6 => (
        part_li[0], part_li[1], part_li[2], part_li[3], part_li[4], part_li[5],
      ),
      _ => {
        return Err(Error::InvalidExpr(
          format!("expected 5 or 6 fields, got `{raw}`").into(),
        ));
      }
    };
    let sec_mask = parse_field(sec_str, 0, 59, false)?;
    let min_mask = parse_field(min_str, 0, 59, false)?;
    let hour_mask = parse_field(hour_str, 0, 23, false)? as u32;
    let (dom_mask, last_day_of_month) = parse_dom_field(dom_str)?;
    let month_mask = parse_field(month_str, 1, 12, false)? as u16;
    let dow_mask = parse_field(dow_str, 0, 7, true)? as u8;
    Ok(Self {
      sec_mask,
      min_mask,
      hour_mask,
      dom_mask: dom_mask as u32,
      month_mask,
      dow_mask,
      // Vixie cron combines the fields by their leading syntax, including stepped stars.
      require_both_days: dom_str.starts_with('*') || dow_str.starts_with('*'),
      last_day_of_month,
    })
  }

  fn next_fire_sec(&self, after_unix_sec: i64, tz_offset_sec: i32) -> Result<i64> {
    let start_local = after_unix_sec
      .checked_add(i64::from(tz_offset_sec))
      .and_then(|v| v.checked_add(1))
      .ok_or_else(|| Error::InvalidExpr(Box::from("timestamp overflow")))?;
    let (mut epoch_day, mut sod) = div_mod_floor(start_local, SEC_PER_DAY);
    let (mut year, mut month, mut day) = civil_from_epoch_day(epoch_day);
    let dom_only = self.require_both_days && self.dow_mask == ALL_WEEK;
    let mut dow = if dom_only {
      0
    } else {
      weekday_from_epoch_day(epoch_day)
    };
    let limit_year = year.saturating_add(28).max(MAX_SEARCH_YEAR);

    while year <= limit_year {
      if (self.month_mask & (1_u16 << month)) == 0 {
        (year, month) = self.next_matching_month(year, month);
        day = 1;
        sod = 0;
        epoch_day = epoch_day_from_civil(year, month, day);
        if !dom_only {
          dow = weekday_from_epoch_day(epoch_day);
        }
        continue;
      }

      let dim = month_day_count(year, month);
      if day > dim {
        (year, month) = self.next_matching_month(year, month + 1);
        day = 1;
        sod = 0;
        epoch_day = epoch_day_from_civil(year, month, day);
        if !dom_only {
          dow = weekday_from_epoch_day(epoch_day);
        }
        continue;
      }

      if dom_only {
        let dom_mask = self.dom_mask_for(dim);
        if (dom_mask & (1_u32 << day)) == 0 {
          let d_rem = dom_mask & (!0_u32 << day);
          let next_day = if d_rem == 0 {
            32
          } else {
            d_rem.trailing_zeros()
          };
          if next_day > dim {
            (year, month) = self.next_matching_month(year, month + 1);
            day = 1;
            sod = 0;
            epoch_day = epoch_day_from_civil(year, month, day);
            continue;
          }
          let delta = next_day - day;
          day = next_day;
          epoch_day += i64::from(delta);
          sod = 0;
        }
      } else if !self.day_matches(day, dow, dim) {
        day += 1;
        epoch_day += 1;
        dow = if dow == 6 { 0 } else { dow + 1 };
        sod = 0;
        continue;
      }

      let sod_u32 = sod as u32;
      let hour = sod_u32 / 3600;
      let rem = sod_u32 - hour * 3600;
      let min = rem / 60;
      let sec = rem - min * 60;

      if let Some((h, m, s)) = self.find_time_in_day(hour, min, sec) {
        let local =
          epoch_day * SEC_PER_DAY + i64::from(h) * 3600 + i64::from(m) * 60 + i64::from(s);
        return Ok(local - i64::from(tz_offset_sec));
      }

      day += 1;
      epoch_day += 1;
      dow = if dow == 6 { 0 } else { dow + 1 };
      sod = 0;
    }

    Err(Error::InvalidExpr(Box::from(
      "no matching fire time within search horizon",
    )))
  }

  fn next_matching_month(&self, year: i32, from_month: u32) -> (i32, u32) {
    if from_month <= 12 {
      let m_rem = self.month_mask & (!0_u16 << from_month);
      if m_rem != 0 {
        return (year, m_rem.trailing_zeros());
      }
    }
    (year.saturating_add(1), self.month_mask.trailing_zeros())
  }

  /// Returns the day-of-month mask with `$` expanded to the last day of the month.
  fn dom_mask_for(&self, dim: u32) -> u32 {
    if self.last_day_of_month {
      self.dom_mask | (1_u32 << dim)
    } else {
      self.dom_mask
    }
  }

  fn day_matches(&self, dom: u32, dow: u8, dim: u32) -> bool {
    let dom_ok = (self.dom_mask & (1_u32 << dom)) != 0 || (self.last_day_of_month && dom == dim);
    let dow_ok = (self.dow_mask & (1_u8 << dow)) != 0;
    if self.require_both_days {
      dom_ok && dow_ok
    } else {
      dom_ok || dow_ok
    }
  }

  fn find_time_in_day(&self, start_h: u32, start_m: u32, start_s: u32) -> Option<(u32, u32, u32)> {
    let h_rem = self.hour_mask & (!0_u32 << start_h);
    if h_rem == 0 {
      return None;
    }
    let h0 = h_rem.trailing_zeros();
    if h0 == start_h {
      let m_rem = self.min_mask & (!0_u64 << start_m);
      if m_rem != 0 {
        let m0 = m_rem.trailing_zeros();
        if m0 == start_m {
          let s_rem = self.sec_mask & (!0_u64 << start_s);
          if s_rem != 0 {
            return Some((h0, m0, s_rem.trailing_zeros()));
          }
          let m_next = m_rem & !(1_u64 << m0);
          if m_next != 0 {
            return Some((h0, m_next.trailing_zeros(), self.sec_mask.trailing_zeros()));
          }
        } else {
          return Some((h0, m0, self.sec_mask.trailing_zeros()));
        }
      }
      let h_next = h_rem & !(1_u32 << h0);
      if h_next == 0 {
        return None;
      }
      return Some((
        h_next.trailing_zeros(),
        self.min_mask.trailing_zeros(),
        self.sec_mask.trailing_zeros(),
      ));
    }
    Some((
      h0,
      self.min_mask.trailing_zeros(),
      self.sec_mask.trailing_zeros(),
    ))
  }
}

fn expand_macro(raw: &str) -> &str {
  if raw.eq_ignore_ascii_case("@yearly") || raw.eq_ignore_ascii_case("@annually") {
    "0 0 1 1 *"
  } else if raw.eq_ignore_ascii_case("@monthly") {
    "0 0 1 * *"
  } else if raw.eq_ignore_ascii_case("@weekly") {
    "0 0 * * 0"
  } else if raw.eq_ignore_ascii_case("@daily") || raw.eq_ignore_ascii_case("@midnight") {
    "0 0 * * *"
  } else if raw.eq_ignore_ascii_case("@hourly") {
    "0 * * * *"
  } else {
    raw
  }
}

/// Parses the day-of-month field, accepting `$` as the last day of each month.
fn parse_dom_field(raw: &str) -> Result<(u64, bool)> {
  if raw.is_empty() {
    return Err(Error::InvalidExpr(Box::from("empty cron field")));
  }
  let mut mask = 0_u64;
  let mut last_day = false;
  for part in raw.split(',') {
    if part == "$" {
      last_day = true;
      continue;
    }
    if part.contains('$') {
      return Err(Error::InvalidExpr(
        format!("invalid `$` usage in day field `{raw}`").into(),
      ));
    }
    mask |= parse_field(part, 1, 31, false)?;
  }
  if mask == 0 && !last_day {
    return Err(Error::InvalidExpr(format!("empty mask for `{raw}`").into()));
  }
  Ok((mask, last_day))
}

fn parse_field(raw: &str, min: u32, max: u32, is_dow: bool) -> Result<u64> {
  if raw.is_empty() {
    return Err(Error::InvalidExpr(Box::from("empty cron field")));
  }
  if raw == "*" {
    return Ok(if is_dow {
      u64::from(ALL_WEEK)
    } else {
      (!0_u64 >> (63 - max)) ^ ((1_u64 << min) - 1)
    });
  }
  let mut mask = 0_u64;
  for part in raw.split(',') {
    let (range_part, step) = match part.split_once('/') {
      Some((lhs, rhs)) => {
        let s = parse_pos_u32(rhs, "bad step")?;
        // Vixie rejects a step of zero or one wider than the field.
        if s == 0 {
          return Err(Error::InvalidExpr(Box::from("cron step cannot be 0")));
        }
        if s > max {
          return Err(Error::InvalidExpr(
            format!("cron step `{s}` exceeds the field maximum `{max}`").into(),
          ));
        }
        (lhs, s)
      }
      None => (part, 1),
    };
    let (lo, hi) = if range_part == "*" {
      (min, if is_dow { 6 } else { max })
    } else if let Some((a, b)) = range_part.split_once('-') {
      let lo = parse_num(a, min, max)?;
      let hi = parse_num(b, min, max)?;
      if lo > hi {
        return Err(Error::InvalidExpr(
          format!("descending range `{range_part}`").into(),
        ));
      }
      (lo, hi)
    } else {
      // An open-ended step (`5/20`) runs from the start value to the maximum,
      // which the six-field second slot relies on.
      let v = parse_num(range_part, min, max)?;
      (
        v,
        if part.contains('/') {
          if is_dow { 6 } else { max }
        } else {
          v
        },
      )
    };
    let mut v = lo;
    while v <= hi {
      let bit = if is_dow && v == 7 { 0 } else { v };
      mask |= 1_u64 << bit;
      v = v.saturating_add(step);
    }
  }
  if mask == 0 {
    return Err(Error::InvalidExpr(format!("empty mask for `{raw}`").into()));
  }
  Ok(mask)
}

fn parse_pos_u32(raw: &str, kind: &str) -> Result<u32> {
  let byte_li = raw.as_bytes();
  if byte_li.is_empty() {
    return Err(Error::InvalidExpr(format!("{kind} `{raw}`").into()));
  }
  let mut v = 0_u32;
  for &b in byte_li {
    if !b.is_ascii_digit() {
      return Err(Error::InvalidExpr(format!("{kind} `{raw}`").into()));
    }
    v = v
      .checked_mul(10)
      .and_then(|n| n.checked_add(u32::from(b - b'0')))
      .ok_or_else(|| Error::InvalidExpr(format!("{kind} `{raw}`").into()))?;
  }
  Ok(v)
}

fn parse_num(raw: &str, min: u32, max: u32) -> Result<u32> {
  let v = parse_pos_u32(raw, "bad number")?;
  if v < min || v > max {
    return Err(Error::InvalidExpr(
      format!("value `{v}` outside [{min}, {max}]").into(),
    ));
  }
  Ok(v)
}

fn div_mod_floor(a: i64, b: i64) -> (i64, i64) {
  let q = a.div_euclid(b);
  let r = a.rem_euclid(b);
  (q, r)
}

/// Returns day of week with `0 = Sunday .. 6 = Saturday`.
fn weekday_from_epoch_day(epoch_day: i64) -> u8 {
  (epoch_day + 4).rem_euclid(7) as u8
}

fn civil_from_epoch_day(z: i64) -> (i32, u32, u32) {
  let (y, m, d) = civil_from_days(z);
  (y as i32, u32::from(m), u32::from(d))
}

fn epoch_day_from_civil(y: i32, m: u32, d: u32) -> i64 {
  days_from_civil(i64::from(y), m as u8, d as u8)
}

fn month_day_count(year: i32, month: u32) -> u32 {
  let dim = u32::from(days_in_month(i64::from(year), month as u8));
  if dim == 0 { 30 } else { dim }
}
