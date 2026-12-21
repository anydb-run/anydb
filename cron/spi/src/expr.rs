//! Pure-Rust 5-field and 6-field cron expression parser and next-fire calculator.
//!
//! Uses exact Gregorian civil-from-days / days-from-civil arithmetic without
//! external datetime crates.

use crate::error::{CronErr, CronResult};

const MAX_TZ_OFFSET_SEC: i32 = 14 * 3600;
const MIN_TZ_OFFSET_SEC: i32 = -12 * 3600;
const SEC_PER_DAY: i64 = 86_400;
const MAX_SEARCH_YEAR: i32 = 2200;

/// Parsed standard 5-field (`min hour dom month dow`) or 6-field (`sec min hour dom month dow`) cron expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronExpr {
  sec_mask: u64,
  min_mask: u64,
  hour_mask: u32,
  dom_mask: u32,
  month_mask: u16,
  dow_mask: u8,
  dom_wildcard: bool,
  dow_wildcard: bool,
}

impl CronExpr {
  /// Parses a 5-field or 6-field cron expression string.
  pub fn parse(raw: &str) -> CronResult<Self> {
    let field_li: Vec<&str> = raw.split_whitespace().collect();
    let (sec_str, min_str, hour_str, dom_str, month_str, dow_str) = match field_li.as_slice() {
      [min, hour, dom, month, dow] => ("0", *min, *hour, *dom, *month, *dow),
      [sec, min, hour, dom, month, dow] => (*sec, *min, *hour, *dom, *month, *dow),
      _ => {
        return Err(CronErr::InvalidExpr(
          format!("expected 5 or 6 fields, got `{raw}`").into(),
        ));
      }
    };
    let sec_mask = parse_field(sec_str, 0, 59, false)?;
    let min_mask = parse_field(min_str, 0, 59, false)?;
    let hour_mask = parse_field(hour_str, 0, 23, false)? as u32;
    let dom_mask = parse_field(dom_str, 1, 31, false)? as u32;
    let month_mask = parse_field(month_str, 1, 12, false)? as u16;
    let dow_mask = parse_field(dow_str, 0, 7, true)? as u8;
    Ok(Self {
      sec_mask,
      min_mask,
      hour_mask,
      dom_mask,
      month_mask,
      dow_mask,
      dom_wildcard: dom_str == "*",
      dow_wildcard: dow_str == "*",
    })
  }

  /// Computes the smallest Unix timestamp strictly greater than `after_unix_sec` matching this schedule.
  pub fn next_fire_sec(&self, after_unix_sec: i64, tz_offset_sec: i32) -> CronResult<i64> {
    if !(MIN_TZ_OFFSET_SEC..=MAX_TZ_OFFSET_SEC).contains(&tz_offset_sec) {
      return Err(CronErr::InvalidTz);
    }
    let start_local = after_unix_sec
      .checked_add(i64::from(tz_offset_sec))
      .and_then(|v| v.checked_add(1))
      .ok_or_else(|| CronErr::InvalidExpr(Box::from("timestamp overflow")))?;
    let (mut days, mut sod) = div_mod_floor(start_local, SEC_PER_DAY);
    let (mut year, mut month, mut day) = civil_from_days(days);
    let limit_year = year.saturating_add(28).max(MAX_SEARCH_YEAR);

    while year <= limit_year {
      if (self.month_mask & (1_u16 << month)) == 0 {
        month += 1;
        if month > 12 {
          month = 1;
          year += 1;
        }
        day = 1;
        sod = 0;
        days = days_from_civil(year, month, day);
        continue;
      }

      let dim = days_in_month(year, month);
      if day > dim {
        month += 1;
        if month > 12 {
          month = 1;
          year += 1;
        }
        day = 1;
        sod = 0;
        days = days_from_civil(year, month, day);
        continue;
      }

      let dow = weekday_from_days(days);
      if !self.day_matches(day, dow) {
        days += 1;
        sod = 0;
        (year, month, day) = civil_from_days(days);
        continue;
      }

      let mut hour = (sod / 3600) as u32;
      let mut min = ((sod % 3600) / 60) as u32;
      let mut sec = (sod % 60) as u32;

      if let Some((h, m, s)) = self.find_time_in_day(hour, min, sec) {
        hour = h;
        min = m;
        sec = s;
        let local =
          days * SEC_PER_DAY + i64::from(hour) * 3600 + i64::from(min) * 60 + i64::from(sec);
        return Ok(local - i64::from(tz_offset_sec));
      }

      days += 1;
      sod = 0;
      (year, month, day) = civil_from_days(days);
    }

    Err(CronErr::InvalidExpr(Box::from(
      "no matching fire time within search horizon",
    )))
  }

  fn day_matches(&self, dom: u32, dow: u8) -> bool {
    let dom_ok = (self.dom_mask & (1_u32 << dom)) != 0;
    let dow_ok = (self.dow_mask & (1_u8 << dow)) != 0;
    // Standard Vixie cron semantics: when both dom and dow are restricted, match either (OR).
    if !self.dom_wildcard && !self.dow_wildcard {
      dom_ok || dow_ok
    } else {
      dom_ok && dow_ok
    }
  }

  fn find_time_in_day(&self, start_h: u32, start_m: u32, start_s: u32) -> Option<(u32, u32, u32)> {
    for h in start_h..24 {
      if (self.hour_mask & (1_u32 << h)) == 0 {
        continue;
      }
      let m0 = if h == start_h { start_m } else { 0 };
      for m in m0..60 {
        if (self.min_mask & (1_u64 << m)) == 0 {
          continue;
        }
        let s0 = if h == start_h && m == start_m {
          start_s
        } else {
          0
        };
        for s in s0..60 {
          if (self.sec_mask & (1_u64 << s)) != 0 {
            return Some((h, m, s));
          }
        }
      }
    }
    None
  }
}

fn parse_field(raw: &str, min: u32, max: u32, is_dow: bool) -> CronResult<u64> {
  if raw.is_empty() {
    return Err(CronErr::InvalidExpr(Box::from("empty cron field")));
  }
  let mut mask = 0_u64;
  for part in raw.split(',') {
    let (range_part, step) = match part.split_once('/') {
      Some((lhs, rhs)) => {
        let s: u32 = rhs
          .parse()
          .map_err(|_| CronErr::InvalidExpr(format!("bad step `{rhs}`").into()))?;
        if s == 0 {
          return Err(CronErr::InvalidExpr(Box::from("cron step cannot be 0")));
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
        return Err(CronErr::InvalidExpr(
          format!("descending range `{range_part}`").into(),
        ));
      }
      (lo, hi)
    } else {
      let v = parse_num(range_part, min, max)?;
      (v, if part.contains('/') { max } else { v })
    };
    let mut v = lo;
    while v <= hi {
      let bit = if is_dow && v == 7 { 0 } else { v };
      mask |= 1_u64 << bit;
      v = v.saturating_add(step);
    }
  }
  if mask == 0 {
    return Err(CronErr::InvalidExpr(
      format!("empty mask for `{raw}`").into(),
    ));
  }
  Ok(mask)
}

fn parse_num(raw: &str, min: u32, max: u32) -> CronResult<u32> {
  let v: u32 = raw
    .parse()
    .map_err(|_| CronErr::InvalidExpr(format!("bad number `{raw}`").into()))?;
  if v < min || v > max {
    return Err(CronErr::InvalidExpr(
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

/// Howard Hinnant's civil-from-days algorithm (days since 1970-01-01).
fn civil_from_days(z: i64) -> (i32, u32, u32) {
  let z = z + 719_468;
  let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
  let doe = (z - era * 146_097) as u64;
  let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
  let y = yoe as i64 + era * 400;
  let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  let mp = (5 * doy + 2) / 153;
  let d = doy - (153 * mp + 2) / 5 + 1;
  let m = if mp < 10 { mp + 3 } else { mp - 9 };
  let year = (y + i64::from(m <= 2)) as i32;
  (year, m as u32, d as u32)
}

/// Howard Hinnant's days-from-civil algorithm.
fn days_from_civil(y: i32, m: u32, d: u32) -> i64 {
  let y = i64::from(y) - i64::from(m <= 2);
  let era = if y >= 0 { y } else { y - 399 } / 400;
  let yoe = (y - era * 400) as u64;
  let m = u64::from(m);
  let d = u64::from(d);
  let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
  let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  era * 146_097 + doe as i64 - 719_468
}

/// Returns day of week with `0 = Sunday .. 6 = Saturday`.
fn weekday_from_days(days: i64) -> u8 {
  (days + 4).rem_euclid(7) as u8
}

fn is_leap_year(year: i32) -> bool {
  (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn days_in_month(year: i32, month: u32) -> u32 {
  match month {
    1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
    4 | 6 | 9 | 11 => 30,
    2 => {
      if is_leap_year(year) {
        29
      } else {
        28
      }
    }
    _ => 30,
  }
}
