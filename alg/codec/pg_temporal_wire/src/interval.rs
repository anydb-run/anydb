//! PostgreSQL `interval` parser supporting traditional unit tokens, fractional
//! quantities, `ago`, `week`/`decade`/`century`/`millennium`, and ISO 8601 `P...` syntax.

use crate::{
  MICRO_PER_DAY, MICRO_PER_SEC, PgInterval,
  error::{Error, Result},
  parse::{is_ascii_digit_run, parse_clock_parts},
};

const MICRO_PER_HOUR: i128 = 3_600_000_000;
const MICRO_PER_MIN: i128 = 60_000_000;
const DAYS_PER_MONTH_FRAC: i128 = 30;
const FRAC_SCALE_MAX: i128 = 1_000_000_000;

/// Parses a PostgreSQL `interval` literal into [`PgInterval`].
///
/// Supports `year`/`years`, `mon`/`mons`/`month`/`months`, `week`/`weeks`,
/// `day`/`days`, `hour`/`hours`, `min`/`mins`/`minute`/`minutes`,
/// `sec`/`secs`/`second`/`seconds`, `millisecond`/`milliseconds`/`ms`,
/// `microsecond`/`microseconds`/`us`, `decade`/`decades`, `century`/`centuries`,
/// `millennium`/`millennia`, fractional values (e.g. `1.5 hours`), trailing `ago`,
/// signed `HH:MM[:SS[.ffffff]]` clock tokens, and ISO 8601 `P[...][T...]` durations.
pub fn parse_interval(text: &str) -> Result<PgInterval> {
  let trimmed = text.trim_ascii();
  if trimmed.starts_with(['P', 'p']) {
    return parse_iso8601_interval(trimmed);
  }

  let mut interval = PgInterval::default();
  let mut pending: Option<DecimalValue> = None;
  let mut saw_field = false;
  let mut saw_ago = false;

  for token in trimmed.split_ascii_whitespace() {
    if saw_ago {
      return Err(Error::InvalidInterval);
    }
    if token.eq_ignore_ascii_case("ago") {
      if pending.is_some() || !saw_field {
        return Err(Error::InvalidInterval);
      }
      saw_ago = true;
      continue;
    }
    if token.contains(':') {
      if pending.is_some() {
        return Err(Error::InvalidInterval);
      }
      let micro = parse_clock_parts(token, true).ok_or(Error::InvalidInterval)?;
      interval.micro = interval.micro.checked_add(micro).ok_or(Error::OutOfRange)?;
      saw_field = true;
      continue;
    }
    if let Some(num) = parse_decimal_token(token)? {
      if pending.replace(num).is_some() {
        return Err(Error::InvalidInterval);
      }
      continue;
    }
    let value = pending.take().ok_or(Error::InvalidInterval)?;
    apply_interval_unit(&mut interval, token, value)?;
    saw_field = true;
  }

  if pending.is_some() || !saw_field {
    return Err(Error::InvalidInterval);
  }
  if saw_ago {
    interval.month = interval.month.checked_neg().ok_or(Error::OutOfRange)?;
    interval.day = interval.day.checked_neg().ok_or(Error::OutOfRange)?;
    interval.micro = interval.micro.checked_neg().ok_or(Error::OutOfRange)?;
  }
  Ok(interval)
}

#[derive(Clone, Copy)]
struct DecimalValue {
  negative: bool,
  whole: i128,
  frac: i128,
  scale: i128,
}

impl DecimalValue {
  fn signed_whole(self) -> Result<i128> {
    if self.negative {
      self.whole.checked_neg().ok_or(Error::OutOfRange)
    } else {
      Ok(self.whole)
    }
  }

  fn signed_frac_scaled(self, factor: i128) -> Result<i128> {
    if self.frac == 0 {
      return Ok(0);
    }
    let prod = self.frac.checked_mul(factor).ok_or(Error::OutOfRange)?;
    let rounded = (prod + self.scale / 2) / self.scale;
    if self.negative {
      rounded.checked_neg().ok_or(Error::OutOfRange)
    } else {
      Ok(rounded)
    }
  }
}

fn parse_decimal_token(token: &str) -> Result<Option<DecimalValue>> {
  let (negative, body) = match token.strip_prefix('-') {
    Some(rest) => (true, rest),
    None => match token.strip_prefix('+') {
      Some(rest) => (false, rest),
      None => (false, token),
    },
  };
  if body.is_empty() {
    return Ok(None);
  }
  let (int_part, frac_part) = match body.split_once('.') {
    Some((i, f)) => (i, Some(f)),
    None => (body, None),
  };
  let has_digits = !int_part.is_empty() || frac_part.is_some_and(|f| !f.is_empty());
  if !has_digits {
    return Ok(None);
  }
  if (!int_part.is_empty() && !is_ascii_digit_run(int_part))
    || frac_part.is_some_and(|f| !f.is_empty() && !is_ascii_digit_run(f))
  {
    return Ok(None);
  }
  let whole: i128 = if int_part.is_empty() {
    0
  } else {
    int_part.parse().map_err(|_| Error::OutOfRange)?
  };
  let (frac, scale) = match frac_part {
    None | Some("") => (0_i128, 1_i128),
    Some(f) => {
      let mut num = 0_i128;
      let mut den = 1_i128;
      let mut round_up = false;
      for (idx, &byte) in f.as_bytes().iter().enumerate() {
        if den < FRAC_SCALE_MAX {
          num = num * 10 + i128::from(byte - b'0');
          den *= 10;
        } else if idx == 9 && byte >= b'5' {
          round_up = true;
        }
      }
      if round_up {
        num += 1;
      }
      (num, den)
    }
  };
  Ok(Some(DecimalValue {
    negative,
    whole,
    frac,
    scale,
  }))
}

fn parse_iso8601_interval(text: &str) -> Result<PgInterval> {
  let bytes = text.as_bytes();
  if bytes.len() < 2 || !matches!(bytes[0], b'P' | b'p') {
    return Err(Error::InvalidInterval);
  }
  let mut interval = PgInterval::default();
  let mut pos = 1_usize;
  let mut in_time = false;
  let mut saw_field = false;

  while pos < bytes.len() {
    if matches!(bytes[pos], b'T' | b't') {
      if in_time {
        return Err(Error::InvalidInterval);
      }
      in_time = true;
      pos += 1;
      continue;
    }
    let num_start = pos;
    if matches!(bytes[pos], b'+' | b'-') {
      pos += 1;
    }
    let mut saw_dot = false;
    while pos < bytes.len() {
      let b = bytes[pos];
      if b.is_ascii_digit() {
        pos += 1;
      } else if b == b'.' && !saw_dot {
        saw_dot = true;
        pos += 1;
      } else {
        break;
      }
    }
    let num_str = &text[num_start..pos];
    let Some(val) = parse_decimal_token(num_str)? else {
      return Err(Error::InvalidInterval);
    };
    let Some(&unit_byte) = bytes.get(pos) else {
      return Err(Error::InvalidInterval);
    };
    pos += 1;
    saw_field = true;
    match (in_time, unit_byte.to_ascii_uppercase()) {
      (false, b'Y') => add_months_decimal(&mut interval, val, 12)?,
      (false, b'M') => add_months_decimal(&mut interval, val, 1)?,
      (false, b'W') => add_days_decimal(&mut interval, val, 7)?,
      (false, b'D') => add_days_decimal(&mut interval, val, 1)?,
      (true, b'H') => add_micro_decimal(&mut interval.micro, val, MICRO_PER_HOUR)?,
      (true, b'M') => add_micro_decimal(&mut interval.micro, val, MICRO_PER_MIN)?,
      (true, b'S') => add_micro_decimal(&mut interval.micro, val, i128::from(MICRO_PER_SEC))?,
      _ => return Err(Error::InvalidInterval),
    }
  }

  if !saw_field {
    return Err(Error::InvalidInterval);
  }
  Ok(interval)
}

fn apply_interval_unit(interval: &mut PgInterval, unit: &str, value: DecimalValue) -> Result<()> {
  if eq_any_ci(
    unit,
    &["mil", "mils", "millennium", "millennia", "millenniums"],
  ) {
    add_months_decimal(interval, value, 12_000)
  } else if eq_any_ci(unit, &["c", "cent", "century", "centuries"]) {
    add_months_decimal(interval, value, 1_200)
  } else if eq_any_ci(unit, &["dec", "decs", "decade", "decades"]) {
    add_months_decimal(interval, value, 120)
  } else if eq_any_ci(unit, &["y", "yr", "yrs", "year", "years"]) {
    add_months_decimal(interval, value, 12)
  } else if eq_any_ci(unit, &["mon", "mons", "month", "months"]) {
    add_months_decimal(interval, value, 1)
  } else if eq_any_ci(unit, &["w", "wk", "wks", "week", "weeks"]) {
    add_days_decimal(interval, value, 7)
  } else if eq_any_ci(unit, &["d", "day", "days"]) {
    add_days_decimal(interval, value, 1)
  } else if eq_any_ci(unit, &["h", "hr", "hrs", "hour", "hours"]) {
    add_micro_decimal(&mut interval.micro, value, MICRO_PER_HOUR)
  } else if eq_any_ci(unit, &["m", "min", "mins", "minute", "minutes"]) {
    add_micro_decimal(&mut interval.micro, value, MICRO_PER_MIN)
  } else if eq_any_ci(unit, &["s", "sec", "secs", "second", "seconds"]) {
    add_micro_decimal(&mut interval.micro, value, i128::from(MICRO_PER_SEC))
  } else if eq_any_ci(
    unit,
    &["ms", "msec", "msecs", "millisecond", "milliseconds"],
  ) {
    add_micro_decimal(&mut interval.micro, value, 1_000)
  } else if eq_any_ci(
    unit,
    &["us", "usec", "usecs", "microsecond", "microseconds"],
  ) {
    add_micro_decimal(&mut interval.micro, value, 1)
  } else {
    Err(Error::InvalidInterval)
  }
}

#[inline]
fn eq_any_ci(unit: &str, candidates: &[&str]) -> bool {
  candidates.iter().any(|c| unit.eq_ignore_ascii_case(c))
}

fn add_months_decimal(interval: &mut PgInterval, value: DecimalValue, factor: i128) -> Result<()> {
  let whole_months = value
    .signed_whole()?
    .checked_mul(factor)
    .ok_or(Error::OutOfRange)?;
  let extra_months = if value.frac != 0 {
    let prod = value.frac.checked_mul(factor).ok_or(Error::OutOfRange)?;
    let q = prod / value.scale;
    let rem = prod % value.scale;
    if rem != 0 {
      let rem_days = (rem * DAYS_PER_MONTH_FRAC + value.scale / 2) / value.scale;
      let signed_days = if value.negative { -rem_days } else { rem_days };
      let d_i32 = i32::try_from(signed_days).map_err(|_| Error::OutOfRange)?;
      interval.day = interval.day.checked_add(d_i32).ok_or(Error::OutOfRange)?;
    }
    if value.negative { -q } else { q }
  } else {
    0
  };
  let add_m = whole_months
    .checked_add(extra_months)
    .and_then(|m| i32::try_from(m).ok())
    .ok_or(Error::OutOfRange)?;
  interval.month = interval.month.checked_add(add_m).ok_or(Error::OutOfRange)?;
  Ok(())
}

fn add_days_decimal(interval: &mut PgInterval, value: DecimalValue, factor: i128) -> Result<()> {
  let whole_days = value
    .signed_whole()?
    .checked_mul(factor)
    .ok_or(Error::OutOfRange)?;
  let mut add_d = whole_days;
  if value.frac != 0 {
    let prod = value.frac.checked_mul(factor).ok_or(Error::OutOfRange)?;
    let q = prod / value.scale;
    let rem = prod % value.scale;
    add_d = add_d
      .checked_add(if value.negative { -q } else { q })
      .ok_or(Error::OutOfRange)?;
    if rem != 0 {
      let us = (rem * i128::from(MICRO_PER_DAY) + value.scale / 2) / value.scale;
      let signed_us = if value.negative { -us } else { us };
      let us_i64 = i64::try_from(signed_us).map_err(|_| Error::OutOfRange)?;
      interval.micro = interval
        .micro
        .checked_add(us_i64)
        .ok_or(Error::OutOfRange)?;
    }
  }
  let d_i32 = i32::try_from(add_d).map_err(|_| Error::OutOfRange)?;
  interval.day = interval.day.checked_add(d_i32).ok_or(Error::OutOfRange)?;
  Ok(())
}

fn add_micro_decimal(target: &mut i64, value: DecimalValue, factor: i128) -> Result<()> {
  let whole_us = value
    .signed_whole()?
    .checked_mul(factor)
    .ok_or(Error::OutOfRange)?;
  let frac_us = value.signed_frac_scaled(factor)?;
  let total = whole_us
    .checked_add(frac_us)
    .and_then(|u| i64::try_from(u).ok())
    .ok_or(Error::OutOfRange)?;
  *target = target.checked_add(total).ok_or(Error::OutOfRange)?;
  Ok(())
}
