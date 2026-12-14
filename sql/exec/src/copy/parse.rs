fn parse_copy_interval(text: &str) -> Result<anydb_base::SqlInterval> {
  let mut token_iter = text.split_ascii_whitespace();
  let mut month = 0_i32;
  let mut day = 0_i32;
  let mut micro = 0_i64;
  let mut saw_token = false;
  while let Some(token) = token_iter.next() {
    saw_token = true;
    if token.contains(':') {
      micro = micro
        .checked_add(
          parse_copy_time_micro(token).ok_or(Error::Invalid("COPY interval value is invalid"))?,
        )
        .ok_or(Error::Invalid("COPY interval value is out of range"))?;
      continue;
    }
    let value: i32 = token
      .parse()
      .map_err(|_| Error::Invalid("COPY interval value is invalid"))?;
    let unit = token_iter
      .next()
      .ok_or(Error::Invalid("COPY interval unit is missing"))?
      .to_ascii_lowercase();
    if unit.starts_with("year") {
      month = month.saturating_add(value.saturating_mul(12));
    } else if unit.starts_with("mon") {
      month = month.saturating_add(value);
    } else if unit.starts_with("day") {
      day = day.saturating_add(value);
    } else if unit.starts_with("hour") {
      micro = micro.saturating_add(i64::from(value).saturating_mul(3_600_000_000));
    } else if unit.starts_with("min") {
      micro = micro.saturating_add(i64::from(value).saturating_mul(60_000_000));
    } else if unit.starts_with("sec") {
      micro = micro.saturating_add(i64::from(value).saturating_mul(1_000_000));
    } else {
      return Err(Error::Invalid("COPY interval unit is invalid"));
    }
  }
  if !saw_token {
    return Err(Error::Invalid("COPY interval value is empty"));
  }
  Ok(anydb_base::SqlInterval { month, day, micro })
}

/// Parses a PostgreSQL `date` literal into days from the Unix epoch.
fn parse_copy_date_day(text: &str) -> Option<i32> {
  if text.eq_ignore_ascii_case("infinity") {
    return Some(i32::MAX);
  }
  if text.eq_ignore_ascii_case("-infinity") {
    return Some(i32::MIN);
  }
  let (body, bc) = match text.rsplit_once(' ') {
    Some((body, suffix)) if suffix.eq_ignore_ascii_case("BC") => (body, true),
    _ => (text, false),
  };
  let mut part_iter = body.split('-');
  let year: i64 = part_iter.next()?.parse().ok()?;
  let month: u32 = part_iter.next()?.parse().ok()?;
  let day: u32 = part_iter.next()?.parse().ok()?;
  if part_iter.next().is_some() {
    return None;
  }
  let year = if bc { 1 - year } else { year };
  i32::try_from(unix_day_from_civil(year, month, day)?).ok()
}

/// Parses `HH:MM[:SS[.ffffff]]` into microseconds since midnight.
fn parse_copy_time_micro(text: &str) -> Option<i64> {
  let text = text.trim();
  let (body, negative) = match text.strip_prefix('-') {
    Some(rest) => (rest, true),
    None => (text.strip_prefix('+').unwrap_or(text), false),
  };
  let mut part_iter = body.split(':');
  let hour: i64 = part_iter.next()?.parse().ok()?;
  let minute: i64 = part_iter.next()?.parse().ok()?;
  let second_part = part_iter.next().unwrap_or("0");
  if part_iter.next().is_some() {
    return None;
  }
  let (second_text, fraction) = second_part
    .split_once('.')
    .map_or((second_part, ""), |(second, fraction)| (second, fraction));
  let second: i64 = second_text.parse().ok()?;
  if !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  let mut micro = 0_i64;
  let mut scale = 100_000_i64;
  for byte in fraction.bytes() {
    if scale > 0 {
      micro += i64::from(byte - b'0') * scale;
      scale /= 10;
    }
  }
  let total = hour
    .checked_mul(3_600_000_000)?
    .checked_add(minute.checked_mul(60_000_000)?)?
    .checked_add(second.checked_mul(1_000_000)?)?
    .checked_add(micro)?;
  Some(if negative { -total } else { total })
}

/// Splits a trailing numeric timezone offset in seconds east of UTC.
fn split_copy_offset(text: &str) -> Option<(&str, i32)> {
  let raw_slice = text.as_bytes();
  let offset_pos = raw_slice
    .iter()
    .skip(1)
    .position(|&byte| byte == b'+' || byte == b'-')?
    + 1;
  let (body, offset) = text.split_at(offset_pos);
  let negative = offset.starts_with('-');
  let mut part_iter = offset[1..].split(':');
  let hour: i32 = part_iter.next()?.parse().ok()?;
  let minute: i32 = part_iter.next().unwrap_or("0").parse().ok()?;
  let second: i32 = part_iter.next().unwrap_or("0").parse().ok()?;
  let magnitude = hour
    .checked_mul(3_600)?
    .checked_add(minute.checked_mul(60)?)?
    .checked_add(second)?;
  Some((body, if negative { -magnitude } else { magnitude }))
}

fn unix_day_from_civil(year: i64, month: u32, day: u32) -> Option<i64> {
  if !(1..=12).contains(&month) || day == 0 || day > month_day_len(year, month) {
    return None;
  }
  let year = if month <= 2 { year - 1 } else { year };
  let era = if year >= 0 { year } else { year - 399 } / 400;
  let year_of_era = year - era * 400;
  let month_prime = if month > 2 {
    i64::from(month - 3)
  } else {
    i64::from(month) + 9
  };
  let day_of_year = (153 * month_prime + 2) / 5 + i64::from(day) - 1;
  let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
  Some(era * 146_097 + day_of_era - 719_468)
}

const fn month_day_len(year: i64, month: u32) -> u32 {
  match month {
    1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
    4 | 6 | 9 | 11 => 30,
    2 if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 => 29,
    2 => 28,
    _ => 0,
  }
}

/// Bytes one row contributes to the pipelined write buffer.
fn copy_row_byte(row: &[OwnedDatum]) -> usize {
  row.iter().fold(0usize, |total, value| {
    let heap = match value {
      OwnedDatum::Text(text) => text.len(),
      OwnedDatum::Bytea(raw) => raw.len(),
      _ => 0,
    };
    total
      .saturating_add(size_of::<OwnedDatum>())
      .saturating_add(heap)
  })
}

