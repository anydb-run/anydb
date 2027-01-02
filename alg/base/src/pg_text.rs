//! Allocation-free `#![no_std]` PostgreSQL scalar text parsers.

#![forbid(unsafe_code)]

/// Parses a PostgreSQL textual boolean value.
///
/// Accepted true spellings are `t`, `true`, `yes`, `y`, `on`, and `1`; false
/// spellings are `f`, `false`, `no`, `n`, `off`, and `0`. Matching is ASCII
/// case-insensitive after trimming surrounding whitespace.
#[must_use]
pub fn parse_pg_bool(raw: &str) -> Option<bool> {
  const TRUE_TEXT: [&str; 6] = ["t", "true", "yes", "y", "on", "1"];
  const FALSE_TEXT: [&str; 6] = ["f", "false", "no", "n", "off", "0"];
  let raw = raw.trim();
  if TRUE_TEXT.iter().any(|word| raw.eq_ignore_ascii_case(word)) {
    Some(true)
  } else if FALSE_TEXT.iter().any(|word| raw.eq_ignore_ascii_case(word)) {
    Some(false)
  } else {
    None
  }
}

/// Parses a strict numeric UTC offset into seconds east of UTC.
///
/// Accepted forms are `[+-]H`, `[+-]HH`, `[+-]HHMM`, `[+-]H:MM`, and
/// `[+-]H:MM:SS`, capped at `15:59:59` in either direction.
#[must_use]
pub fn parse_fixed_offset(raw: &str) -> Option<i32> {
  let raw = raw.trim();
  let (sign, rest) = if let Some(rest) = raw.strip_prefix('+') {
    (1_i32, rest)
  } else {
    (-1_i32, raw.strip_prefix('-')?)
  };
  let mut part_iter = rest.split(':');
  let hour_text = part_iter.next()?;
  let minute_text = part_iter.next();
  let second_text = part_iter.next();
  if part_iter.next().is_some() {
    return None;
  }
  let (hour, minute, second) = match (minute_text, second_text) {
    (None, None) if hour_text.len() == 4 => {
      let (hour_part, minute_part) = hour_text.split_at_checked(2)?;
      (
        parse_offset_pair(hour_part)?,
        parse_offset_pair(minute_part)?,
        0,
      )
    }
    (None, None) => (parse_offset_hour(hour_text)?, 0, 0),
    (Some(minute), None) => (parse_offset_hour(hour_text)?, parse_offset_pair(minute)?, 0),
    (Some(minute), Some(second)) => (
      parse_offset_hour(hour_text)?,
      parse_offset_pair(minute)?,
      parse_offset_pair(second)?,
    ),
    (None, Some(_)) => return None,
  };
  if hour > 15 || minute > 59 || second > 59 {
    return None;
  }
  Some(sign * (hour * 3_600 + minute * 60 + second))
}

fn parse_offset_hour(text: &str) -> Option<i32> {
  match text.as_bytes() {
    &[d0 @ b'0'..=b'9'] => Some(i32::from(d0 - b'0')),
    _ => parse_offset_pair(text),
  }
}

fn parse_offset_pair(text: &str) -> Option<i32> {
  match text.as_bytes() {
    &[d0 @ b'0'..=b'9', d1 @ b'0'..=b'9'] => Some(i32::from(d0 - b'0') * 10 + i32::from(d1 - b'0')),
    _ => None,
  }
}
