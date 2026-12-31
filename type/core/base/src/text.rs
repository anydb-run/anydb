//! PostgreSQL scalar text parsers shared by the protocol, plugin and SQL
//! layers.
//!
//! Both parsers are allocation free: they trim the input and fold ASCII case
//! without building an intermediate lowercased string.

/// Parses a PostgreSQL textual boolean value.
///
/// Accepted true spellings are `t`, `true`, `yes`, `y`, `on` and `1`; false
/// spellings are `f`, `false`, `no`, `n`, `off` and `0`. Matching is ASCII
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
/// Accepted forms are `[+-]H`, `[+-]HH`, `[+-]HHMM`, `[+-]H:MM` and
/// `[+-]H:MM:SS`. A minute or second segment must be two unsigned digits, so
/// `+08:-30` and a fourth `:`-separated segment are rejected, as PostgreSQL
/// requires. The result is capped at `15:59:59` in either direction; the
/// `UTC+8`/`GMT-5` POSIX spellings have the opposite sign convention and are
/// handled by the caller.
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
    (None, None) if hour_text.len() == 4 && hour_text.bytes().all(|b| b.is_ascii_digit()) => (
      hour_text[..2].parse().ok()?,
      hour_text[2..].parse().ok()?,
      0,
    ),
    (None, None) => (parse_offset_hour(hour_text)?, 0, 0),
    (Some(minute), None) => (parse_offset_hour(hour_text)?, parse_offset_pair(minute)?, 0),
    (Some(minute), Some(second)) => (
      parse_offset_hour(hour_text)?,
      parse_offset_pair(minute)?,
      parse_offset_pair(second)?,
    ),
    (None, Some(_)) => return None,
  };
  // PostgreSQL caps a fixed offset at 15:59:59.
  if hour > 15 || minute > 59 || second > 59 {
    return None;
  }
  Some(sign * (hour * 3_600 + minute * 60 + second))
}

/// Parses one or two unsigned hour digits.
fn parse_offset_hour(text: &str) -> Option<i32> {
  if text.is_empty() || text.len() > 2 || !text.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  text.parse().ok()
}

/// Parses exactly two unsigned minute or second digits.
fn parse_offset_pair(text: &str) -> Option<i32> {
  if text.len() != 2 || !text.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  text.parse().ok()
}
