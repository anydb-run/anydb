//! Shared SQL helper utilities reused across embedded execution, DDL, DML, and Tier-2 modules.

use std::time::{SystemTime, UNIX_EPOCH};

use anydb_base::{PgDiag, pg_err::SQLSTATE_INVALID_PARAMETER_VALUE};
use anydb_pg_spi::PgResult;

/// Removes one matching outer pair of single or double quotes when present.
pub(crate) fn unquote(value: &str) -> &str {
  let raw = value.as_bytes();
  if raw.len() >= 2 {
    let first = raw[0];
    let last = raw[raw.len() - 1];
    if (first == b'\'' && last == b'\'') || (first == b'"' && last == b'"') {
      return &value[1..value.len() - 1];
    }
  }
  value
}

/// Splits `text` on `sep` outside single-quoted literals (honoring `''` escapes) and parentheses.
pub(crate) fn split_top_level(text: &str, sep: char) -> Vec<&str> {
  let byte_li = text.as_bytes();
  let mut out = Vec::new();
  let mut depth = 0_u32;
  let mut quote = false;
  let mut start = 0;
  let mut idx = 0;
  while idx < byte_li.len() {
    let ch = text[idx..].chars().next().unwrap_or('\0');
    let ch_len = ch.len_utf8();
    if quote {
      if ch == '\'' {
        if byte_li.get(idx + 1) == Some(&b'\'') {
          idx += 2;
          continue;
        }
        quote = false;
      }
    } else if ch == '\'' {
      quote = true;
    } else if ch == '(' {
      depth = depth.saturating_add(1);
    } else if ch == ')' {
      depth = depth.saturating_sub(1);
    } else if depth == 0 && ch == sep {
      out.push(&text[start..idx]);
      start = idx + ch_len;
    }
    idx += ch_len;
  }
  out.push(&text[start..]);
  out
}

/// Current wall-clock timestamp in milliseconds since the Unix epoch.
pub(crate) fn unix_now_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |span| {
      u64::try_from(span.as_millis()).unwrap_or(u64::MAX)
    })
}

/// Parses a PostgreSQL duration literal such as `'500ms'`, `'5s'`, `'2min'`, or plain milliseconds.
pub(crate) fn parse_duration_ms(value: &str) -> PgResult<u64> {
  let value = value
    .trim()
    .trim_matches(|ch: char| ch == '\'' || ch == ';');
  let invalid = || {
    PgDiag::new(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("invalid value for timeout configuration: \"{value}\""),
    )
  };
  if let Some(ms) = value.strip_suffix("ms") {
    return ms.trim().parse().map_err(|_| invalid());
  }
  if let Some(sec) = value.strip_suffix('s') {
    return sec
      .trim()
      .parse::<u64>()
      .map(|sec| sec.saturating_mul(1_000))
      .map_err(|_| invalid());
  }
  if let Some(min) = value.strip_suffix("min") {
    return min
      .trim()
      .parse::<u64>()
      .map(|min| min.saturating_mul(60_000))
      .map_err(|_| invalid());
  }
  value.parse().map_err(|_| invalid())
}
