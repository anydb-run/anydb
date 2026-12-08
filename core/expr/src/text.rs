//! Allocation-light text primitives shared by casts and built-ins.
//!
//! Substring search uses `memchr::memmem`; `LIKE`/`ILIKE` use a single-pass
//! backtracking matcher with no intermediate pattern array. Number formatting
//! goes through `itoa` and `zmij` instead of `format!`.

use anydb_base::{Datum, JsonbRef, write_date, write_hex_bytea, write_time, write_time_tz};
use itoa::Buffer as ItoaBuffer;
use memchr::memmem;
use zmij::Buffer as ZmijBuffer;

use crate::error::{Error, Result};

/// Upper bound on one text value produced by a built-in.
pub(crate) const MAX_RESULT: usize = 1 << 24;

/// A parsed `LIKE` pattern atom.
enum Pat {
  /// `%`, zero or more characters.
  Any,
  /// `_`, exactly one character.
  One,
  /// A literal character.
  Lit(char),
}

/// Reads the character starting at byte `index`.
#[inline]
fn char_at(text: &str, index: usize) -> Option<(char, usize)> {
  text[index..]
    .chars()
    .next()
    .map(|ch| (ch, index + ch.len_utf8()))
}

/// Parses the next pattern atom, honouring the configured escape character.
///
/// The escape test runs before the wildcard tests, so `ESCAPE '%'` and
/// `ESCAPE '_'` keep their literal meaning. A dangling escape is an error.
fn pat_step(pattern: &str, index: usize, escape: Option<char>) -> Result<Option<(Pat, usize)>> {
  let Some((ch, next)) = char_at(pattern, index) else {
    return Ok(None);
  };
  if escape == Some(ch) {
    return match char_at(pattern, next) {
      Some((literal, after)) => Ok(Some((Pat::Lit(literal), after))),
      None => Err(Error::InvalidArgument(
        "LIKE pattern must not end with escape character",
      )),
    };
  }
  Ok(Some(match ch {
    '%' => (Pat::Any, next),
    '_' => (Pat::One, next),
    _ => (Pat::Lit(ch), next),
  }))
}

/// Matches `text` against a SQL `LIKE` pattern with `\` as the escape char.
pub(crate) fn like_match(text: &str, pattern: &str) -> Result<bool> {
  like_match_with(text, pattern, Some('\\'))
}

/// Translates a SQL `SIMILAR TO` pattern into an anchored POSIX regular expression.
///
/// `%` and `_` become their SQL wildcards outside a bracket expression; inside
/// `[...]` every character keeps its POSIX meaning, so `[^a]`, literal `%` and
/// literal `_` survive unchanged. Quantifiers, alternation and bracket
/// expressions are the only characters shared with regular expressions; `.`,
/// `^` and `$` are ordinary characters in `SIMILAR TO` and are escaped so the
/// regular expression treats them literally.
pub(crate) fn similar_to_regex(pattern: &str) -> String {
  let mut out = String::with_capacity(pattern.len().saturating_add(8));
  out.push_str("^(?:");
  let mut char_it = pattern.chars();
  let mut in_class = false;
  // Whether the next character is the first content character of `[` or `[^`.
  let mut class_start = false;
  while let Some(ch) = char_it.next() {
    if in_class {
      if ch == '\\' {
        // Keep an escaped bracket or backslash from terminating the class.
        out.push(ch);
        if let Some(escaped) = char_it.next() {
          out.push(escaped);
        }
        class_start = false;
        continue;
      }
      if class_start && ch == '^' {
        out.push(ch);
        continue;
      }
      let first = class_start;
      class_start = false;
      out.push(ch);
      if ch == ']' && !first {
        in_class = false;
      }
      continue;
    }
    match ch {
      '[' => {
        in_class = true;
        class_start = true;
        out.push(ch);
      }
      '%' => out.push_str(".*"),
      '_' => out.push('.'),
      '\\' => match char_it.next() {
        Some(escaped) => {
          out.push('\\');
          out.push(escaped);
        }
        None => out.push_str("\\\\"),
      },
      // `.`, `^` and `$` are regular-expression metacharacters with no meaning
      // in `SIMILAR TO`, so escape them to keep the SQL literal semantics.
      '.' | '^' | '$' => {
        out.push('\\');
        out.push(ch);
      }
      _ => out.push(ch),
    }
  }
  out.push_str(")$");
  out
}

/// Matches `text` against a SQL `LIKE` pattern with an explicit escape char.
pub(crate) fn like_match_with(text: &str, pattern: &str, escape: Option<char>) -> Result<bool> {
  // Fast path: a pattern without wildcards is plain equality.
  if !pattern.contains(['%', '_']) && escape.is_none_or(|ch| !pattern.contains(ch)) {
    return Ok(text == pattern);
  }
  let mut text_index = 0;
  let mut pat_index = 0;
  let mut star: Option<(usize, usize)> = None;
  while text_index < text.len() {
    let step = pat_step(pattern, pat_index, escape)?;
    match step {
      Some((Pat::Any, next)) => {
        star = Some((next, text_index));
        pat_index = next;
        continue;
      }
      Some((Pat::One, next)) => {
        if let Some((_, after)) = char_at(text, text_index) {
          text_index = after;
          pat_index = next;
          continue;
        }
      }
      Some((Pat::Lit(literal), next)) => {
        if let Some((found, after)) = char_at(text, text_index)
          && found == literal
        {
          text_index = after;
          pat_index = next;
          continue;
        }
      }
      // The pattern ended but text remains: fall through to backtracking so a
      // trailing `%` can still absorb the rest, and a pattern without one
      // fails instead of matching a prefix.
      None => {}
    }
    let Some((star_pat, star_text)) = star else {
      return Ok(false);
    };
    let Some((_, after)) = char_at(text, star_text) else {
      return Ok(false);
    };
    star = Some((star_pat, after));
    text_index = after;
    pat_index = star_pat;
  }
  loop {
    match pat_step(pattern, pat_index, escape)? {
      Some((Pat::Any, next)) => pat_index = next,
      Some(_) => return Ok(false),
      None => return Ok(true),
    }
  }
}

/// Case-insensitive `LIKE`; both sides are case folded first.
pub(crate) fn like_match_insensitive(text: &str, pattern: &str) -> Result<bool> {
  like_match_with(&casefold(text), &casefold(pattern), Some('\\'))
}

/// Case-insensitive `LIKE` with an explicit escape char.
pub(crate) fn like_match_insensitive_with(
  text: &str,
  pattern: &str,
  escape: Option<char>,
) -> Result<bool> {
  // The escape character is folded as well, so `ESCAPE 'A'` survives folding.
  let escape = escape.map(|ch| {
    let mut char_it = ch.to_lowercase();
    match (char_it.next(), char_it.next()) {
      (Some(folded), None) => folded,
      _ => ch,
    }
  });
  like_match_with(&casefold(text), &casefold(pattern), escape)
}

/// Unicode case folding with the `ß`/`ẞ` full-fold expansion.
pub(crate) fn casefold(text: &str) -> String {
  let mut out = String::with_capacity(text.len());
  for ch in text.chars() {
    match ch {
      'ß' | 'ẞ' => out.push_str("ss"),
      _ => out.extend(ch.to_lowercase()),
    }
  }
  out
}

/// Lowercases with full Unicode mappings.
pub(crate) fn lower(text: &str) -> String {
  text.to_lowercase()
}

/// Uppercases with full Unicode mappings.
pub(crate) fn upper(text: &str) -> String {
  text.to_uppercase()
}

/// Byte offset of character index `index`, clamped to the text length.
pub(crate) fn char_offset(text: &str, index: usize) -> usize {
  text
    .char_indices()
    .nth(index)
    .map_or(text.len(), |(offset, _)| offset)
}

/// SQL `substr`: one-based start, optional character length.
pub(crate) fn substr(text: &str, start: i64, len: Option<i64>) -> &str {
  let zero_based = start.saturating_sub(1);
  let begin = usize::try_from(zero_based.max(0)).unwrap_or(usize::MAX);
  // A two-argument `substr` consumes no length budget, so a start at or below
  // the first character still yields the whole suffix.
  let Some(len) = len else {
    return &text[char_offset(text, begin)..];
  };
  // A start before the first character removes that many characters from the
  // requested length.
  let take = if zero_based < 0 {
    len.saturating_add(zero_based)
  } else {
    len
  };
  if take <= 0 {
    return "";
  }
  let end = begin.saturating_add(usize::try_from(take).unwrap_or(usize::MAX));
  &text[char_offset(text, begin)..char_offset(text, end)]
}

/// SQL `strpos`: one-based character position of `needle`, or zero.
pub(crate) fn strpos(text: &str, needle: &str) -> usize {
  memmem::find(text.as_bytes(), needle.as_bytes())
    .map_or(0, |offset| text[..offset].chars().count() + 1)
}

/// Appends one piece while enforcing the [`MAX_RESULT`] bound.
pub(crate) fn push_bounded(out: &mut String, piece: &str) -> Result<()> {
  let total = out
    .len()
    .checked_add(piece.len())
    .ok_or(Error::InvalidArgument("text result is too large"))?;
  if total > MAX_RESULT {
    return Err(Error::InvalidArgument("text result is too large"));
  }
  out.push_str(piece);
  Ok(())
}

/// Replaces every non-overlapping occurrence of `from` with `to`.
pub(crate) fn replace_all(text: &str, from: &str, to: &str) -> Result<String> {
  if from.is_empty() {
    return Ok(text.to_owned());
  }
  let mut out = String::with_capacity(text.len());
  let mut last = 0;
  for hit in memmem::find_iter(text.as_bytes(), from.as_bytes()) {
    push_bounded(&mut out, &text[last..hit])?;
    push_bounded(&mut out, to)?;
    last = hit + from.len();
  }
  push_bounded(&mut out, &text[last..])?;
  Ok(out)
}

/// SQL `split_part`; `field` is one-based and a negative value counts from the
/// right (PostgreSQL 14+). Field zero yields `None`.
pub(crate) fn split_part<'a>(text: &'a str, delim: &str, field: i64) -> Option<&'a str> {
  if field == 0 {
    return None;
  }
  if delim.is_empty() {
    return Some(if field == 1 || field == -1 { text } else { "" });
  }
  if field > 0 {
    Some(
      text
        .split(delim)
        .nth(usize::try_from(field - 1).ok()?)
        .unwrap_or(""),
    )
  } else {
    Some(
      text
        .rsplit(delim)
        .nth(usize::try_from(field.unsigned_abs() - 1).ok()?)
        .unwrap_or(""),
    )
  }
}

/// Encodes bytes as lowercase hexadecimal digits.
pub(crate) fn hex_encode(raw: &[u8]) -> String {
  let mut raw_out = Vec::with_capacity(raw.len().saturating_mul(2).saturating_add(2));
  write_hex_bytea(raw, &mut raw_out);
  // Drop the `\x` prefix that the shared `bytea` renderer emits.
  let mut out = String::from_utf8(raw_out).unwrap_or_default();
  out.drain(..2);
  out
}

/// Encodes bytes as the `bytea` text form with the `\x` prefix.
pub(crate) fn bytea_text(raw: &[u8]) -> String {
  let mut out = Vec::with_capacity(raw.len().saturating_mul(2).saturating_add(2));
  write_hex_bytea(raw, &mut out);
  String::from_utf8(out).unwrap_or_default()
}

/// Decodes PostgreSQL `bytea` hex or escape input.
pub(crate) fn bytea_decode(text: &str) -> Option<Vec<u8>> {
  if let Some(body) = text.strip_prefix("\\x") {
    return hex_decode(body);
  }
  let raw = text.as_bytes();
  let mut out = Vec::with_capacity(raw.len());
  let mut index = 0;
  while index < raw.len() {
    match raw[index] {
      b'\\' => {
        index += 1;
        if index >= raw.len() {
          return None;
        }
        if raw[index] == b'\\' {
          out.push(b'\\');
          index += 1;
          continue;
        }
        if matches!(raw[index], b'0'..=b'7') && index + 2 < raw.len() {
          let octal = &raw[index..index + 3];
          if octal.iter().all(|digit| matches!(digit, b'0'..=b'7')) {
            let value = u16::from(octal[0] - b'0') * 64
              + u16::from(octal[1] - b'0') * 8
              + u16::from(octal[2] - b'0');
            out.push(u8::try_from(value).ok()?);
            index += 3;
            continue;
          }
        }
        return None;
      }
      byte => {
        out.push(byte);
        index += 1;
      }
    }
  }
  Some(out)
}

/// Decodes a hexadecimal `bytea` body.
pub(crate) fn hex_decode(body: &str) -> Option<Vec<u8>> {
  if body.len() % 2 != 0 {
    return None;
  }
  let mut out = Vec::with_capacity(body.len() / 2);
  let raw = body.as_bytes();
  for pair in raw.as_chunks::<2>().0 {
    let high = hex_digit(pair[0])?;
    let low = hex_digit(pair[1])?;
    out.push((high << 4) | low);
  }
  Some(out)
}

/// One hexadecimal digit.
fn hex_digit(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    _ => None,
  }
}

/// PostgreSQL's spelling for a non-finite float, or `None` for a finite one.
fn float_special(is_nan: bool, is_infinite: bool, is_negative: bool) -> Option<&'static str> {
  if is_nan {
    Some("NaN")
  } else if is_infinite {
    Some(if is_negative { "-Infinity" } else { "Infinity" })
  } else {
    None
  }
}

/// Formats a `float4` with PostgreSQL's special-value spellings.
fn format_f32(value: f32) -> String {
  match float_special(
    value.is_nan(),
    value.is_infinite(),
    value.is_sign_negative(),
  ) {
    Some(special) => special.to_owned(),
    None => ZmijBuffer::new().format_finite(value).to_owned(),
  }
}

/// Formats a `float8` with PostgreSQL's special-value spellings.
fn format_f64(value: f64) -> String {
  match float_special(
    value.is_nan(),
    value.is_infinite(),
    value.is_sign_negative(),
  ) {
    Some(special) => special.to_owned(),
    None => ZmijBuffer::new().format_finite(value).to_owned(),
  }
}

/// Formats a datum as PostgreSQL text output, or `None` for `NULL`.
pub fn datum_to_text(datum: Datum<'_>) -> Option<String> {
  let text = match datum {
    Datum::Null => return None,
    Datum::Bool(value) => {
      if value {
        "true".to_owned()
      } else {
        "false".to_owned()
      }
    }
    Datum::Int1(value) => ItoaBuffer::new().format(value).to_owned(),
    Datum::Uint1(value) => ItoaBuffer::new().format(value).to_owned(),
    Datum::Int2(value) => ItoaBuffer::new().format(value).to_owned(),
    Datum::Uint2(value) => ItoaBuffer::new().format(value).to_owned(),
    Datum::Int4(value) => ItoaBuffer::new().format(value).to_owned(),
    Datum::Uint4(value) => ItoaBuffer::new().format(value).to_owned(),
    Datum::Int8(value) => ItoaBuffer::new().format(value).to_owned(),
    Datum::Uint8(value) => ItoaBuffer::new().format(value).to_owned(),
    Datum::Int128(value) => ItoaBuffer::new().format(value.get()).to_owned(),
    Datum::Uint128(value) => ItoaBuffer::new().format(value.get()).to_owned(),
    Datum::Float4(value) => format_f32(value),
    Datum::Float8(value) => format_f64(value),
    Datum::Text(value) => value.to_owned(),
    Datum::Bytea(value) => bytea_text(value),
    Datum::Uuid(value) => value.to_string(),
    Datum::Timestamp(value) => value.to_string(),
    Datum::Date(epoch_day) => format_date(epoch_day),
    Datum::Time(micro) => format_time(micro),
    Datum::TimeTz(micro, offset) => format_time_tz(micro, offset),
    Datum::Interval(value) => value.to_string(),
    Datum::Vector(value) => format_vector(value),
    Datum::Oid(value) => ItoaBuffer::new().format(value).to_owned(),
    Datum::Jsonb(raw) => {
      if let Some(jb) = JsonbRef::from_bytes(raw) {
        let mut out = Vec::with_capacity(raw.len());
        jb.write_json(&mut out);
        String::from_utf8(out).unwrap_or_default()
      } else {
        String::from_utf8_lossy(raw).into_owned()
      }
    }
    Datum::Inet(value) => value.to_string(),
    Datum::Numeric(value) => value.to_string(),
    Datum::Array(arr) => arr.to_string(),
  };
  Some(text)
}

fn format_date(epoch_day: i32) -> String {
  let mut text = String::with_capacity(16);
  let _ = write_date(&mut text, epoch_day);
  text
}

fn format_time(micro: i64) -> String {
  let mut text = String::with_capacity(16);
  let _ = write_time(&mut text, micro);
  text
}

fn format_time_tz(micro: i64, offset_sec: i32) -> String {
  let mut text = String::with_capacity(20);
  let _ = write_time_tz(&mut text, micro, offset_sec);
  text
}

fn format_vector(value: &[f32]) -> String {
  let mut text = String::with_capacity(2 + value.len() * 4);
  let mut buf = ZmijBuffer::new();
  text.push('[');
  for (index, item) in value.iter().enumerate() {
    if index != 0 {
      text.push(',');
    }
    text.push_str(buf.format(*item));
  }
  text.push(']');
  text
}
