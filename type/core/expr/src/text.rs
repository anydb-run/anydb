//! Allocation-light text primitives shared by casts and built-ins.
//!
//! Substring search uses `memchr::memmem`; `LIKE`/`ILIKE` use `byte_wild`.
//! Number formatting goes through `itoa` and `zmij` instead of `format!`.

use anydb_base::{BitRef, Datum, write_date, write_mac, write_time, write_time_tz};
use byte_wild::Fold;
use fts_kernel::{TsQuery, TsVector};
use itoa::Buffer as ItoaBuffer;
use memchr::memmem;
use zmij::Buffer as ZmijBuffer;

use crate::error::{Error, Result};

/// Upper bound on one text value produced by a built-in.
pub(crate) const MAX_RESULT: usize = 1 << 24;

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
  byte_wild::like_match_with(pattern, text, escape, Fold::None)
    .map_err(|_| Error::InvalidArgument("LIKE pattern must not end with escape character"))
}

/// Case-insensitive `LIKE`; both sides are case folded first.
pub(crate) fn like_match_insensitive(text: &str, pattern: &str) -> Result<bool> {
  like_match_insensitive_with(text, pattern, Some('\\'))
}

/// Case-insensitive `LIKE` with an explicit escape char.
pub(crate) fn like_match_insensitive_with(
  text: &str,
  pattern: &str,
  escape: Option<char>,
) -> Result<bool> {
  if text.is_ascii()
    && pattern.is_ascii()
    && escape.is_none_or(|ch| ch.is_ascii() && !ch.is_ascii_alphabetic())
  {
    return byte_wild::like_match_with(pattern, text, escape, Fold::Ascii)
      .map_err(|_| Error::InvalidArgument("LIKE pattern must not end with escape character"));
  }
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

/// SQL `substr`: one-based start, optional non-negative character length.
///
/// A negative length is rejected before the start position adjusts it, so the
/// caller's error is never mistaken for an exhausted length budget.
pub(crate) fn substr(text: &str, start: i64, len: Option<i64>) -> Result<&str> {
  if let Some(len) = len
    && len < 0
  {
    return Err(Error::NegativeSubstringLen);
  }
  let zero_based = start.saturating_sub(1);
  let begin = usize::try_from(zero_based.max(0)).unwrap_or(usize::MAX);
  // A two-argument `substr` consumes no length budget, so a start at or below
  // the first character still yields the whole suffix.
  let Some(len) = len else {
    return Ok(&text[char_offset(text, begin)..]);
  };
  // A start before the first character removes that many characters from the
  // requested length.
  let take = if zero_based < 0 {
    len.saturating_add(zero_based)
  } else {
    len
  };
  if take <= 0 {
    return Ok("");
  }
  let end = begin.saturating_add(usize::try_from(take).unwrap_or(usize::MAX));
  Ok(&text[char_offset(text, begin)..char_offset(text, end)])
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
///
/// Fields always come from the same left-to-right non-overlapping split, so a
/// negative field is the mirrored index of that forward split. Scanning right
/// to left would move the match boundaries for self-overlapping delimiters
/// such as `"aa"` inside `"aaa"`.
pub(crate) fn split_part<'a>(text: &'a str, delim: &str, field: i64) -> Option<&'a str> {
  if field == 0 {
    return None;
  }
  if delim.is_empty() {
    return Some(if field == 1 || field == -1 { text } else { "" });
  }
  if field == -1 {
    // A single forward scan selects the last field, keeping the forward
    // match boundaries for self-overlapping delimiters.
    return Some(text.split(delim).last().unwrap_or(""));
  }
  let index = if field > 0 {
    field - 1
  } else {
    // Only a forward count is needed; the fields themselves are never stored.
    let total = i64::try_from(text.split(delim).count()).unwrap_or(i64::MAX);
    match total.checked_add(field) {
      Some(index) if index >= 0 => index,
      // Out of range, including `i64::MIN`, which never selects a field.
      _ => return Some(""),
    }
  };
  let Ok(index) = usize::try_from(index) else {
    return Some("");
  };
  Some(text.split(delim).nth(index).unwrap_or(""))
}

/// SQL casts accept only the lowercase hex marker.
pub(crate) fn bytea_decode(text: &str) -> Option<Vec<u8>> {
  if text.starts_with(r"\X") {
    return None;
  }
  pg_bytea::decode_owned(text.as_bytes()).ok()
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
    Datum::Bytea(value) => pg_bytea::encode(value),
    Datum::Uuid(value) => value.to_string(),
    Datum::Hash16(value) => pg_bytea::encode(value.as_slice()),
    Datum::Hash32(value) => pg_bytea::encode(value),
    Datum::Timestamp(value) => value.to_string(),
    Datum::Date(epoch_day) => format_date(epoch_day),
    Datum::Time(micro) => format_time(micro),
    Datum::TimeTz(micro, offset) => format_time_tz(micro, offset),
    Datum::Interval(value) => value.to_string(),
    Datum::Vector(value) => format_vector(value),
    Datum::Oid(value) => ItoaBuffer::new().format(value).to_owned(),
    Datum::Jsonb(view) => {
      let mut out = String::with_capacity(view.as_bytes().len());
      view.try_write_json_string(&mut out).ok()?;
      out
    }
    Datum::Inet(value) => value.to_string(),
    Datum::Numeric(value) => value.to_string(),
    Datum::Array(arr) => {
      let mut out = Vec::with_capacity(arr.len().saturating_mul(8).saturating_add(4));
      arr.try_write_pg_text(&mut out).ok()?;
      String::from_utf8(out).ok()?
    }
    Datum::MacAddr(value) => format_mac(&value),
    Datum::MacAddr8(value) => format_mac(&value),
    Datum::Bit(value) => format_bit(value),
    Datum::TsVector(value) => {
      return TsVector::decode(value.as_bytes())
        .ok()
        .map(|vector| vector.to_string());
    }
    Datum::TsQuery(value) => {
      return TsQuery::decode(value.as_bytes())
        .ok()
        .map(|query| query.to_string());
    }
  };
  Some(text)
}

/// Formats a 6-byte or 8-byte MAC address as colon-separated lowercase hex groups.
pub(crate) fn format_mac(bytes: &[u8]) -> String {
  let mut out = String::with_capacity(bytes.len() * 3);
  let _ = write_mac(&mut out, bytes);
  out
}

/// Formats a validated bit view as `'0'`/`'1'` characters MSB-first.
pub(crate) fn format_bit(value: BitRef<'_>) -> String {
  let bit_len = usize::try_from(value.bit_len()).unwrap_or(usize::MAX);
  let mut out = String::with_capacity(bit_len);
  for idx in 0..value.bit_len() {
    out.push(if value.bit_at(idx) == Some(true) {
      '1'
    } else {
      '0'
    });
  }
  out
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
