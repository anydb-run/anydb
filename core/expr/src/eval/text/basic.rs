//! One slice of the text, regular-expression and formatting built-ins.

use anydb_base::Datum;

use super::super::{
  EvalCtx,
  ops::{as_i64, as_text},
};
use crate::{
  error::{Error, Result},
  text,
};

/// Upper bound on one produced text value.
pub(crate) const MAX_RESULT: usize = 1 << 24;

/// `lower`.
pub(crate) fn lower<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let folded = text::lower(as_text(value)?);
  Ok(Datum::Text(ctx.alloc_text_owned(folded)))
}

/// `upper`.
pub(crate) fn upper<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let folded = text::upper(as_text(value)?);
  Ok(Datum::Text(ctx.alloc_text_owned(folded)))
}

/// `decode(text, format)` decodes `hex`, `base64` or `escape` input.
pub(crate) fn decode<'a>(
  value: Datum<'a>,
  format: Datum<'_>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  if value.is_null() || format.is_null() {
    return Ok(Datum::Null);
  }
  let body = as_text(value)?;
  let format = as_text(format)?.to_ascii_lowercase();
  let raw = match format.as_str() {
    "hex" => {
      text::hex_decode(body).ok_or_else(|| Error::InvalidArgument("invalid hexadecimal data"))?
    }
    "base64" => base64_decode(body).ok_or_else(|| Error::InvalidArgument("invalid base64 data"))?,
    "escape" => escape_decode(body),
    _ => return Err(Error::InvalidArgument("unrecognized encoding")),
  };
  Ok(Datum::Bytea(ctx.alloc_raw(&raw)))
}

/// Decodes the PostgreSQL `escape` bytea notation.
pub(crate) fn escape_decode(body: &str) -> Vec<u8> {
  let mut out = Vec::with_capacity(body.len());
  let raw = body.as_bytes();
  let mut index = 0;
  while index < raw.len() {
    if raw[index] != b'\\' {
      out.push(raw[index]);
      index += 1;
      continue;
    }
    index += 1;
    if index >= raw.len() {
      out.push(b'\\');
      break;
    }
    if raw[index] == b'\\' {
      out.push(b'\\');
      index += 1;
      continue;
    }
    let mut value = 0u8;
    for _ in 0..3 {
      let Some(digit) = raw.get(index).and_then(|byte| {
        (b'0'..=b'7')
          .contains(byte)
          .then_some(byte.wrapping_sub(b'0'))
      }) else {
        break;
      };
      value = value.saturating_mul(8).saturating_add(digit);
      index += 1;
    }
    out.push(value);
  }
  out
}

/// Decodes standard base64, ignoring whitespace and requiring correct padding.
pub(crate) fn base64_decode(body: &str) -> Option<Vec<u8>> {
  let mut out = Vec::with_capacity(body.len() * 3 / 4);
  let mut buf = 0u32;
  let mut bit_cnt = 0u8;
  for byte in body.bytes() {
    if byte.is_ascii_whitespace() {
      continue;
    }
    let value = match byte {
      b'A'..=b'Z' => byte - b'A',
      b'a'..=b'z' => byte - b'a' + 26,
      b'0'..=b'9' => byte - b'0' + 52,
      b'+' => 62,
      b'/' => 63,
      b'=' => break,
      _ => return None,
    };
    buf = (buf << 6) | u32::from(value);
    bit_cnt += 6;
    if bit_cnt >= 8 {
      bit_cnt -= 8;
      out.push((buf >> bit_cnt) as u8);
      buf &= (1 << bit_cnt) - 1;
    }
  }
  Some(out)
}

/// `to_hex(bigint)` renders the unsigned two's-complement hexadecimal form,
/// matching PostgreSQL's handling of negative inputs.
pub(crate) fn to_hex<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  if value.is_null() {
    return Ok(Datum::Null);
  }
  let text = format!("{:x}", as_i64(value)? as u64);
  Ok(Datum::Text(ctx.alloc_text(&text)))
}

/// `casefold`.
pub(crate) fn casefold<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let folded = text::casefold(as_text(value)?);
  Ok(Datum::Text(ctx.alloc_text_owned(folded)))
}

/// `length` and its aliases count characters.
pub(crate) fn char_length(value: Datum<'_>) -> Result<Datum<'_>> {
  let count = as_text(value)?.chars().count();
  Ok(Datum::Int4(int4(count)?))
}

/// `octet_length`.
pub(crate) fn octet_length(value: Datum<'_>) -> Result<Datum<'_>> {
  let count = match value {
    Datum::Bytea(raw) => raw.len(),
    other => as_text(other)?.len(),
  };
  Ok(Datum::Int4(int4(count)?))
}

/// `bit_length`.
pub(crate) fn bit_length(value: Datum<'_>) -> Result<Datum<'_>> {
  let byte_len = match value {
    Datum::Bytea(raw) => raw.len(),
    other => as_text(other)?.len(),
  };
  let bit_cnt = byte_len
    .checked_mul(8)
    .ok_or(Error::NumericOutOfRange("bit length"))?;
  Ok(Datum::Int4(int4(bit_cnt)?))
}

/// Narrows a `usize` to `int4`.
pub(crate) fn int4(value: usize) -> Result<i32> {
  i32::try_from(value).map_err(|_| Error::NumericOutOfRange("result length"))
}

/// `substr` and `substring`.
pub(crate) fn substr<'a>(
  value: Datum<'a>,
  start: Datum<'_>,
  len: Option<Datum<'_>>,
) -> Result<Datum<'a>> {
  let start = as_i64(start)?;
  let len = len.map(as_i64).transpose()?;
  let slice = text::substr(as_text(value)?, start, len);
  Ok(Datum::Text(slice))
}

/// `position`; the SQL form puts the substring first.
pub(crate) fn position<'a>(needle: Datum<'_>, haystack: Datum<'a>) -> Result<Datum<'a>> {
  let found = text::strpos(as_text(haystack)?, as_text(needle)?);
  Ok(Datum::Int4(int4(found)?))
}

/// `strpos`; the function form puts the string first.
pub(crate) fn strpos<'a>(haystack: Datum<'a>, needle: Datum<'_>) -> Result<Datum<'a>> {
  let found = text::strpos(as_text(haystack)?, as_text(needle)?);
  Ok(Datum::Int4(int4(found)?))
}

/// `replace`.
pub(crate) fn replace<'a>(
  value: Datum<'a>,
  from: Datum<'_>,
  to: Datum<'_>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let replaced = text::replace_all(as_text(value)?, as_text(from)?, as_text(to)?);
  Ok(Datum::Text(ctx.alloc_text(&replaced)))
}

/// `split_part`.
pub(crate) fn split_part<'a>(
  value: Datum<'a>,
  delim: Datum<'_>,
  field: Datum<'_>,
) -> Result<Datum<'a>> {
  let part = text::split_part(as_text(value)?, as_text(delim)?, as_i64(field)?)
    .ok_or(Error::InvalidArgument("split_part field must not be zero"))?;
  Ok(Datum::Text(part))
}

/// `like`.
pub(crate) fn like<'a>(
  value: Datum<'a>,
  pattern: Datum<'_>,
  escape: Option<Datum<'_>>,
) -> Result<Datum<'a>> {
  let escape = like_escape(escape)?;
  Ok(Datum::Bool(text::like_match_with(
    as_text(value)?,
    as_text(pattern)?,
    escape,
  )?))
}

/// `ilike`.
pub(crate) fn ilike<'a>(
  value: Datum<'a>,
  pattern: Datum<'_>,
  escape: Option<Datum<'_>>,
) -> Result<Datum<'a>> {
  let escape = like_escape(escape)?;
  Ok(Datum::Bool(text::like_match_insensitive_with(
    as_text(value)?,
    as_text(pattern)?,
    escape,
  )?))
}

/// Resolves the optional `ESCAPE` argument; `None` keeps the backslash default.
pub(crate) fn like_escape(escape: Option<Datum<'_>>) -> Result<Option<char>> {
  let Some(escape) = escape else {
    return Ok(Some('\\'));
  };
  let mut chars = as_text(escape)?.chars();
  let first = chars.next();
  if first.is_some() && chars.next().is_some() {
    return Err(Error::InvalidArgument(
      "LIKE escape must be a single character",
    ));
  }
  Ok(first)
}

/// `concat`; `NULL` arguments are skipped.
pub(crate) fn concat<'a>(arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let mut out = String::new();
  for datum in arg_li {
    if let Some(part) = text::datum_to_text(*datum) {
      if out.len() + part.len() > MAX_RESULT {
        return Err(Error::InvalidArgument("concat result is too large"));
      }
      out.push_str(&part);
    }
  }
  Ok(Datum::Text(ctx.alloc_text(&out)))
}

/// `concat_ws`; the separator must be non-null and null values are skipped.
pub(crate) fn concat_ws<'a>(arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let (separator, val_li) = arg_li
    .split_first()
    .ok_or(Error::InvalidArgument("concat_ws needs a separator"))?;
  if separator.is_null() {
    return Ok(Datum::Null);
  }
  let separator = as_text(*separator)?;
  let mut out = String::new();
  let mut first = true;
  for datum in val_li {
    let Some(part) = text::datum_to_text(*datum) else {
      continue;
    };
    if !first {
      out.push_str(separator);
    }
    first = false;
    if out.len() + part.len() > MAX_RESULT {
      return Err(Error::InvalidArgument("concat_ws result is too large"));
    }
    out.push_str(&part);
  }
  Ok(Datum::Text(ctx.alloc_text(&out)))
}

/// `repeat`.
pub(crate) fn repeat<'a>(
  value: Datum<'a>,
  count: Datum<'_>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let count = as_i64(count)?;
  if count <= 0 {
    return Ok(Datum::Text(""));
  }
  let source = as_text(value)?;
  let count = usize::try_from(count).map_err(|_| Error::NumericOutOfRange("repeat count"))?;
  let total = source
    .len()
    .checked_mul(count)
    .ok_or(Error::NumericOutOfRange("repeat length"))?;
  if total > MAX_RESULT {
    return Err(Error::InvalidArgument("repeat result is too large"));
  }
  let mut out = String::with_capacity(total);
  for _ in 0..count {
    out.push_str(source);
  }
  Ok(Datum::Text(ctx.alloc_text(&out)))
}

/// `reverse`.
pub(crate) fn reverse<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let reversed: String = as_text(value)?.chars().rev().collect();
  Ok(Datum::Text(ctx.alloc_text(&reversed)))
}

/// `left`.
pub(crate) fn left<'a>(value: Datum<'a>, count: Datum<'_>) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let count = as_i64(count)?;
  let char_cnt = source.chars().count();
  let take = if count >= 0 {
    usize::try_from(count).unwrap_or(usize::MAX).min(char_cnt)
  } else {
    char_cnt.saturating_sub(usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX))
  };
  let end = text::char_offset(source, take);
  Ok(Datum::Text(&source[..end]))
}

/// `right`.
pub(crate) fn right<'a>(value: Datum<'a>, count: Datum<'_>) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let count = as_i64(count)?;
  let char_cnt = source.chars().count();
  let skip = if count >= 0 {
    char_cnt.saturating_sub(usize::try_from(count).unwrap_or(usize::MAX))
  } else {
    usize::try_from(count.unsigned_abs())
      .unwrap_or(usize::MAX)
      .min(char_cnt)
  };
  let begin = text::char_offset(source, skip);
  Ok(Datum::Text(&source[begin..]))
}

/// `btrim`, `trim`, `ltrim` and `rtrim`.
pub(crate) fn trim<'a>(
  value: Datum<'a>,
  char_set: Option<Datum<'_>>,
  left_side: bool,
  right_side: bool,
) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let custom = char_set.map(as_text).transpose()?;
  let predicate = |ch: char| match custom {
    Some(set) => set.contains(ch),
    None => ch.is_whitespace(),
  };
  let trimmed = if left_side && right_side {
    source.trim_matches(predicate)
  } else if left_side {
    source.trim_start_matches(predicate)
  } else {
    source.trim_end_matches(predicate)
  };
  Ok(Datum::Text(trimmed))
}

/// `lpad` and `rpad`.
pub(crate) fn pad<'a>(
  value: Datum<'a>,
  length: Datum<'_>,
  fill: Option<Datum<'_>>,
  on_left: bool,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let target = as_i64(length)?;
  let fill = fill.map(as_text).transpose()?.unwrap_or(" ");
  let target = usize::try_from(target.max(0)).unwrap_or(usize::MAX);
  if target > MAX_RESULT {
    return Err(Error::InvalidArgument("pad result is too large"));
  }
  let source_len = source.chars().count();
  if source_len >= target {
    let end = text::char_offset(source, target);
    return Ok(Datum::Text(ctx.alloc_text(&source[..end])));
  }
  let padding = target - source_len;
  let fill_char_cnt = fill.chars().count();
  if fill_char_cnt == 0 {
    return Ok(Datum::Text(ctx.alloc_text(source)));
  }
  let pad_byte = (padding / fill_char_cnt)
    .saturating_mul(fill.len())
    .saturating_add(text::char_offset(fill, padding % fill_char_cnt));
  let total = source.len().saturating_add(pad_byte);
  if total > MAX_RESULT {
    return Err(Error::InvalidArgument("pad result is too large"));
  }
  let mut out = String::with_capacity(total);
  if on_left {
    out.extend(fill.chars().cycle().take(padding));
    out.push_str(source);
  } else {
    out.push_str(source);
    out.extend(fill.chars().cycle().take(padding));
  }
  Ok(Datum::Text(ctx.alloc_text(&out)))
}

/// `starts_with`.
pub(crate) fn starts_with<'a>(value: Datum<'a>, prefix: Datum<'_>) -> Result<Datum<'a>> {
  Ok(Datum::Bool(as_text(value)?.starts_with(as_text(prefix)?)))
}

/// `ascii`.
pub(crate) fn ascii(value: Datum<'_>) -> Result<Datum<'_>> {
  let first = as_text(value)?.chars().next().unwrap_or('\0');
  Ok(Datum::Int4(first as i32))
}

/// `chr`.
pub(crate) fn chr<'a>(code: Datum<'_>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let code = as_i64(code)?;
  let code = u32::try_from(code).map_err(|_| Error::NumericInvalid("invalid code point"))?;
  if code == 0 {
    return Err(Error::NumericInvalid("null character not permitted"));
  }
  let ch = char::from_u32(code).ok_or(Error::NumericInvalid("invalid code point"))?;
  let mut out = String::with_capacity(4);
  out.push(ch);
  Ok(Datum::Text(ctx.alloc_text(&out)))
}
