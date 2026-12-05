//! One slice of the text, regular-expression and formatting built-ins.

use core::str::from_utf8;

use anydb_base::Datum;
use sha2::{Digest, Sha224, Sha256, Sha384, Sha512};

use super::super::{
  EvalCtx,
  op::{as_i64, as_text},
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

/// Decodes standard base64, ignoring whitespace.
///
/// Padding must sit only at the end, may not exceed two characters, and the
/// unused low bits of the final sextet must be zero; anything after `=` is
/// rejected so a truncated or spliced payload cannot decode silently.
pub(crate) fn base64_decode(body: &str) -> Option<Vec<u8>> {
  let mut out = Vec::with_capacity(body.len() * 3 / 4);
  let mut buf = 0u32;
  let mut bit_cnt = 0u8;
  let mut data_cnt = 0usize;
  let mut padding = 0u8;
  for byte in body.bytes() {
    if byte.is_ascii_whitespace() {
      continue;
    }
    if byte == b'=' {
      padding = padding.checked_add(1)?;
      if padding > 2 {
        return None;
      }
      continue;
    }
    // A data byte after padding means the `=` was not a suffix.
    if padding != 0 {
      return None;
    }
    let value = match byte {
      b'A'..=b'Z' => byte - b'A',
      b'a'..=b'z' => byte - b'a' + 26,
      b'0'..=b'9' => byte - b'0' + 52,
      b'+' => 62,
      b'/' => 63,
      _ => return None,
    };
    buf = (buf << 6) | u32::from(value);
    bit_cnt += 6;
    data_cnt += 1;
    if bit_cnt >= 8 {
      bit_cnt -= 8;
      out.push((buf >> bit_cnt) as u8);
      buf &= (1 << bit_cnt) - 1;
    }
  }
  let rem = data_cnt % 4;
  if rem == 1 {
    return None;
  }
  if padding != 0 {
    if (data_cnt + usize::from(padding)) % 4 != 0 {
      return None;
    }
    if usize::from(padding) != (4 - rem) % 4 {
      return None;
    }
  }
  if buf != 0 {
    return None;
  }
  Some(out)
}

/// `to_hex(bigint)` renders the unsigned two's-complement hexadecimal form,
/// matching PostgreSQL's handling of negative inputs.
pub(crate) fn to_hex<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  if value.is_null() {
    return Ok(Datum::Null);
  }
  let text = hex_u64(as_i64(value)? as u64);
  Ok(Datum::Text(ctx.alloc_text_owned(text)))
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
  if replaced.len() > MAX_RESULT {
    return Err(Error::InvalidArgument("replace result is too large"));
  }
  Ok(Datum::Text(ctx.alloc_text_owned(replaced)))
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
  let mut char_it = as_text(escape)?.chars();
  let first = char_it.next();
  if first.is_some() && char_it.next().is_some() {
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
      let total = out
        .len()
        .checked_add(part.len())
        .ok_or_else(|| Error::InvalidArgument("concat result is too large"))?;
      if total > MAX_RESULT {
        return Err(Error::InvalidArgument("concat result is too large"));
      }
      out.push_str(&part);
    }
  }
  Ok(Datum::Text(ctx.alloc_text_owned(out)))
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
      let with_sep = out
        .len()
        .checked_add(separator.len())
        .ok_or_else(|| Error::InvalidArgument("concat_ws result is too large"))?;
      if with_sep > MAX_RESULT {
        return Err(Error::InvalidArgument("concat_ws result is too large"));
      }
      out.push_str(separator);
    }
    first = false;
    let total = out
      .len()
      .checked_add(part.len())
      .ok_or_else(|| Error::InvalidArgument("concat_ws result is too large"))?;
    if total > MAX_RESULT {
      return Err(Error::InvalidArgument("concat_ws result is too large"));
    }
    out.push_str(&part);
  }
  Ok(Datum::Text(ctx.alloc_text_owned(out)))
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
  Ok(Datum::Text(ctx.alloc_text_owned(out)))
}

/// `reverse`.
pub(crate) fn reverse<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let reversed: String = as_text(value)?.chars().rev().collect();
  Ok(Datum::Text(ctx.alloc_text_owned(reversed)))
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
  Ok(Datum::Text(ctx.alloc_text_owned(out)))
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
  Ok(Datum::Text(ctx.alloc_text_owned(out)))
}

/// `encode(bytea, format)` for `hex`, `base64` and `escape`.
pub(crate) fn encode<'a>(
  value: Datum<'a>,
  format: Datum<'_>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let raw = as_bytea(value)?;
  let text = match as_text(format)?.to_ascii_lowercase().as_str() {
    "hex" => hex_encode(raw),
    "base64" => base64_encode(raw),
    "escape" => escape_encode(raw),
    _ => return Err(Error::InvalidArgument("unrecognized encoding")),
  };
  Ok(Datum::Text(ctx.alloc_text_owned(text)))
}

/// Renders one unsigned integer as minimal lowercase hexadecimal.
fn hex_u64(mut value: u64) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  if value == 0 {
    return String::from("0");
  }
  let mut digit_li = [0_u8; 16];
  let mut pos = 16;
  while value != 0 {
    pos -= 1;
    digit_li[pos] = HEX[(value & 0xf) as usize];
    value >>= 4;
  }
  let mut out = String::with_capacity(16 - pos);
  for byte in &digit_li[pos..] {
    out.push(char::from(*byte));
  }
  out
}

fn hex_encode(raw: &[u8]) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(raw.len() * 2);
  for &byte in raw {
    out.push(HEX[(byte >> 4) as usize] as char);
    out.push(HEX[(byte & 0x0f) as usize] as char);
  }
  out
}

fn base64_encode(raw: &[u8]) -> String {
  const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut out = String::with_capacity(raw.len().div_ceil(3) * 4);
  for chunk in raw.chunks(3) {
    let first = u32::from(chunk[0]);
    let second = chunk.get(1).copied().map_or(0, u32::from);
    let third = chunk.get(2).copied().map_or(0, u32::from);
    let bit_word = (first << 16) | (second << 8) | third;
    out.push(TABLE[((bit_word >> 18) & 0x3f) as usize] as char);
    out.push(TABLE[((bit_word >> 12) & 0x3f) as usize] as char);
    out.push(if chunk.len() > 1 {
      TABLE[((bit_word >> 6) & 0x3f) as usize] as char
    } else {
      '='
    });
    out.push(if chunk.len() > 2 {
      TABLE[(bit_word & 0x3f) as usize] as char
    } else {
      '='
    });
  }
  out
}

fn escape_encode(raw: &[u8]) -> String {
  let mut out = String::with_capacity(raw.len() * 2);
  for &byte in raw {
    if byte == b'\\' {
      out.push_str("\\\\");
    } else if (0x20..=0x7e).contains(&byte) {
      out.push(char::from(byte));
    } else {
      out.push('\\');
      out.push(char::from(b'0' + (byte >> 6)));
      out.push(char::from(b'0' + ((byte >> 3) & 0x7)));
      out.push(char::from(b'0' + (byte & 0x7)));
    }
  }
  out
}

fn encoding_name(raw: &str) -> String {
  raw.trim().to_ascii_uppercase().replace('-', "_")
}

/// `convert_to(text, dest_encoding)`.
pub(crate) fn convert_to<'a>(
  value: Datum<'a>,
  encoding: Datum<'_>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let text = as_text(value)?;
  let enc = encoding_name(as_text(encoding)?);
  let raw = match enc.as_str() {
    "UTF8" | "UTF_8" | "UNICODE" | "SQL_ASCII" => text.as_bytes().to_vec(),
    "LATIN1" | "ISO8859_1" | "ISO_8859_1" => {
      let mut out = Vec::with_capacity(text.len());
      for ch in text.chars() {
        let byte = u8::try_from(u32::from(ch))
          .map_err(|_| Error::InvalidArgument("character cannot be converted to LATIN1"))?;
        out.push(byte);
      }
      out
    }
    _ => return Err(Error::InvalidArgument("unsupported conversion encoding")),
  };
  Ok(Datum::Bytea(ctx.alloc_raw(&raw)))
}

/// `convert_from(bytea, src_encoding)`.
pub(crate) fn convert_from<'a>(
  value: Datum<'a>,
  encoding: Datum<'_>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let raw = as_bytea(value)?;
  let enc = encoding_name(as_text(encoding)?);
  let text = match enc.as_str() {
    "UTF8" | "UTF_8" | "UNICODE" => from_utf8(raw)
      .map_err(|_| Error::InvalidArgument("invalid UTF8 byte sequence"))?
      .to_owned(),
    "SQL_ASCII" => String::from_utf8_lossy(raw).into_owned(),
    "LATIN1" | "ISO8859_1" | "ISO_8859_1" => raw.iter().map(|&byte| char::from(byte)).collect(),
    _ => return Err(Error::InvalidArgument("unsupported conversion encoding")),
  };
  Ok(Datum::Text(ctx.alloc_text_owned(text)))
}

fn as_bytea<'a>(value: Datum<'a>) -> Result<&'a [u8]> {
  match value {
    Datum::Bytea(raw) => Ok(raw),
    other => Err(Error::TypeMismatch {
      expected: "bytea",
      actual: super::super::type_name(other),
    }),
  }
}

/// `sha224(bytea)`.
pub(crate) fn sha224<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let out = Sha224::digest(as_bytea(value)?);
  Ok(Datum::Bytea(ctx.alloc_raw(out.as_slice())))
}

/// `sha256(bytea)`.
pub(crate) fn sha256<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let out = Sha256::digest(as_bytea(value)?);
  Ok(Datum::Bytea(ctx.alloc_raw(out.as_slice())))
}

/// `sha384(bytea)`.
pub(crate) fn sha384<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let out = Sha384::digest(as_bytea(value)?);
  Ok(Datum::Bytea(ctx.alloc_raw(out.as_slice())))
}

/// `sha512(bytea)`.
pub(crate) fn sha512<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let out = Sha512::digest(as_bytea(value)?);
  Ok(Datum::Bytea(ctx.alloc_raw(out.as_slice())))
}
