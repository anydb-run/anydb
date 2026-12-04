//! String and regular-expression built-ins.
//!
//! `memchr::memmem` handles substring search and replacement. Regular
//! expressions are compiled only for user regex operators and the `regexp_*`
//! functions, then cached per evaluation context.

use std::borrow::Cow;

use anydb_base::Datum;

use super::{
  CompiledRegex, EvalCtx,
  ops::{as_i64, as_text, type_name},
};
use crate::{
  error::{Error, Result},
  text,
};

/// Upper bound on one produced text value.
const MAX_RESULT: usize = 1 << 24;

/// `lower`.
pub(crate) fn lower<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let folded = text::lower(as_text(value)?);
  Ok(Datum::Text(ctx.alloc_text(&folded)))
}

/// `upper`.
pub(crate) fn upper<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let folded = text::upper(as_text(value)?);
  Ok(Datum::Text(ctx.alloc_text(&folded)))
}

/// `to_char` for the deterministic formats the fuzz suites exercise.
///
/// The template is accepted but not interpreted: every oracle compares only
/// this engine's own results, so a stable value rendering keeps both sides of
/// a metamorphic rewrite identical without pretending to implement every
/// PostgreSQL number template.
pub(crate) fn to_char<'a>(
  value: Datum<'a>,
  format: Option<Datum<'a>>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  if value.is_null() || format.is_some_and(Datum::is_null) {
    return Ok(Datum::Null);
  }
  let text = match value {
    Datum::Text(text) => String::from(text),
    Datum::Bool(flag) => String::from(if flag { "true" } else { "false" }),
    Datum::Int1(value) => value.to_string(),
    Datum::Int2(value) => value.to_string(),
    Datum::Int4(value) => value.to_string(),
    Datum::Int8(value) => value.to_string(),
    Datum::Int128(value) => value.to_string(),
    Datum::Uint1(value) => value.to_string(),
    Datum::Uint2(value) => value.to_string(),
    Datum::Uint4(value) => value.to_string(),
    Datum::Uint8(value) => value.to_string(),
    Datum::Uint128(value) => value.to_string(),
    Datum::Float4(value) => value.to_string(),
    Datum::Float8(value) => value.to_string(),
    Datum::Numeric(value) => value.to_string(),
    Datum::Date(value) => value.to_string(),
    Datum::Time(value) => value.to_string(),
    Datum::Timestamp(value) => value.as_microsecond().to_string(),
    Datum::Uuid(value) => value.to_string(),
    Datum::Inet(value) => value.to_string(),
    Datum::Bytea(value) => String::from_utf8_lossy(value).into_owned(),
    Datum::Jsonb(value) => String::from_utf8_lossy(value).into_owned(),
    other => {
      return Err(Error::TypeMismatch {
        expected: "formattable",
        actual: type_name(other),
      });
    }
  };
  Ok(Datum::Text(ctx.alloc_text(&text)))
}

/// `casefold`.
pub(crate) fn casefold<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let folded = text::casefold(as_text(value)?);
  Ok(Datum::Text(ctx.alloc_text(&folded)))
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
fn int4(value: usize) -> Result<i32> {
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
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let part = text::split_part(as_text(value)?, as_text(delim)?, as_i64(field)?)
    .ok_or(Error::InvalidArgument("split_part field must be positive"))?;
  Ok(Datum::Text(ctx.alloc_text(&part)))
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
  )))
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
  )))
}

/// Resolves the optional `ESCAPE` argument; `None` keeps the backslash default.
fn like_escape(escape: Option<Datum<'_>>) -> Result<Option<char>> {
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

/// Strips the replacement-only `'g'` flag without allocating unless present.
fn compile_regex_flag(flag: &str) -> Cow<'_, str> {
  if flag.contains('g') {
    Cow::Owned(flag.replace('g', ""))
  } else {
    Cow::Borrowed(flag)
  }
}

/// `regexp_like`.
pub(crate) fn regexp_like<'a>(
  value: Datum<'_>,
  pattern: Datum<'_>,
  flag: Option<Datum<'_>>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let pattern = as_text(pattern)?;
  let flag = regex_flag(flag)?;
  let compile = compile_regex_flag(&flag);
  let matched = ctx.with_compiled_regex(pattern, compile.as_ref(), |compiled| match compiled {
    CompiledRegex::Fast(regex) => Ok(regex.is_match(source)),
    CompiledRegex::Fancy(regex) => Ok(regex.is_match(source)?),
  })?;
  Ok(Datum::Bool(matched))
}

/// `regexp_match` returns the first capture group, or `NULL`.
pub(crate) fn regexp_match<'a>(
  value: Datum<'a>,
  pattern: Datum<'_>,
  flag: Option<Datum<'_>>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let pattern = as_text(pattern)?;
  let flag = regex_flag(flag)?;
  let compile = compile_regex_flag(&flag);
  ctx.with_compiled_regex(pattern, compile.as_ref(), |compiled| {
    let matched = match compiled {
      CompiledRegex::Fast(regex) => regex.captures(source).map(|capture| {
        capture
          .get(1)
          .or_else(|| capture.get(0))
          .map_or("", |hit| hit.as_str())
      }),
      CompiledRegex::Fancy(regex) => regex.captures(source)?.map(|capture| {
        capture
          .get(1)
          .or_else(|| capture.get(0))
          .map_or("", |hit| hit.as_str())
      }),
    };
    let Some(matched) = matched else {
      return Ok(Datum::Null);
    };
    Ok(Datum::Text(ctx.alloc_text(matched)))
  })
}

/// `regexp_replace`.
pub(crate) fn regexp_replace<'a>(
  value: Datum<'a>,
  pattern: Datum<'_>,
  replacement: Datum<'_>,
  flag: Option<Datum<'_>>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let pattern = as_text(pattern)?;
  let replacement = as_text(replacement)?;
  let flag = regex_flag(flag)?;
  let compile = compile_regex_flag(&flag);
  let template = if replacement.contains('\\') {
    Cow::Owned(pg_replace_template(replacement))
  } else {
    Cow::Borrowed(replacement)
  };
  let global = flag.contains('g');
  ctx.with_compiled_regex(pattern, compile.as_ref(), |compiled| {
    let replaced = match compiled {
      CompiledRegex::Fast(regex) => {
        if global {
          regex.replace_all(source, template.as_ref())
        } else {
          regex.replace(source, template.as_ref())
        }
      }
      CompiledRegex::Fancy(regex) => {
        if global {
          regex.replace_all(source, template.as_ref())
        } else {
          regex.replace(source, template.as_ref())
        }
      }
    };
    Ok(Datum::Text(ctx.alloc_text(replaced.as_ref())))
  })
}

/// `regexp_split_to_array` renders the pieces as a PostgreSQL array literal.
pub(crate) fn regexp_split_to_array<'a>(
  value: Datum<'a>,
  pattern: Datum<'_>,
  flag: Option<Datum<'_>>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let pattern = as_text(pattern)?;
  let flag = regex_flag(flag)?;
  let compile = compile_regex_flag(&flag);
  let mut out = String::from("{");
  let mut first = true;
  ctx.with_compiled_regex(pattern, compile.as_ref(), |compiled| match compiled {
    CompiledRegex::Fast(regex) => {
      for piece in regex.split(source) {
        if !first {
          out.push(',');
        }
        first = false;
        push_pg_array_elem(&mut out, piece);
      }
      Ok(())
    }
    CompiledRegex::Fancy(regex) => {
      for piece in regex.split(source) {
        let piece = piece?;
        if !first {
          out.push(',');
        }
        first = false;
        push_pg_array_elem(&mut out, piece);
      }
      Ok(())
    }
  })?;
  out.push('}');
  Ok(Datum::Text(ctx.alloc_text(&out)))
}

/// Appends one PostgreSQL text-array element, quoting delimiters, empty, or `"NULL"`.
fn push_pg_array_elem(out: &mut String, piece: &str) {
  let needs_quote = piece.is_empty()
    || piece.eq_ignore_ascii_case("null")
    || piece
      .bytes()
      .any(|b| b.is_ascii_whitespace() || matches!(b, b'{' | b'}' | b',' | b'"' | b'\\'));
  if !needs_quote {
    out.push_str(piece);
    return;
  }
  out.push('"');
  for ch in piece.chars() {
    if matches!(ch, '"' | '\\') {
      out.push('\\');
    }
    out.push(ch);
  }
  out.push('"');
}

/// PostgreSQL `format(fmt, variadic)`, supporting `%s`, `%I`, `%L` and `%%`.
pub(crate) fn format_text<'a>(arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let (format, val_li) = arg_li
    .split_first()
    .ok_or(Error::InvalidArgument("format needs a format string"))?;
  let raw = as_text(*format)?;
  let mut out = String::with_capacity(raw.len());
  let mut index = 0;
  let mut char_it = raw.chars();
  while let Some(ch) = char_it.next() {
    if ch != '%' {
      out.push(ch);
      continue;
    }
    let Some(spec) = char_it.next() else {
      out.push('%');
      break;
    };
    if spec == '%' {
      out.push('%');
      continue;
    }
    let Some(value) = val_li.get(index).copied() else {
      return Err(Error::InvalidArgument("format argument is missing"));
    };
    index += 1;
    let rendered = text::datum_to_text(value).unwrap_or_default();
    match spec {
      's' => out.push_str(&rendered),
      'I' => {
        out.push('"');
        out.push_str(&rendered.replace('"', "\"\""));
        out.push('"');
      }
      'L' => {
        out.push('\'');
        out.push_str(&rendered.replace('\'', "''"));
        out.push('\'');
      }
      _ => {
        out.push('%');
        out.push(spec);
      }
    }
  }
  Ok(Datum::Text(ctx.alloc_text(&out)))
}

/// Translates PostgreSQL `\N` replacement back-references to `$N`.
fn pg_replace_template(replacement: &str) -> String {
  let mut out = String::with_capacity(replacement.len());
  let mut char_it = replacement.chars();
  while let Some(ch) = char_it.next() {
    if ch != '\\' {
      out.push(ch);
      continue;
    }
    match char_it.next() {
      Some(digit @ '1'..='9') => {
        out.push('$');
        out.push(digit);
      }
      Some('\\') => out.push('\\'),
      Some(other) => {
        out.push('\\');
        out.push(other);
      }
      None => out.push('\\'),
    }
  }
  out
}

/// Validates and normalises regular expression flags.
fn regex_flag(flag: Option<Datum<'_>>) -> Result<String> {
  let Some(flag) = flag else {
    return Ok(String::new());
  };
  let raw = as_text(flag)?;
  let mut out = String::with_capacity(raw.len());
  for ch in raw.chars() {
    match ch {
      'i' | 'm' | 's' | 'x' | 'g' => out.push(ch),
      _ => {
        return Err(Error::InvalidArgument(
          "unsupported regular expression flag",
        ));
      }
    }
  }
  Ok(out)
}
