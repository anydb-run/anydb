//! One slice of the text, regular-expression and formatting built-ins.

use anydb_base::{Datum, SqlArrayBuilder};
use anydb_spi_type::SqlType;

use super::super::{CompiledRegex, EvalCtx, op::as_text};
use crate::{
  error::{Error, Result},
  text,
};

/// `regexp_like`.
pub(crate) fn regexp_like<'a>(
  value: Datum<'_>,
  pattern: Datum<'_>,
  flag: Option<Datum<'_>>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let pattern = as_text(pattern)?;
  let (flag, _) = regex_flag(flag)?;
  let matched = ctx.with_compiled_regex(pattern, flag, |compiled| match compiled {
    CompiledRegex::Fast(regex) => Ok(regex.is_match(source)),
    CompiledRegex::Fancy(regex) => Ok(regex.is_match(source)?),
  })?;
  Ok(Datum::Bool(matched))
}

/// `regexp_match` returns one text array of capture groups, or `NULL`.
pub(crate) fn regexp_match<'a>(
  value: Datum<'a>,
  pattern: Datum<'_>,
  flag: Option<Datum<'_>>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let pattern = as_text(pattern)?;
  let (flag, _) = regex_flag(flag)?;
  ctx.with_compiled_regex(pattern, flag, |compiled| {
    let group_li = match compiled {
      CompiledRegex::Fast(regex) => regex
        .captures(source)
        .map(|capture| collect_groups(&capture)),
      CompiledRegex::Fancy(regex) => regex
        .captures(source)?
        .map(|capture| collect_groups(&capture)),
    };
    let Some(group_li) = group_li else {
      return Ok(Datum::Null);
    };
    let mut builder =
      SqlArrayBuilder::with_capacity(SqlType::Text, group_li.len(), true, source.len())?;
    for group in group_li {
      match group {
        Some(text) => builder.push_datum(Datum::Text(text))?,
        None => builder.push_null()?,
      }
    }
    let array = builder.finish()?;
    ctx
      .alloc_array(array.as_bytes())
      .map(Datum::Array)
      .ok_or(Error::InvalidArgument("corrupt regexp_match array"))
  })
}

/// Collects the capture groups of one match in PostgreSQL order.
fn collect_groups<'m>(capture: &impl CaptureGroups<'m>) -> Vec<Option<&'m str>> {
  (1..capture.group_len())
    .map(|index| capture.group(index))
    .collect()
}

/// Returns the first capture group when present, or the whole match otherwise.
fn extract_substring<'m>(capture: &impl CaptureGroups<'m>) -> Option<&'m str> {
  if capture.group_len() > 1 {
    capture.group(1)
  } else {
    capture.group(0)
  }
}

/// PostgreSQL `substring(string FROM pattern)` regex overload.
pub(crate) fn pg_substring_regex<'a>(
  value: Datum<'a>,
  pattern: Datum<'_>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let pattern = as_text(pattern)?;
  ctx.with_compiled_regex(pattern, "", |compiled| {
    let hit = match compiled {
      CompiledRegex::Fast(regex) => regex
        .captures(source)
        .and_then(|capture| extract_substring(&capture)),
      CompiledRegex::Fancy(regex) => regex
        .captures(source)?
        .and_then(|capture| extract_substring(&capture)),
    };
    Ok(hit.map_or(Datum::Null, Datum::Text))
  })
}

/// Capture access shared by the two regex engines.
trait CaptureGroups<'m> {
  /// Number of groups including the whole match.
  fn group_len(&self) -> usize;

  /// Text of one group, or `None` when it did not participate.
  fn group(&self, index: usize) -> Option<&'m str>;
}

impl<'m> CaptureGroups<'m> for regex::Captures<'m> {
  fn group_len(&self) -> usize {
    self.len()
  }

  fn group(&self, index: usize) -> Option<&'m str> {
    self.get(index).map(|hit| hit.as_str())
  }
}

impl<'m> CaptureGroups<'m> for fancy_regex::Captures<'m, str> {
  fn group_len(&self) -> usize {
    self.len()
  }

  fn group(&self, index: usize) -> Option<&'m str> {
    self.get(index).map(|hit| hit.as_str())
  }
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
  let (flag, global) = regex_flag(flag)?;
  let template = pg_replace_template(replacement);
  ctx.with_compiled_regex(pattern, flag, |compiled| {
    let replaced = match compiled {
      CompiledRegex::Fast(regex) => replace_fast(regex, source, &template, global)?,
      CompiledRegex::Fancy(regex) => replace_fancy(regex, source, &template, global)?,
    };
    Ok(Datum::Text(ctx.alloc_text_owned(replaced)))
  })
}

/// Applies one replacement match by match, bounding the output as it grows.
fn replace_fast(
  regex: &regex::Regex,
  source: &str,
  template: &str,
  global: bool,
) -> Result<String> {
  let mut out = String::with_capacity(source.len());
  let mut piece = String::new();
  let mut last = 0;
  for capture in regex.captures_iter(source) {
    let Some(whole) = capture.get(0) else {
      continue;
    };
    text::push_bounded(&mut out, &source[last..whole.start()])?;
    piece.clear();
    capture.expand(template, &mut piece);
    text::push_bounded(&mut out, &piece)?;
    last = whole.end();
    if !global {
      break;
    }
  }
  text::push_bounded(&mut out, &source[last..])?;
  Ok(out)
}

/// Backtracking-engine counterpart of [`replace_fast`].
fn replace_fancy(
  regex: &fancy_regex::Regex,
  source: &str,
  template: &str,
  global: bool,
) -> Result<String> {
  let mut out = String::with_capacity(source.len());
  let mut piece = String::new();
  let mut last = 0;
  for capture in regex.captures_iter(source) {
    let capture = capture?;
    let Some(whole) = capture.get(0) else {
      continue;
    };
    text::push_bounded(&mut out, &source[last..whole.start()])?;
    piece.clear();
    capture.expand(template, &mut piece);
    text::push_bounded(&mut out, &piece)?;
    last = whole.end();
    if !global {
      break;
    }
  }
  text::push_bounded(&mut out, &source[last..])?;
  Ok(out)
}

/// `regexp_split_to_array` returns the pieces as a text array.
pub(crate) fn regexp_split_to_array<'a>(
  value: Datum<'a>,
  pattern: Datum<'_>,
  flag: Option<Datum<'_>>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let source = as_text(value)?;
  let pattern = as_text(pattern)?;
  let (flag, _) = regex_flag(flag)?;
  let piece_li = ctx.with_compiled_regex(pattern, flag, |compiled| match compiled {
    CompiledRegex::Fast(regex) => Ok(regex.split(source).collect::<Vec<_>>()),
    CompiledRegex::Fancy(regex) => {
      let mut out = Vec::new();
      for piece in regex.split(source) {
        out.push(piece?);
      }
      Ok(out)
    }
  })?;
  let mut builder =
    SqlArrayBuilder::with_capacity(SqlType::Text, piece_li.len(), false, source.len())?;
  for piece in &piece_li {
    builder.push_datum(Datum::Text(piece))?;
  }
  let array = builder.finish()?;
  ctx
    .alloc_array(array.as_bytes())
    .map(Datum::Array)
    .ok_or(Error::InvalidArgument("corrupt regexp_split array"))
}

/// Appends one character while enforcing the result bound.
fn push_char(out: &mut String, ch: char) -> Result<()> {
  let mut buf = [0_u8; 4];
  text::push_bounded(out, ch.encode_utf8(&mut buf))
}

/// Appends `value` quoted with `quote`, doubling embedded quote characters.
fn push_quoted(out: &mut String, value: &str, quote: char) -> Result<()> {
  push_char(out, quote)?;
  for ch in value.chars() {
    if ch == quote {
      push_char(out, quote)?;
    }
    push_char(out, ch)?;
  }
  push_char(out, quote)
}

/// PostgreSQL `format(fmt, variadic)`, supporting `%s`, `%I`, `%L` and `%%`.
pub(crate) fn format_text<'a>(arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let (format, val_li) = arg_li
    .split_first()
    .ok_or(Error::InvalidArgument("format needs a format string"))?;
  if format.is_null() {
    return Ok(Datum::Null);
  }
  let raw = as_text(*format)?;
  let mut out = String::with_capacity(raw.len());
  let mut index = 0;
  let mut char_it = raw.chars();
  while let Some(ch) = char_it.next() {
    if ch != '%' {
      push_char(&mut out, ch)?;
      continue;
    }
    let Some(spec) = char_it.next() else {
      push_char(&mut out, '%')?;
      break;
    };
    if spec == '%' {
      push_char(&mut out, '%')?;
      continue;
    }
    if !matches!(spec, 's' | 'I' | 'L') {
      return Err(Error::InvalidArgument(
        "unrecognized format() type specifier",
      ));
    }
    // Only a consumed specifier advances the argument cursor.
    let Some(value) = val_li.get(index).copied() else {
      return Err(Error::InvalidArgument("format argument is missing"));
    };
    index += 1;
    match spec {
      's' => {
        if let Some(rendered) = text::datum_to_text(value) {
          text::push_bounded(&mut out, &rendered)?;
        }
      }
      'I' => {
        let rendered = text::datum_to_text(value).ok_or(Error::InvalidArgument(
          "format %I requires a non-null argument",
        ))?;
        push_quoted(&mut out, &rendered, '"')?;
      }
      'L' => match text::datum_to_text(value) {
        None => text::push_bounded(&mut out, "NULL")?,
        Some(rendered) => push_quoted(&mut out, &rendered, '\'')?,
      },
      _ => {
        return Err(Error::InvalidArgument(
          "unrecognized format() type specifier",
        ));
      }
    }
  }
  Ok(Datum::Text(ctx.alloc_text_owned(out)))
}

/// Translates a PostgreSQL replacement string into the `regex` crate syntax.
///
/// A literal `$` becomes `$$`; `\1`..`\9` become `${n}`; `\&` becomes the
/// whole match `${0}`. Only one digit follows a backslash, so `\10` is group 1
/// followed by a literal `0`.
pub(crate) fn pg_replace_template(replacement: &str) -> String {
  let mut out = String::with_capacity(replacement.len() + 8);
  let mut char_it = replacement.chars();
  while let Some(ch) = char_it.next() {
    match ch {
      '$' => out.push_str("$$"),
      '\\' => match char_it.next() {
        Some(digit @ '1'..='9') => {
          out.push_str("${");
          out.push(digit);
          out.push('}');
        }
        Some('&') => out.push_str("${0}"),
        Some('\\') => out.push('\\'),
        Some(other) => {
          out.push('\\');
          out.push(other);
        }
        None => out.push('\\'),
      },
      other => out.push(other),
    }
  }
  out
}

/// Validates regular expression flags in place, returning the borrowed text and
/// whether the replacement-only `'g'` flag is present.
pub(crate) fn regex_flag<'a>(flag: Option<Datum<'a>>) -> Result<(&'a str, bool)> {
  let Some(flag) = flag else {
    return Ok(("", false));
  };
  let raw = as_text(flag)?;
  let mut global = false;
  for byte in raw.bytes() {
    match byte {
      b'i' | b'm' | b's' | b'x' => {}
      b'g' => global = true,
      _ => {
        return Err(Error::InvalidArgument(
          "unsupported regular expression flag",
        ));
      }
    }
  }
  Ok((raw, global))
}
