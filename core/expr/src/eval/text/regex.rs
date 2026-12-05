//! One slice of the text, regular-expression and formatting built-ins.

use std::borrow::Cow;

use anydb_base::Datum;

use super::super::{CompiledRegex, EvalCtx, op::as_text};
use crate::{
  error::{Error, Result},
  text,
};

/// Strips the replacement-only `'g'` flag without allocating unless present.
pub(crate) fn compile_regex_flag(flag: &str) -> Cow<'_, str> {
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
  let template = pg_replace_template(replacement);
  let global = flag.contains('g');
  ctx.with_compiled_regex(pattern, compile.as_ref(), |compiled| {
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
        append_pg_array_elem(&mut out, piece, &mut first)?;
      }
      Ok(())
    }
    CompiledRegex::Fancy(regex) => {
      for piece in regex.split(source) {
        append_pg_array_elem(&mut out, piece?, &mut first)?;
      }
      Ok(())
    }
  })?;
  text::push_bounded(&mut out, "}")?;
  Ok(Datum::Text(ctx.alloc_text_owned(out)))
}

/// Appends one comma-separated PostgreSQL text-array element.
fn append_pg_array_elem(out: &mut String, piece: &str, first: &mut bool) -> Result<()> {
  if !*first {
    text::push_bounded(out, ",")?;
  }
  *first = false;
  push_pg_array_elem(out, piece)
}

/// Appends one PostgreSQL text-array element, quoting delimiters, empty, or `"NULL"`.
pub(crate) fn push_pg_array_elem(out: &mut String, piece: &str) -> Result<()> {
  let needs_quote = piece.is_empty()
    || piece.eq_ignore_ascii_case("null")
    || piece
      .bytes()
      .any(|b| b.is_ascii_whitespace() || matches!(b, b'{' | b'}' | b',' | b'"' | b'\\'));
  if !needs_quote {
    return text::push_bounded(out, piece);
  }
  text::push_bounded(out, "\"")?;
  for ch in piece.chars() {
    if matches!(ch, '"' | '\\') {
      text::push_bounded(out, "\\")?;
    }
    push_char(out, ch)?;
  }
  text::push_bounded(out, "\"")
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

/// Validates and normalises regular expression flags.
pub(crate) fn regex_flag(flag: Option<Datum<'_>>) -> Result<String> {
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
