//! One slice of the text, regular-expression and formatting built-ins.

use std::borrow::Cow;

use anydb_base::Datum;

use super::{
  super::{CompiledRegex, EvalCtx, op::as_text},
  basic::MAX_RESULT,
};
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
      CompiledRegex::Fast(regex) => {
        if global {
          regex.replace_all(source, template.as_str())
        } else {
          regex.replace(source, template.as_str())
        }
      }
      CompiledRegex::Fancy(regex) => {
        if global {
          regex.replace_all(source, template.as_str())
        } else {
          regex.replace(source, template.as_str())
        }
      }
    };
    let replaced = replaced.as_ref();
    if replaced.len() > MAX_RESULT {
      return Err(Error::InvalidArgument("regexp_replace result is too large"));
    }
    Ok(Datum::Text(ctx.alloc_text(replaced)))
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
  Ok(Datum::Text(ctx.alloc_text_owned(out)))
}

/// Appends one PostgreSQL text-array element, quoting delimiters, empty, or `"NULL"`.
pub(crate) fn push_pg_array_elem(out: &mut String, piece: &str) {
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
  if format.is_null() {
    return Ok(Datum::Null);
  }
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
          out.push_str(&rendered);
        }
      }
      'I' => {
        let rendered = text::datum_to_text(value).ok_or(Error::InvalidArgument(
          "format %I requires a non-null argument",
        ))?;
        out.push('"');
        out.push_str(&rendered.replace('"', "\"\""));
        out.push('"');
      }
      'L' => match text::datum_to_text(value) {
        None => out.push_str("NULL"),
        Some(rendered) => {
          out.push('\'');
          out.push_str(&rendered.replace('\'', "''"));
          out.push('\'');
        }
      },
      _ => {
        return Err(Error::InvalidArgument(
          "unrecognized format() type specifier",
        ));
      }
    }
  }
  if out.len() > MAX_RESULT {
    return Err(Error::InvalidArgument("format result is too large"));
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
