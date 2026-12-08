//! Oracle string and regular-expression built-ins.

use anydb_base::Datum;
use memchr::memmem;

use super::{
  super::{
    CompiledRegex, EvalCtx,
    op::{as_i64, as_text},
  },
  req,
};
use crate::{
  error::{Error, Result},
  func::FuncId,
  text,
};

/// Evaluates the Oracle string built-ins.
pub(super) fn call<'a>(
  id: FuncId,
  arg_li: &[Datum<'a>],
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  match id {
    FuncId::Instr => instr(arg_li),
    FuncId::OracleSubstr => substr(arg_li),
    FuncId::OracleRegexpLike => regexp_like(arg_li, ctx),
    FuncId::RegexpSubstr => regexp_substr(arg_li, ctx),
    FuncId::OracleRegexpReplace => regexp_replace(arg_li, ctx),
    _ => Err(Error::InvalidArgument("not a string built-in")),
  }
}

/// `INSTR(source, needle [, pos [, occurrence]])`.
fn instr<'a>(arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let id = FuncId::Instr;
  let source = as_text(req(id, arg_li, 0)?)?;
  let needle = as_text(req(id, arg_li, 1)?)?;
  let pos = match arg_li.get(2) {
    Some(value) => as_i64(*value)?,
    None => 1,
  };
  let occurrence = match arg_li.get(3) {
    Some(value) => as_i64(*value)?,
    None => 1,
  };
  if needle.is_empty() {
    return Ok(Datum::Int4(0));
  }
  let Some(found) = instr_find(source, needle, pos, occurrence) else {
    return Ok(Datum::Int4(0));
  };
  let found = i32::try_from(found).map_err(|_| Error::NumericOutOfRange("instr position"))?;
  Ok(Datum::Int4(found))
}

/// Finds the `occurrence`-th match, honouring a signed character position.
fn instr_find(source: &str, needle: &str, pos: i64, occurrence: i64) -> Option<usize> {
  if occurrence <= 0 {
    return Some(0);
  }
  let char_cnt = source.chars().count() as i64;
  let pos = if pos == 0 { 1 } else { pos };
  let occurrence = usize::try_from(occurrence).ok()?;
  let hay = source.as_bytes();
  let part = needle.as_bytes();
  let mut seen = 0usize;
  if pos > 0 {
    let start = usize::try_from(pos - 1).ok()?;
    if start > source.chars().count() {
      return Some(0);
    }
    let mut from = text::char_offset(source, start);
    while from <= hay.len() {
      let hit = memmem::find(&hay[from..], part)? + from;
      seen += 1;
      if seen == occurrence {
        return Some(source[..hit].chars().count() + 1);
      }
      // Oracle counts overlapping occurrences, so the next search starts one
      // byte after the previous hit instead of after the whole needle.
      from = hit + 1;
    }
    Some(0)
  } else {
    let start = char_cnt.checked_add(pos)?;
    if start < 0 {
      return Some(0);
    }
    // The boundary is the start offset of the character at `start`; a needle
    // may begin there even when it extends past the boundary, so the search
    // window has to include its full width.
    let limit = text::char_offset(source, usize::try_from(start).ok()?);
    let mut end = limit.saturating_add(part.len()).min(hay.len());
    while end >= part.len() {
      let hit = memmem::rfind(&hay[..end], part)?;
      seen += 1;
      if seen == occurrence {
        return Some(source[..hit].chars().count() + 1);
      }
      // The next window must still admit a hit that overlaps the previous one,
      // so it ends one byte before the match width rather than at its start.
      end = hit + part.len() - 1;
    }
    Some(0)
  }
}

/// Oracle `SUBSTR(source, pos [, len])` with one-based and negative positions.
fn substr<'a>(arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let id = FuncId::OracleSubstr;
  let source = as_text(req(id, arg_li, 0)?)?;
  let pos = as_i64(req(id, arg_li, 1)?)?;
  let len = match arg_li.get(2) {
    Some(value) if !value.is_null() => Some(as_i64(*value)?),
    _ => None,
  };
  if len.is_some_and(|len| len <= 0) {
    // Oracle returns `NULL` for a non-positive length; the evaluator folds an
    // empty string into `NULL` under the Oracle policy.
    return Ok(Datum::Text(""));
  }
  let char_cnt = source.chars().count() as i64;
  let start = if pos > 0 {
    pos - 1
  } else if pos < 0 {
    // A negative start farther back than the string begins yields `NULL`.
    match char_cnt.checked_add(pos) {
      Some(value) if value >= 0 => value,
      _ => return Ok(Datum::Null),
    }
  } else {
    // `pos == 0` is treated as one.
    0
  };
  let start_index = usize::try_from(start).unwrap_or(usize::MAX);
  let begin = text::char_offset(source, start_index);
  let Some(len) = len else {
    return Ok(Datum::Text(&source[begin..]));
  };
  let end = start_index.saturating_add(usize::try_from(len).unwrap_or(usize::MAX));
  Ok(Datum::Text(&source[begin..text::char_offset(source, end)]))
}

/// Oracle `REGEXP_LIKE(source, pattern [, flags])`.
fn regexp_like<'a>(arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let id = FuncId::OracleRegexpLike;
  let source = req(id, arg_li, 0)?;
  if source.is_null() {
    return Ok(Datum::Null);
  }
  let source = as_text(source)?;
  let pattern = req(id, arg_li, 1)?;
  if pattern.is_null() {
    return Ok(Datum::Null);
  }
  let pattern = as_text(pattern)?;
  let flag = optional_flag(arg_li, 2)?;
  let matched = ctx.with_compiled_regex(pattern, &flag, |compiled| match compiled {
    CompiledRegex::Fast(regex) => Ok(regex.is_match(source)),
    CompiledRegex::Fancy(regex) => Ok(regex.is_match(source)?),
  })?;
  Ok(Datum::Bool(matched))
}

/// Oracle `REGEXP_SUBSTR(source, pattern [, pos [, occurrence [, flags [, subexpr]]]])`.
fn regexp_substr<'a>(arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let id = FuncId::RegexpSubstr;
  let source = req(id, arg_li, 0)?;
  if source.is_null() {
    return Ok(Datum::Null);
  }
  let source = as_text(source)?;
  let pattern = req(id, arg_li, 1)?;
  if pattern.is_null() {
    return Ok(Datum::Null);
  }
  let pattern = as_text(pattern)?;
  let Some(pos) = strict_i64(arg_li, 2, 1)? else {
    return Ok(Datum::Null);
  };
  let Some(occurrence) = strict_i64(arg_li, 3, 1)? else {
    return Ok(Datum::Null);
  };
  let flag = optional_flag(arg_li, 4)?;
  let subexpr = optional_i64(arg_li, 5, 0)?;
  if occurrence <= 0 {
    return Ok(Datum::Null);
  }
  let slice = source_slice(source, pos);
  let occurrence = usize::try_from(occurrence).unwrap_or(usize::MAX);
  let subexpr = usize::try_from(subexpr).unwrap_or(0);
  ctx.with_compiled_regex(pattern, &flag, |compiled| {
    nth_capture(compiled, slice, occurrence, subexpr, ctx)
  })
}

/// Oracle `REGEXP_REPLACE(source, pattern [, replacement [, pos [, occurrence [, flags]]]])`.
fn regexp_replace<'a>(arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let id = FuncId::OracleRegexpReplace;
  let source = req(id, arg_li, 0)?;
  if source.is_null() {
    return Ok(Datum::Null);
  }
  let source = as_text(source)?;
  let pattern = req(id, arg_li, 1)?;
  if pattern.is_null() {
    return Ok(Datum::Null);
  }
  let pattern = as_text(pattern)?;
  // The replacement is optional and a `NULL` replacement deletes the match.
  let replacement = match arg_li.get(2) {
    Some(value) if !value.is_null() => as_text(*value)?,
    _ => "",
  };
  let Some(pos) = strict_i64(arg_li, 3, 1)? else {
    return Ok(Datum::Null);
  };
  let Some(occurrence) = strict_i64(arg_li, 4, 0)? else {
    return Ok(Datum::Null);
  };
  let flag = optional_flag(arg_li, 5)?;
  let template = replace_template(replacement);
  let skip = text::char_offset(
    source,
    usize::try_from(pos.saturating_sub(1).max(0)).unwrap_or(0),
  );
  // `0` replaces every match; a positive value replaces only that occurrence.
  let occurrence = usize::try_from(occurrence.max(0)).unwrap_or(0);
  let out = ctx.with_compiled_regex(pattern, &flag, |compiled| {
    replace_matches(compiled, source, &template, skip, occurrence)
  })?;
  Ok(Datum::Text(ctx.alloc_text_owned(out)))
}

/// Returns the `occurrence`-th capture group of one slice.
fn nth_capture<'a>(
  compiled: &CompiledRegex,
  source: &'a str,
  occurrence: usize,
  subexpr: usize,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let mut seen = 0usize;
  match compiled {
    CompiledRegex::Fast(regex) => {
      for caps in regex.captures_iter(source) {
        seen += 1;
        if seen == occurrence {
          return Ok(caps.get(subexpr).map_or(Datum::Null, |hit| {
            Datum::Text(ctx.alloc_text_owned(hit.as_str().to_owned()))
          }));
        }
      }
    }
    CompiledRegex::Fancy(regex) => {
      for caps in regex.captures_iter(source) {
        let caps = caps?;
        seen += 1;
        if seen == occurrence {
          return Ok(caps.get(subexpr).map_or(Datum::Null, |hit| {
            Datum::Text(ctx.alloc_text_owned(hit.as_str().to_owned()))
          }));
        }
      }
    }
  }
  Ok(Datum::Null)
}

/// Applies one replacement template to the chosen matches.
///
/// Matching runs on `source[skip..]`, so `pos > 1` starts the search exactly at
/// `pos` instead of discarding matches that begin before it while missing a
/// match that begins there. `occurrence` is `0` to replace every match, or the
/// one-based index of the single match to replace.
fn replace_matches(
  compiled: &CompiledRegex,
  source: &str,
  template: &str,
  skip: usize,
  occurrence: usize,
) -> Result<String> {
  let (head, tail) = source.split_at(skip.min(source.len()));
  let mut out = String::with_capacity(source.len());
  text::push_bounded(&mut out, head)?;
  let mut last = 0usize;
  let mut seen = 0usize;
  match compiled {
    CompiledRegex::Fast(regex) => {
      for caps in regex.captures_iter(tail) {
        let Some(whole) = caps.get(0) else {
          continue;
        };
        seen += 1;
        if occurrence != 0 && seen != occurrence {
          continue;
        }
        text::push_bounded(&mut out, &tail[last..whole.start()])?;
        let mut piece = String::new();
        caps.expand(template, &mut piece);
        text::push_bounded(&mut out, &piece)?;
        last = whole.end();
        if occurrence != 0 {
          break;
        }
      }
    }
    CompiledRegex::Fancy(regex) => {
      for caps in regex.captures_iter(tail) {
        let caps = caps?;
        let Some(whole) = caps.get(0) else {
          continue;
        };
        seen += 1;
        if occurrence != 0 && seen != occurrence {
          continue;
        }
        text::push_bounded(&mut out, &tail[last..whole.start()])?;
        let mut piece = String::new();
        caps.expand(template, &mut piece);
        text::push_bounded(&mut out, &piece)?;
        last = whole.end();
        if occurrence != 0 {
          break;
        }
      }
    }
  }
  text::push_bounded(&mut out, &tail[last..])?;
  Ok(out)
}

/// Clamps a one-based character position into a byte slice.
fn source_slice(source: &str, pos: i64) -> &str {
  if pos <= 1 {
    return source;
  }
  let index = usize::try_from(pos - 1).unwrap_or(usize::MAX);
  &source[text::char_offset(source, index)..]
}

/// Reads an optional integer argument with a default.
fn optional_i64(arg_li: &[Datum<'_>], index: usize, default: i64) -> Result<i64> {
  match arg_li.get(index) {
    Some(value) if !value.is_null() => as_i64(*value),
    _ => Ok(default),
  }
}

/// Reads a positional argument that turns the whole call into `NULL` when it
/// is explicitly passed as `NULL`.
fn strict_i64(arg_li: &[Datum<'_>], index: usize, default: i64) -> Result<Option<i64>> {
  match arg_li.get(index) {
    Some(value) if value.is_null() => Ok(None),
    Some(value) => Ok(Some(as_i64(*value)?)),
    None => Ok(Some(default)),
  }
}

/// Reads an optional Oracle match flag string.
fn optional_flag(arg_li: &[Datum<'_>], index: usize) -> Result<String> {
  match arg_li.get(index) {
    Some(value) if !value.is_null() => oracle_flag(as_text(*value)?),
    _ => Ok(String::new()),
  }
}

/// Translates Oracle match flags to the shared regex flag letters.
fn oracle_flag(raw: &str) -> Result<String> {
  let mut case_insensitive = false;
  let mut multiline = false;
  let mut dot_newline = false;
  let mut extended = false;
  for byte in raw.bytes() {
    match byte {
      b'i' | b'I' => case_insensitive = true,
      b'c' | b'C' => case_insensitive = false,
      b'm' | b'M' => multiline = true,
      b'n' | b'N' => dot_newline = true,
      b'x' | b'X' => extended = true,
      _ => {
        return Err(Error::InvalidArgument(
          "unsupported regular expression flag",
        ));
      }
    }
  }
  let mut out = String::new();
  if case_insensitive {
    out.push('i');
  }
  if multiline {
    out.push('m');
  }
  if dot_newline {
    out.push('s');
  }
  if extended {
    out.push('x');
  }
  Ok(out)
}

/// Translates Oracle replacement backreferences into the shared syntax.
fn replace_template(replacement: &str) -> String {
  let mut out = String::with_capacity(replacement.len() + 8);
  let mut iter = replacement.chars();
  while let Some(ch) = iter.next() {
    if ch == '$' {
      // A literal dollar must not be read as an expansion sigil.
      out.push_str("$$");
      continue;
    }
    if ch != '\\' {
      out.push(ch);
      continue;
    }
    match iter.next() {
      Some(digit @ '0'..='9') => {
        out.push_str("${");
        out.push(digit);
        out.push('}');
      }
      Some('\\') => out.push('\\'),
      Some('&') => out.push_str("${0}"),
      Some('$') => {
        // A dollar behind a backslash is still literal for `expand`.
        out.push('\\');
        out.push_str("$$");
      }
      Some(other) => {
        out.push('\\');
        out.push(other);
      }
      None => out.push('\\'),
    }
  }
  out
}
