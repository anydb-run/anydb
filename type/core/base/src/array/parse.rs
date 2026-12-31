//! PostgreSQL array literal tokenizer.

use hipstr::LocalHipStr;

use super::MAX_ARRAY_DIM;
use crate::error::Error;

/// Tokenized PostgreSQL array literal representation `{...}`.
pub struct ParsedArrayText {
  /// Dimension sizes outer-to-inner.
  pub dim_li: Vec<i32>,
  /// Dimension lower bounds (default `1`).
  pub lbound_li: Vec<i32>,
  /// Flattened elements in row-major order (`None` = SQL `NULL`).
  pub item_li: Vec<Option<LocalHipStr<'static>>>,
}

/// Parses a PostgreSQL array literal string `{...}` into tokens and dimensions.
///
/// The scan works directly on `&str` with a byte cursor: ASCII delimiters never
/// occur inside a multi-byte UTF-8 sequence, so no per-element UTF-8
/// revalidation is needed and a literal of length `N` is scanned in `O(N)`.
pub fn parse_array_text(raw: &str) -> Result<ParsedArrayText, Error> {
  let trimmed = raw.trim();
  let mut rest = trimmed;
  let mut bound_li: Vec<(i32, i32)> = Vec::new();
  if rest.starts_with('[') {
    while rest.starts_with('[') {
      if bound_li.len() >= MAX_ARRAY_DIM {
        return Err(Error::LimitExceeded("array exceeds maximum dimensionality"));
      }
      let close = rest
        .find(']')
        .ok_or(Error::InvalidText("unterminated array dimension prefix"))?;
      let bound = &rest[1..close];
      let (lo, hi) = bound
        .split_once(':')
        .ok_or(Error::InvalidText("invalid array bound syntax"))?;
      let lo_val: i32 = lo
        .trim()
        .parse()
        .map_err(|_| Error::InvalidText("invalid array lower bound"))?;
      let hi_val: i32 = hi
        .trim()
        .parse()
        .map_err(|_| Error::InvalidText("invalid array upper bound"))?;
      bound_li.push((lo_val, hi_val));
      rest = &rest[close + 1..];
    }
    rest = rest
      .strip_prefix('=')
      .ok_or(Error::InvalidText("missing '=' after array bounds"))?
      .trim_start();
  }
  if is_empty_literal(rest) {
    if !bound_li.is_empty() {
      return Err(Error::InvalidText(
        "non-empty array bounds cannot describe an empty literal",
      ));
    }
    return Ok(ParsedArrayText {
      dim_li: Vec::new(),
      lbound_li: Vec::new(),
      item_li: Vec::new(),
    });
  }
  let raw_buf = rest.as_bytes();
  let mut cursor = 0_usize;
  let mut dim_li: Vec<Option<usize>> = Vec::new();
  let mut item_li = Vec::new();
  let mut leaf_depth = None;
  parse_group(
    rest,
    &mut cursor,
    0,
    &mut leaf_depth,
    &mut dim_li,
    &mut item_li,
  )?;
  while cursor < raw_buf.len() && raw_buf[cursor].is_ascii_whitespace() {
    cursor += 1;
  }
  if cursor != raw_buf.len() {
    return Err(Error::InvalidText("trailing bytes after array literal"));
  }
  let dim_li: Vec<i32> = dim_li
    .into_iter()
    .map(|opt| opt.and_then(|value| i32::try_from(value).ok()))
    .collect::<Option<Vec<i32>>>()
    .ok_or(Error::LimitExceeded("array dimension size overflow"))?;
  let lbound_li = if bound_li.is_empty() {
    vec![1; dim_li.len()]
  } else {
    if bound_li.len() != dim_li.len() {
      return Err(Error::InvalidText("array dimension prefix mismatch"));
    }
    let mut lbound_li = Vec::with_capacity(dim_li.len());
    for (&(lo, hi), &dim_len) in bound_li.iter().zip(dim_li.iter()) {
      // PostgreSQL requires `hi = lo + dim_len - 1`; using `i64` keeps an
      // extreme bound from overflowing.
      if i64::from(hi) != i64::from(lo) + i64::from(dim_len) - 1 {
        return Err(Error::InvalidText(
          "array dimensions do not match the declared bounds",
        ));
      }
      lbound_li.push(lo);
    }
    lbound_li
  };
  Ok(ParsedArrayText {
    dim_li,
    lbound_li,
    item_li,
  })
}

/// Whether `text` is an empty array literal, treating `{ }` like `{}`.
fn is_empty_literal(text: &str) -> bool {
  text
    .strip_prefix('{')
    .and_then(|inner| inner.strip_suffix('}'))
    .is_some_and(|inner| inner.trim().is_empty())
}

fn parse_group(
  text: &str,
  cursor: &mut usize,
  depth: usize,
  leaf_depth: &mut Option<usize>,
  dim_li: &mut Vec<Option<usize>>,
  out: &mut Vec<Option<LocalHipStr<'static>>>,
) -> Result<(), Error> {
  if depth >= MAX_ARRAY_DIM {
    return Err(Error::LimitExceeded("array exceeds maximum dimensionality"));
  }
  let raw = text.as_bytes();
  if raw.get(*cursor).copied() != Some(b'{') {
    return Err(Error::InvalidText("expected '{' in array literal"));
  }
  *cursor += 1;
  if dim_li.len() == depth {
    dim_li.push(None);
  }
  let mut count = 0_usize;
  let mut expect_subarray: Option<bool> = None;

  loop {
    while *cursor < raw.len() && raw[*cursor].is_ascii_whitespace() {
      *cursor += 1;
    }
    let ch = raw
      .get(*cursor)
      .copied()
      .ok_or(Error::InvalidText("unterminated array literal"))?;
    if ch == b'}' {
      if count == 0 {
        // A whitespace-only top-level group is handled before parsing, so an
        // empty group here is always an invalid nested dimension.
        return Err(Error::InvalidText("empty array dimension is not allowed"));
      }
      return Err(Error::InvalidText("unexpected '}' in array literal"));
    }
    count += 1;
    if ch == b'{' {
      if expect_subarray == Some(false) {
        return Err(Error::InvalidText(
          "mixed subarray and element in array literal",
        ));
      }
      if *leaf_depth == Some(depth) {
        return Err(Error::InvalidText("ragged multidimensional array"));
      }
      expect_subarray = Some(true);
      parse_group(text, cursor, depth + 1, leaf_depth, dim_li, out)?;
    } else {
      if expect_subarray == Some(true) {
        return Err(Error::InvalidText(
          "mixed subarray and element in array literal",
        ));
      }
      if dim_li.len() > depth + 1 || matches!(*leaf_depth, Some(prev) if prev != depth) {
        return Err(Error::InvalidText("ragged multidimensional array"));
      }
      *leaf_depth = Some(depth);
      expect_subarray = Some(false);
      out.push(parse_elem_token(text, cursor)?);
    }
    while *cursor < raw.len() && raw[*cursor].is_ascii_whitespace() {
      *cursor += 1;
    }
    match raw.get(*cursor).copied() {
      Some(b',') => *cursor += 1,
      Some(b'}') => {
        *cursor += 1;
        break;
      }
      _ => {
        return Err(Error::InvalidText("expected ',' or '}' in array literal"));
      }
    }
  }

  match dim_li[depth] {
    None => dim_li[depth] = Some(count),
    Some(prev) if prev == count => {}
    Some(_) => return Err(Error::InvalidText("ragged multidimensional array")),
  }
  Ok(())
}

fn parse_elem_token(text: &str, cursor: &mut usize) -> Result<Option<LocalHipStr<'static>>, Error> {
  let raw = text.as_bytes();
  if raw.get(*cursor).copied() == Some(b'"') {
    *cursor += 1;
    let mut out = String::new();
    while *cursor < raw.len() {
      let ch = text[*cursor..]
        .chars()
        .next()
        .ok_or(Error::InvalidText("unterminated quoted array element"))?;
      *cursor += ch.len_utf8();
      match ch {
        '"' => return Ok(Some(LocalHipStr::from(out))),
        '\\' => {
          let escaped = text[*cursor..]
            .chars()
            .next()
            .ok_or(Error::InvalidText("unterminated escape in array literal"))?;
          *cursor += escaped.len_utf8();
          out.push(escaped);
        }
        _ => out.push(ch),
      }
    }
    return Err(Error::InvalidText("unterminated quoted array element"));
  }
  let start = *cursor;
  let mut escaped_at = None;
  let mut out = String::new();
  while *cursor < raw.len() {
    match raw[*cursor] {
      b',' | b'}' => break,
      b'\\' => {
        if escaped_at.is_none() {
          escaped_at = Some(out.len());
          out.push_str(&text[start..*cursor]);
        }
        *cursor += 1;
        let escaped = text[*cursor..]
          .chars()
          .next()
          .ok_or(Error::InvalidText("unterminated escape in array literal"))?;
        *cursor += escaped.len_utf8();
        out.push(escaped);
      }
      b'{' | b'"' => {
        return Err(Error::InvalidText("malformed unquoted array element"));
      }
      _ => {
        let ch = text[*cursor..]
          .chars()
          .next()
          .ok_or(Error::InvalidText("invalid array element"))?;
        *cursor += ch.len_utf8();
        if escaped_at.is_some() {
          out.push(ch);
        }
      }
    }
  }
  if escaped_at.is_none() {
    let value = text[start..*cursor].trim_end();
    if value.is_empty() {
      return Err(Error::InvalidText("empty unquoted array element"));
    }
    return Ok(if value.eq_ignore_ascii_case("NULL") {
      None
    } else {
      Some(LocalHipStr::from(value))
    });
  }
  // An escaped token is always a literal, never SQL `NULL`, and its trailing
  // whitespace was escaped so it must not be trimmed.
  if out.is_empty() {
    return Err(Error::InvalidText("empty unquoted array element"));
  }
  Ok(Some(LocalHipStr::from(out)))
}
