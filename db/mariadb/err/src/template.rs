//! MariaDB `printf` message-template rendering.
//!
//! The upstream `errmsg-utf8.txt` templates use the conversion subset that
//! `my_vsnprintf` understands: strings (`%s` with `Q`/`S`/`T`/`B` suffixes),
//! signed and unsigned integers (`%d`, `%i`, `%u`, `%x`, `%X`, `%o`), floating
//! point (`%f`, `%g`), characters (`%c`) and pointers (`%p`). A missing
//! SQLSTATE is irrelevant here; this module only renders the English text.

use core::fmt::Write;

use crate::MariaDbErr;

/// One argument substituted into a MariaDB error template.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum MariaDbArg<'a> {
  /// Text substituted for `%s`.
  Text(&'a str),
  /// Signed integer substituted for `%d` or `%i`.
  Int(i64),
  /// Unsigned integer substituted for `%u`, `%x`, `%X`, `%o` or `%p`.
  UInt(u64),
  /// Floating point substituted for `%f` or `%g`.
  Float(f64),
}

/// One parsed conversion inside a template.
struct Spec {
  /// Byte offset just past the conversion.
  end: usize,
  /// Conversion byte; `0` marks an unknown conversion.
  kind: u8,
  /// `s` suffix (`Q`, `S`, `T`, `B`) or the `i` suffix `E`.
  suffix: u8,
  /// Explicit one-based argument position from `%N$`.
  position: Option<usize>,
  /// One-based position of a `*` width argument; `0` means sequential.
  width_arg: Option<usize>,
  /// Fixed precision (`None` when absent).
  precision: Option<usize>,
  /// One-based position of a `*` precision argument; `0` means sequential.
  precision_arg: Option<usize>,
}

impl MariaDbErr {
  /// Renders this definition's template with the supplied arguments.
  #[must_use]
  pub fn render(&self, arg_li: &[MariaDbArg<'_>]) -> String {
    render(self.message, arg_li)
  }
}

/// Renders one MariaDB message template with the supplied arguments.
///
/// Conversions follow `my_vsnprintf`: `%%` emits a literal percent, and an
/// unknown conversion emits `%` and skips the conversion byte.
#[must_use]
pub fn render(template: &str, arg_li: &[MariaDbArg<'_>]) -> String {
  let byte_li = template.as_bytes();
  let mut out = String::with_capacity(template.len());
  let mut literal_start = 0;
  let mut cursor = 0;
  let mut next_arg = 0;
  while cursor < byte_li.len() {
    if byte_li[cursor] != b'%' {
      cursor += 1;
      continue;
    }
    out.push_str(&template[literal_start..cursor]);
    if byte_li.get(cursor + 1) == Some(&b'%') {
      out.push('%');
      cursor += 2;
      literal_start = cursor;
      continue;
    }
    let Some(spec) = spec_parse(byte_li, cursor) else {
      out.push('%');
      cursor = byte_li.len();
      literal_start = cursor;
      continue;
    };
    if spec.kind == 0 {
      out.push('%');
      cursor = spec.end;
      literal_start = cursor;
      continue;
    }
    if let Some(position) = spec.width_arg {
      let _ = arg_usize(arg_li, position, &mut next_arg);
    }
    let precision = match spec.precision {
      Some(value) => Some(value),
      None => spec
        .precision_arg
        .map(|position| arg_usize(arg_li, position, &mut next_arg)),
    };
    let arg = match spec.position {
      Some(position) => arg_at(arg_li, position),
      None => {
        let value = arg_li.get(next_arg).copied();
        next_arg += 1;
        value
      }
    };
    render_arg(&mut out, arg, spec.kind, spec.suffix, precision);
    cursor = spec.end;
    literal_start = cursor;
  }
  out.push_str(&template[literal_start..]);
  out
}

/// Reads a decimal run, returning its value and end offset.
fn digit_take(byte_li: &[u8], at: usize) -> Option<(usize, usize)> {
  let mut end = at;
  while end < byte_li.len() && byte_li[end].is_ascii_digit() {
    end += 1;
  }
  if end == at {
    return None;
  }
  let mut value = 0;
  for &digit in &byte_li[at..end] {
    value = value * 10 + usize::from(digit - b'0');
  }
  Some((value, end))
}

/// Reads a `N$` argument position.
fn position_take(byte_li: &[u8], cursor: &mut usize) -> Option<usize> {
  let (value, end) = digit_take(byte_li, *cursor)?;
  if byte_li.get(end) != Some(&b'$') {
    return None;
  }
  *cursor = end + 1;
  Some(value)
}

/// Skips an optional C length modifier.
fn length_skip(byte_li: &[u8], cursor: &mut usize) {
  for length in [
    b"hh".as_slice(),
    b"ll".as_slice(),
    b"h".as_slice(),
    b"l".as_slice(),
    b"j".as_slice(),
    b"z".as_slice(),
    b"t".as_slice(),
    b"L".as_slice(),
  ] {
    if byte_li[*cursor..].starts_with(length) {
      *cursor += length.len();
      return;
    }
  }
}

/// Parses one conversion. `start` points at the percent sign.
fn spec_parse(byte_li: &[u8], start: usize) -> Option<Spec> {
  let mut cursor = start + 1;
  if cursor >= byte_li.len() {
    return None;
  }
  let position = position_take(byte_li, &mut cursor);
  while cursor < byte_li.len() && is_flag(byte_li[cursor]) {
    cursor += 1;
  }
  let width_arg = if byte_li.get(cursor) == Some(&b'*') {
    cursor += 1;
    Some(position_take(byte_li, &mut cursor).unwrap_or(0))
  } else {
    if let Some((_, end)) = digit_take(byte_li, cursor) {
      cursor = end;
    }
    None
  };
  let mut precision = None;
  let mut precision_arg = None;
  if byte_li.get(cursor) == Some(&b'.') {
    cursor += 1;
    if byte_li.get(cursor) == Some(&b'*') {
      cursor += 1;
      precision_arg = Some(position_take(byte_li, &mut cursor).unwrap_or(0));
    } else {
      let (value, end) = digit_take(byte_li, cursor).unwrap_or((0, cursor));
      precision = Some(value);
      cursor = end;
    }
  }
  length_skip(byte_li, &mut cursor);
  let kind = *byte_li.get(cursor)?;
  cursor += 1;
  if kind == b'%' || !is_kind(kind) {
    return Some(Spec {
      end: cursor,
      kind: 0,
      suffix: 0,
      position,
      width_arg,
      precision,
      precision_arg,
    });
  }
  let mut suffix = 0;
  if kind == b's'
    && byte_li
      .get(cursor)
      .is_some_and(|byte| is_text_suffix(*byte))
  {
    suffix = byte_li[cursor];
    cursor += 1;
  } else if kind == b'i' && byte_li.get(cursor) == Some(&b'E') {
    suffix = b'E';
    cursor += 1;
  }
  Some(Spec {
    end: cursor,
    kind,
    suffix,
    position,
    width_arg,
    precision,
    precision_arg,
  })
}

/// Returns whether `byte` is a conversion flag.
fn is_flag(byte: u8) -> bool {
  matches!(byte, b'-' | b'+' | b' ' | b'#' | b'0' | b'\'')
}

/// Returns whether `byte` is a supported conversion.
fn is_kind(byte: u8) -> bool {
  matches!(
    byte,
    b's' | b'd' | b'i' | b'u' | b'x' | b'X' | b'o' | b'f' | b'g' | b'c' | b'p'
  )
}

/// Returns whether `byte` is a text suffix.
fn is_text_suffix(byte: u8) -> bool {
  matches!(byte, b'Q' | b'S' | b'T' | b'B')
}

/// Reads one explicit one-based argument.
fn arg_at<'a>(arg_li: &[MariaDbArg<'a>], position: usize) -> Option<MariaDbArg<'a>> {
  position
    .checked_sub(1)
    .and_then(|index| arg_li.get(index).copied())
}

/// Reads a `*` width or precision argument.
fn arg_usize(arg_li: &[MariaDbArg<'_>], position: usize, next_arg: &mut usize) -> usize {
  let value = if position == 0 {
    let value = arg_li.get(*next_arg).copied();
    *next_arg += 1;
    value
  } else {
    arg_at(arg_li, position)
  };
  match value {
    Some(MariaDbArg::Int(value)) => usize::try_from(value).unwrap_or(0),
    Some(MariaDbArg::UInt(value)) => usize::try_from(value).unwrap_or(0),
    Some(MariaDbArg::Text(text)) => text.parse().unwrap_or(0),
    Some(MariaDbArg::Float(_)) | None => 0,
  }
}

/// Renders one conversion into `out`.
fn render_arg(
  out: &mut String,
  arg: Option<MariaDbArg<'_>>,
  kind: u8,
  suffix: u8,
  precision: Option<usize>,
) {
  match kind {
    b's' => render_text(out, arg, suffix, precision),
    b'd' | b'i' => match arg.and_then(as_i64) {
      Some(value) => {
        let _ = write!(out, "{value}");
      }
      None => push_text(out, arg),
    },
    b'u' => match arg.and_then(as_u64) {
      Some(value) => {
        let _ = write!(out, "{value}");
      }
      None => push_text(out, arg),
    },
    b'x' | b'p' => match arg.and_then(as_u64) {
      Some(value) => {
        let _ = write!(out, "{value:x}");
      }
      None => push_text(out, arg),
    },
    b'X' => match arg.and_then(as_u64) {
      Some(value) => {
        let _ = write!(out, "{value:X}");
      }
      None => push_text(out, arg),
    },
    b'o' => match arg.and_then(as_u64) {
      Some(value) => {
        let _ = write!(out, "{value:o}");
      }
      None => push_text(out, arg),
    },
    b'f' | b'g' => match arg.and_then(as_f64) {
      Some(value) => {
        let digit_cnt = precision.unwrap_or(6);
        let _ = write!(out, "{value:.digit_cnt$}");
      }
      None => push_text(out, arg),
    },
    b'c' => {
      let code = arg
        .and_then(as_u64)
        .and_then(|value| u32::try_from(value).ok())
        .and_then(char::from_u32);
      match code {
        Some(ch) => out.push(ch),
        None => push_text(out, arg),
      }
    }
    _ => out.push('%'),
  }
}

/// Renders a text conversion, honouring precision and the `Q`/`T` suffixes.
fn render_text(
  out: &mut String,
  arg: Option<MariaDbArg<'_>>,
  suffix: u8,
  precision: Option<usize>,
) {
  let mut text = String::new();
  match arg {
    Some(MariaDbArg::Text(value)) => text.push_str(value),
    Some(MariaDbArg::Int(value)) => {
      let _ = write!(text, "{value}");
    }
    Some(MariaDbArg::UInt(value)) => {
      let _ = write!(text, "{value}");
    }
    Some(MariaDbArg::Float(value)) => {
      let _ = write!(text, "{value}");
    }
    None => {}
  }
  if suffix == b'T' {
    if let Some(limit) = precision {
      let char_cnt = text.chars().count();
      if char_cnt > limit {
        if limit < 3 {
          text = ".".repeat(limit);
        } else {
          let mut cut: String = text.chars().take(limit - 3).collect();
          cut.push_str("...");
          text = cut;
        }
      }
    }
  } else if let Some(limit) = precision {
    text = text.chars().take(limit).collect();
  }
  if suffix == b'Q' {
    out.push('`');
    for ch in text.chars() {
      if ch == '`' {
        out.push('`');
      }
      out.push(ch);
    }
    out.push('`');
  } else {
    out.push_str(&text);
  }
}

/// Appends a text argument unchanged, used when a numeric conversion receives
/// a text value.
fn push_text(out: &mut String, arg: Option<MariaDbArg<'_>>) {
  if let Some(MariaDbArg::Text(text)) = arg {
    out.push_str(text);
  }
}

/// Converts an argument to a signed integer.
fn as_i64(arg: MariaDbArg<'_>) -> Option<i64> {
  match arg {
    MariaDbArg::Int(value) => Some(value),
    MariaDbArg::UInt(value) => Some(value as i64),
    MariaDbArg::Float(value) => Some(value as i64),
    MariaDbArg::Text(_) => None,
  }
}

/// Converts an argument to an unsigned integer.
fn as_u64(arg: MariaDbArg<'_>) -> Option<u64> {
  match arg {
    MariaDbArg::Int(value) => Some(value as u64),
    MariaDbArg::UInt(value) => Some(value),
    MariaDbArg::Float(value) => Some(value as u64),
    MariaDbArg::Text(_) => None,
  }
}

/// Converts an argument to a floating-point value.
fn as_f64(arg: MariaDbArg<'_>) -> Option<f64> {
  match arg {
    MariaDbArg::Int(value) => Some(value as f64),
    MariaDbArg::UInt(value) => Some(value as f64),
    MariaDbArg::Float(value) => Some(value),
    MariaDbArg::Text(_) => None,
  }
}
