//! Value tree write-back to NestedText text and low-level block layout primitives.

use std::borrow::Cow;

use memchr::{memchr2, memchr3};
use nt_syntax::{
  STEP, Value, has_edge_py_ws, is_list_dict, push_indent, render_block, split_nt_line_li,
};

/// Write a value tree as NestedText text (trailing newline)
pub fn dumps(value: &Value<'_>) -> String {
  let mut out = String::with_capacity(256);
  write(value, 0, &mut out);
  out
}

fn write(value: &Value<'_>, depth: usize, out: &mut String) {
  match value {
    Value::Str(s) => write_str_block(out, depth, s),
    Value::List(item_li) => write_list(item_li, depth, out),
    Value::Dict(pair_li) => write_dict(pair_li, depth, out),
  }
}

/// Write a `>` multiline block (with trailing newline): block body layout reuses `nt_syntax::render_block`, streaming normalizes `\r\n` / `\r` with no intermediate allocation
pub(crate) fn write_str_block(out: &mut String, depth: usize, s: &str) {
  render_block(out, depth, s);
  out.push('\n');
}

/// Write a `: ...` multiline dictionary key (with trailing newline, streaming normalizes `\r\n` / `\r` with no intermediate allocation)
pub(crate) fn write_multiline_key(out: &mut String, depth: usize, key: &str) {
  for (i, line) in split_nt_line_li(key).enumerate() {
    if i > 0 {
      out.push('\n');
    }
    push_indent(out, depth);
    out.push(':');
    if !line.is_empty() {
      out.push(' ');
      out.push_str(line);
    }
  }
  out.push('\n');
}

fn write_list(item_li: &[Value<'_>], depth: usize, out: &mut String) {
  if item_li.is_empty() {
    push_indent(out, depth);
    out.push_str("[]\n");
    return;
  }
  for item in item_li {
    push_indent(out, depth);
    match item {
      Value::Str(s) if s.is_empty() => out.push_str("-\n"),
      Value::Str(s) if !multiline(s) && !is_list_dict(s) => {
        out.push_str("- ");
        out.push_str(s);
        out.push('\n');
      }
      _ => {
        out.push_str("-\n");
        write(item, depth + STEP, out);
      }
    }
  }
}

fn write_dict(pair_li: &[(Cow<'_, str>, Value<'_>)], depth: usize, out: &mut String) {
  if pair_li.is_empty() {
    push_indent(out, depth);
    out.push_str("{}\n");
    return;
  }
  for (key, value) in pair_li {
    if !is_inline_key(key) {
      write_multiline_key(out, depth, key);
      write(value, depth + STEP, out);
      continue;
    }
    push_indent(out, depth);
    out.push_str(key);
    out.push(':');
    match value {
      Value::Str(s) if s.is_empty() => out.push('\n'),
      Value::Str(s) if !multiline(s) => {
        out.push(' ');
        out.push_str(s);
        out.push('\n');
      }
      _ => {
        out.push('\n');
        write(value, depth + STEP, out);
      }
    }
  }
}

/// Whether the value needs a multiline block (contains a newline or edge Python whitespace): first an O(1) edge-whitespace check, then a single SIMD pass over `\n`/`\r`
#[inline]
pub(crate) fn multiline(s: &str) -> bool {
  !s.is_empty() && (has_edge_py_ws(s) || memchr2(b'\n', b'\r', s.as_bytes()).is_some())
}

/// Whether the key can be written verbatim as a single-line `key:`: one fused `memchr3(b'\n', b'\r', b':')` check, zero allocation
#[inline]
pub(crate) fn is_inline_key(key: &str) -> bool {
  let b = key.as_bytes();
  let Some(&first) = b.first() else {
    return false;
  };
  let last = b[b.len() - 1];
  if matches!(first, b'#' | b'[' | b'{')
    || matches!((first, b.get(1)), (b'-' | b'>' | b':', None | Some(b' ')))
    || last == b':'
    || has_edge_py_ws(key)
  {
    return false;
  }
  let mut from = 0;
  // SAFETY: `from` starts at 0 and is updated to `pos + 1` each round, and `pos < b.len()`, so `from <= b.len()` always holds
  while let Some(rel) = memchr3(b'\n', b'\r', b':', unsafe { b.get_unchecked(from..) }) {
    let pos = from + rel;
    // SAFETY: `rel` is a hit index within `b[from..]`, so `pos = from + rel < b.len()`
    if unsafe { *b.get_unchecked(pos) } != b':' || b.get(pos + 1) == Some(&b' ') {
      return false;
    }
    from = pos + 1;
  }
  true
}
