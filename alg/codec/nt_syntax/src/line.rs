use core::iter::from_fn;

use memchr::{memchr, memchr2};

use crate::ws::{is_ascii_py_ws, is_py_ws};

/// Number of spaces per indent level; multiline values are indented one more level relative to the label
pub const STEP: usize = 2;

/// A non-empty, non-comment source slice for one line; streaming iteration with O(1) space complexity
#[derive(Debug, Clone, Copy)]
pub struct Line<'a> {
  /// 1-based line number, used to pinpoint errors
  pub line_no: u32,
  /// Byte offset of the line start
  pub start: usize,
  /// Byte offset of the line end (excluding the newline)
  pub end: usize,
  /// Byte offset of the next line start
  pub after: usize,
  /// Number of leading indentation spaces
  pub depth: usize,
  /// Content with indentation removed
  pub rest: &'a str,
}

/// Yield non-empty, non-comment lines on demand (SIMD `memchr` scans for the line end)
pub fn line_iter(src: &str) -> impl Iterator<Item = Line<'_>> {
  let byte_li = src.as_bytes();
  let len = byte_li.len();
  let mut pos = 0usize;
  let mut line_no = 0u32;
  from_fn(move || {
    while pos < len {
      line_no += 1;
      let mut start = pos;
      // SAFETY: the loop condition ensures `pos <= len == byte_li.len()`, so `pos..` is in bounds
      let tail = unsafe { byte_li.get_unchecked(pos..) };
      let (line_end, next_pos) = match memchr2(b'\r', b'\n', tail) {
        Some(rel) => {
          let idx = pos + rel;
          // SAFETY: `rel` is the match offset within `tail`, so `idx = pos + rel < len`
          let adv = if unsafe { *byte_li.get_unchecked(idx) } == b'\r'
            && byte_li.get(idx + 1) == Some(&b'\n')
          {
            idx + 2
          } else {
            idx + 1
          };
          (idx, adv)
        }
        None => (len, len),
      };
      pos = next_pos;
      // The BOM is not content; the first valid line's span starts after the BOM, and it is preserved as is on write-back
      // SAFETY: `start <= line_end <= len`, and `line_end` falls on an ASCII newline or the end of the string, so the slice is on character boundaries
      if start == 0 && unsafe { src.get_unchecked(start..line_end) }.starts_with('\u{feff}') {
        start += '\u{feff}'.len_utf8();
      }
      let mut cur = start;
      // SAFETY: the loop condition ensures `cur < line_end <= len`
      while cur < line_end && unsafe { *byte_li.get_unchecked(cur) } == b' ' {
        cur += 1;
      }
      // SAFETY: as above, `cur < line_end <= len`
      if cur < line_end && unsafe { *byte_li.get_unchecked(cur) } != b'#' {
        return Some(Line {
          line_no,
          start,
          end: line_end,
          after: next_pos,
          depth: cur - start,
          // SAFETY: `start <= cur <= line_end <= len`; indentation spaces and newlines are ASCII, so this is on character boundaries
          rest: unsafe { src.get_unchecked(cur..line_end) },
        });
      }
    }
    None
  })
}

/// Take the content after `- ` / `> `; a lone `-` / `>` yields the empty string
#[inline]
pub(crate) fn value_of(rest: &str) -> &str {
  rest.get(2..).unwrap_or_default()
}

/// Split key and value per NestedText rules at the first "colon + space" or a trailing colon
///
/// The returned key keeps its original trailing whitespace; the caller decides whether to trim it. The colon itself is not part of the result.
#[inline]
fn colon_split(rest: &str) -> Option<(&str, &str)> {
  let byte_li = rest.as_bytes();
  let len = byte_li.len();
  let mut from = 0;
  loop {
    // SAFETY: `from` starts at 0 and is updated each round to `pos + 1 <= len`, so the slice is in bounds
    let rel = memchr(b':', unsafe { byte_li.get_unchecked(from..) })?;
    let pos = from + rel;
    if pos + 1 == len {
      // SAFETY: `pos` is the match offset of an ASCII `:` within `byte_li` and `pos < len`, so `..pos` is in bounds and on character boundaries
      return Some((unsafe { rest.get_unchecked(..pos) }, ""));
    }
    // SAFETY: the earlier `pos + 1 == len` already returned, so here `pos + 1 < len`
    if unsafe { *byte_li.get_unchecked(pos + 1) } == b' ' {
      // SAFETY: `pos` and `pos + 1` are both ASCII, so both slices fall on character boundaries
      return Some((unsafe { rest.get_unchecked(..pos) }, unsafe {
        rest.get_unchecked(pos + 2..)
      }));
    }
    from = pos + 1;
  }
}

/// Split a dict item into a tag (with the trailing colon) and an inline value
#[inline]
pub(crate) fn dict_item(rest: &str) -> Option<(&str, &str)> {
  let (key, val) = colon_split(rest)?;
  (!key.is_empty()).then(|| {
    // SAFETY: the key is immediately followed by an ASCII colon, so `key.len()` is the colon offset; `..=key.len()` falls on a UTF-8 character boundary and `< rest.len()`
    (unsafe { rest.get_unchecked(..=key.len()) }, val)
  })
}

/// Split a dict item into a key (with trailing Python whitespace removed) and an inline value: use `memchr` to find `:`, avoiding a general substring search
#[inline]
pub(crate) fn dict_key_val(rest: &str) -> Option<(&str, &str)> {
  let (raw_key, val) = colon_split(rest)?;
  // ASCII fast path trims Python whitespace at the key tail (space/tab/VT/FF and U+001C..=U+001F);
  // only when the remaining tail byte may be non-ASCII whitespace (UTF-8 trailing byte 0x80..=0xAF) do we take the Unicode trim path
  let kb = raw_key.as_bytes();
  let mut klen = kb.len();
  while klen > 0 && is_ascii_py_ws(kb[klen - 1]) {
    klen -= 1;
  }
  let key = if klen > 0 && matches!(kb[klen - 1], 0x80..=0xAF) {
    // SAFETY: `klen` only crosses ASCII whitespace, so it falls on a UTF-8 character boundary and `<= raw_key.len()`
    unsafe { raw_key.get_unchecked(..klen) }.trim_end_matches(is_py_ws)
  } else {
    // SAFETY: as above, `klen` falls on a character boundary and `<= raw_key.len()`
    unsafe { raw_key.get_unchecked(..klen) }
  };
  (!key.is_empty()).then_some((key, val))
}

/// If a string is written inline as `- {text}`, would it be parsed as a list inline dict `- key: val`
#[inline]
pub fn is_list_dict(text: &str) -> bool {
  list_dict(text).is_some()
}

/// Whether list item content is a YAML-style list inline dict item `- key: value`
///
/// The key allows only ASCII letters, digits and `_` `-` `.`, avoiding misclassifying ordinary sentences, CJK text or quoted list values as maps.
#[inline]
pub(crate) fn list_dict(rest: &str) -> Option<(&str, &str)> {
  let (key, val) = dict_key_val(rest)?;
  // The colon must directly follow the key itself: reject forms like `a : 1` with trailing whitespace
  (rest.as_bytes().get(key.len()) == Some(&b':')
    && key
      .bytes()
      .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.')))
  .then_some((key, val))
}

/// Whether this is a multiline `>` block line
#[inline]
pub(crate) fn is_block(rest: &str) -> bool {
  let b = rest.as_bytes();
  b.first() == Some(&b'>') && matches!(b.get(1), None | Some(b' '))
}

/// Whether this is a list item
#[inline]
pub(crate) fn is_list(rest: &str) -> bool {
  let b = rest.as_bytes();
  b.first() == Some(&b'-') && matches!(b.get(1), None | Some(b' '))
}

/// Whether this is a multiline `:` key line
#[inline]
pub(crate) fn is_key(rest: &str) -> bool {
  let b = rest.as_bytes();
  b.first() == Some(&b':') && matches!(b.get(1), None | Some(b' '))
}

/// Whether this is an inline collection (not supported by the i18n subset)
#[inline]
pub(crate) fn is_inline_collection(rest: &str) -> bool {
  matches!(rest.as_bytes().first(), Some(b'[' | b'{'))
}

/// Zero-allocation streaming split of logical lines: O(1) space, treating `\r\n` / `\r` / `\n` uniformly as line breaks
#[inline]
pub fn split_nt_line_li(s: &str) -> impl Iterator<Item = &str> {
  let byte_li = s.as_bytes();
  let len = byte_li.len();
  let mut pos = 0usize;
  let mut done = false;
  from_fn(move || {
    if done {
      return None;
    }
    // SAFETY: at the end of each round `pos <= len`, so the slice is in bounds
    let tail = unsafe { byte_li.get_unchecked(pos..) };
    match memchr2(b'\r', b'\n', tail) {
      Some(rel) => {
        let idx = pos + rel;
        // SAFETY: `rel` is the match offset within `tail`; `pos <= idx <= len`, and the newline byte is ASCII, so this is on a character boundary
        let line = unsafe { s.get_unchecked(pos..idx) };
        // SAFETY: `idx` is the match offset within `tail`, `idx < len`
        pos = if unsafe { *byte_li.get_unchecked(idx) } == b'\r'
          && byte_li.get(idx + 1) == Some(&b'\n')
        {
          idx + 2
        } else {
          idx + 1
        };
        Some(line)
      }
      None => {
        done = true;
        // SAFETY: `pos <= len`
        Some(unsafe { s.get_unchecked(pos..len) })
      }
    }
  })
}
