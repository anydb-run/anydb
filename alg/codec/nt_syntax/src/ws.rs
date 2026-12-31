//! Python whitespace semantics and indentation error messages: `is_py_ws` is shared by line reading, lexing and inline parsing,
//! and the official-style `repr` + Unicode name messages are also centralized here.

/// Whitespace test aligned with Python `str.isspace()`: beyond Unicode White_Space,
/// Python also counts U+001C..=U+001F (FS/GS/RS/US) as whitespace; the official implementation's
/// `str.strip()` and regex `\s` both use this to trim key tails and inline values.
#[inline]
pub(crate) fn is_py_ws(c: char) -> bool {
  c.is_whitespace() || matches!(c, '\u{1c}'..='\u{1f}')
}

/// Fast single-byte test: bytes belonging to Python's whitespace set within ASCII
/// (including `\t`, VT `0x0b`, FF `0x0c` and U+001C..=U+001F)
#[inline]
pub(crate) const fn is_ascii_py_ws(b: u8) -> bool {
  matches!(b, b'\t' | b'\n' | 0x0b..=0x0d | 0x1c..=0x1f | b' ')
}

/// Whether Python whitespace exists at either edge (Unicode `White_Space` + `\x1c..=\x1f`):
/// only an O(1) check of one leading/trailing byte or one Unicode code point is needed; non-ASCII is pre-screened by UTF-8 leading/trailing byte ranges,
/// avoiding a full scan of ordinary text or CJK characters
#[inline]
pub fn has_edge_py_ws(s: &str) -> bool {
  let b = s.as_bytes();
  let Some(&first) = b.first() else {
    return false;
  };
  let last = b[b.len() - 1];
  if is_ascii_py_ws(first) || is_ascii_py_ws(last) {
    return true;
  }
  if matches!(first, 0xC2 | 0xE1 | 0xE2 | 0xE3) && s.chars().next().is_some_and(is_py_ws) {
    return true;
  }
  matches!(last, 0x80..=0xAF) && s.chars().next_back().is_some_and(is_py_ws)
}

/// Illegal whitespace character in indentation -> official-style message (Python `repr` + Unicode name)
///
/// The official `unicodedata.name` returns empty for control characters, and characters reachable in indentation are only whitespace of various kinds,
/// so a static table reproduces it 1:1 without pulling in a Unicode name library.
pub(crate) fn bad_indent_msg(c: char) -> String {
  let repr = py_repr(c);
  match ws_name(c) {
    Some(name) => format!("invalid character in indentation: '{repr}' ({name})."),
    None => format!("invalid character in indentation: '{repr}'."),
  }
}

/// Single-character escape rules of Python `repr` (only the whitespace-reachable range needs covering)
fn py_repr(c: char) -> String {
  match c {
    '\t' => "\\t".to_owned(),
    '\n' => "\\n".to_owned(),
    '\r' => "\\r".to_owned(),
    c if (c as u32) <= 0xff => format!("\\x{:02x}", c as u32),
    c if (c as u32) <= 0xffff => format!("\\u{:04x}", c as u32),
    c => format!("\\U{:08x}", c as u32),
  }
}

/// Unicode whitespace character names (same as the official `unicodedata.name`); control characters have no name and return `None`
fn ws_name(c: char) -> Option<&'static str> {
  Some(match c {
    '\u{a0}' => "NO-BREAK SPACE",
    '\u{1680}' => "OGHAM SPACE MARK",
    '\u{2000}' => "EN QUAD",
    '\u{2001}' => "EM QUAD",
    '\u{2002}' => "EN SPACE",
    '\u{2003}' => "EM SPACE",
    '\u{2004}' => "THREE-PER-EM SPACE",
    '\u{2005}' => "FOUR-PER-EM SPACE",
    '\u{2006}' => "SIX-PER-EM SPACE",
    '\u{2007}' => "FIGURE SPACE",
    '\u{2008}' => "PUNCTUATION SPACE",
    '\u{2009}' => "THIN SPACE",
    '\u{200a}' => "HAIR SPACE",
    '\u{2028}' => "LINE SEPARATOR",
    '\u{2029}' => "PARAGRAPH SEPARATOR",
    '\u{202f}' => "NARROW NO-BREAK SPACE",
    '\u{205f}' => "MEDIUM MATHEMATICAL SPACE",
    '\u{3000}' => "IDEOGRAPHIC SPACE",
    _ => return None,
  })
}
