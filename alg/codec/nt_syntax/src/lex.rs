//! Full NestedText lexing: line splitting, indentation validation, line classification and multiline block reading, with zero line buffering and zero copies.

use std::borrow::Cow;

use memchr::memchr2;

use crate::{
  Result, SyntaxError,
  consts::UNRECOGNIZED_LINE,
  error::{ERR_INDENT, ERR_MULTILINE_KEY, ERR_MULTILINE_VAL},
  line::{dict_key_val, is_block, is_key, is_list, list_dict},
  ws::{bad_indent_msg, is_ascii_py_ws, is_py_ws},
};

/// Classification and payload of a non-empty, non-comment line (`Copy` value semantics, `peek` allocates nothing on the heap)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LineKind<'a> {
  /// Dict item `key: value` (`key` has trailing whitespace removed)
  Dict { key: &'a str, val: &'a str },
  /// Multiline key `: key`
  Key(&'a str),
  /// List item `- value`
  List(&'a str),
  /// List item inline dict item `- key: value` (YAML-style extension)
  ListDict { key: &'a str, val: &'a str },
  /// Multiline string `> value`
  Str(&'a str),
  /// Inline list `[...]`
  InlineList(&'a str),
  /// Inline dict `{...}`
  InlineDict(&'a str),
}

/// A classified valid line (24 B `Copy`, no `Cow` clone overhead)
#[derive(Debug, Clone, Copy)]
pub struct Tok<'a> {
  /// 1-based line number
  pub line_no: u32,
  /// Number of leading ASCII spaces
  pub depth: u32,
  pub kind: LineKind<'a>,
}

/// Streaming lexer: peek caches only the current `Copy` token, and it records the first mid-line bare CR line number at no extra cost
pub struct Lexer<'a> {
  src: &'a str,
  pos: usize,
  line_no: u32,
  bare_cr: u32,
  /// Indent of the most recently consumed data line (the official `prev_line.depth`, used for partial dedent detection)
  last_depth: Option<u32>,
  /// Line number of the last line of the most recent multiline key block (the official implementation points there when the value is missing at EOF)
  key_end_line: u32,
  peek: Option<Tok<'a>>,
}

impl<'a> Lexer<'a> {
  /// Create a lexer; strips a leading UTF-8 BOM
  #[inline]
  pub fn new(src: &'a str) -> Self {
    Self {
      src: src.strip_prefix('\u{feff}').unwrap_or(src),
      pos: 0,
      line_no: 0,
      bare_cr: 0,
      last_depth: None,
      key_end_line: 0,
      peek: None,
    }
  }

  /// Indent of the most recently consumed data line; `None` when no data line has been seen
  #[inline]
  pub const fn last_depth(&self) -> Option<u32> {
    self.last_depth
  }

  /// Line number of the last line of the most recent multiline key block; when the key block lacks a value at EOF, the official error points at that line
  #[inline]
  pub const fn key_end_line(&self) -> u32 {
    self.key_end_line
  }

  /// Line number of the first mid-line bare CR seen during scanning (CRLF and a bare CR at end of document do not count)
  #[inline]
  pub(crate) const fn bare_cr_line(&self) -> Option<u32> {
    if self.bare_cr == 0 {
      None
    } else {
      Some(self.bare_cr)
    }
  }

  /// Look at the next valid line (without consuming it, a pure register copy)
  #[inline]
  pub fn peek(&mut self) -> Result<Option<Tok<'a>>> {
    if self.peek.is_none() {
      self.fill()?;
    }
    Ok(self.peek)
  }

  /// Read the cached `peek` result (without advancing the lexer)
  #[inline]
  pub const fn peek_cached(&self) -> Option<Tok<'a>> {
    self.peek
  }

  /// Consume the next valid line
  #[inline]
  pub fn next_tok(&mut self) -> Result<Option<Tok<'a>>> {
    if self.peek.is_none() {
      self.fill()?;
    }
    let tok = self.peek.take();
    if let Some(tok) = tok {
      self.last_depth = Some(tok.depth);
    }
    Ok(tok)
  }

  /// Push a virtual dict token for a list item's inline dict, returning its virtual depth
  ///
  /// The key/value of `- key: value` starts at the list item content's starting column (list indent + 2),
  /// and following keys at the same indent align with it; after expansion each parser needs no separate branch for list inline maps.
  #[inline]
  pub fn push_inline_dict(
    &mut self,
    list_depth: u32,
    line_no: u32,
    key: &'a str,
    val: &'a str,
  ) -> Result<u32> {
    if self.peek.is_some() {
      return Err(SyntaxError::line(
        line_no,
        "push_inline_dict before next_tok",
      ));
    }
    let depth = list_depth + 2;
    self.peek = Some(Tok {
      line_no,
      depth,
      kind: LineKind::Dict { key, val },
    });
    Ok(depth)
  }

  /// An inline value already exists, so no deeper content may follow
  #[inline]
  pub fn no_indented(&mut self, parent: u32) -> Result<()> {
    if let Some(tok) = self.peek()?
      && tok.depth > parent
    {
      return Err(SyntaxError::line(tok.line_no, ERR_INDENT));
    }
    Ok(())
  }

  /// Stream-merge consecutive `> ...` multiline strings at the same indent: a single line borrows with zero copies, multiple lines write directly into one buffer with no intermediate `Vec`
  pub fn read_str_block(&mut self, depth: u32) -> Result<Cow<'a, str>> {
    let line_no = self.line_no;
    let Some(first_tok) = self.next_tok()? else {
      return Err(SyntaxError::line(line_no, ERR_MULTILINE_VAL));
    };
    let LineKind::Str(first) = first_tok.kind else {
      return Err(SyntaxError::line(first_tok.line_no, ERR_MULTILINE_VAL));
    };
    let text = if let Some(tok) = self.peek()?
      && tok.depth == depth
      && let LineKind::Str(second) = tok.kind
    {
      let _ = self.next_tok()?;
      let mut buf = String::with_capacity(first.len() + 1 + second.len() + 16);
      buf.push_str(first);
      buf.push('\n');
      buf.push_str(second);
      while let Some(tok) = self.peek()? {
        if tok.depth != depth {
          break;
        }
        let LineKind::Str(s) = tok.kind else {
          break;
        };
        let _ = self.next_tok()?;
        buf.push('\n');
        buf.push_str(s);
      }
      Cow::Owned(buf)
    } else {
      Cow::Borrowed(first)
    };
    self.check_str_tail(depth)?;
    Ok(text)
  }

  /// Validate and skip consecutive `> ...` multiline strings at the same indent (zero heap allocation)
  pub(crate) fn skip_str_block(&mut self, depth: u32) -> Result<()> {
    while let Some(tok) = self.peek()? {
      if tok.depth != depth || !matches!(tok.kind, LineKind::Str(_)) {
        break;
      }
      let _ = self.next_tok()?;
    }
    self.check_str_tail(depth)
  }

  /// If a later line in the same block is a more deeply indented `>` line, report an indentation error; non-`>` lines are left to the parent container (indentation error) or the document root (`extra content.`)
  #[inline]
  fn check_str_tail(&mut self, depth: u32) -> Result<()> {
    if let Some(tok) = self.peek()?
      && tok.depth > depth
      && matches!(tok.kind, LineKind::Str(_))
    {
      return Err(SyntaxError::line(tok.line_no, ERR_INDENT));
    }
    Ok(())
  }

  /// Stream-merge consecutive `: ...` multiline keys at the same indent: a single line borrows with zero copies, multiple lines write directly into one buffer
  pub fn read_key_block(&mut self, depth: u32) -> Result<(Cow<'a, str>, u32)> {
    let cur_line = self.line_no;
    let Some(first_tok) = self.next_tok()? else {
      return Err(SyntaxError::line(cur_line, ERR_MULTILINE_KEY));
    };
    let line_no = first_tok.line_no;
    self.key_end_line = line_no;
    let LineKind::Key(first) = first_tok.kind else {
      return Err(SyntaxError::line(line_no, ERR_MULTILINE_KEY));
    };
    if let Some(tok) = self.peek()?
      && tok.depth == depth
      && let LineKind::Key(second) = tok.kind
    {
      self.key_end_line = tok.line_no;
      let _ = self.next_tok()?;
      let mut buf = String::with_capacity(first.len() + 1 + second.len());
      buf.push_str(first);
      buf.push('\n');
      buf.push_str(second);
      while let Some(tok) = self.peek()? {
        if tok.depth != depth {
          break;
        }
        let LineKind::Key(s) = tok.kind else {
          break;
        };
        self.key_end_line = tok.line_no;
        let _ = self.next_tok()?;
        buf.push('\n');
        buf.push_str(s);
      }
      Ok((Cow::Owned(buf), line_no))
    } else {
      Ok((Cow::Borrowed(first), line_no))
    }
  }

  #[inline]
  fn fill(&mut self) -> Result<()> {
    while let Some((line_no, raw)) = self.next_line() {
      if let Some(tok) = classify(raw, line_no)? {
        self.peek = Some(tok);
        break;
      }
    }
    Ok(())
  }

  /// Take the next physical line: `\n`, `\r\n` and a lone `\r` all end a line
  #[inline]
  fn next_line(&mut self) -> Option<(u32, &'a str)> {
    let len = self.src.len();
    if self.pos >= len {
      return None;
    }
    // SAFETY: `pos >= len` was already excluded above, so `pos < len`
    let rest = unsafe { self.src.get_unchecked(self.pos..) };
    let byte_li = rest.as_bytes();
    let line_no = self.line_no + 1;
    let (line, adv) = match memchr2(b'\r', b'\n', byte_li) {
      Some(i) => {
        // SAFETY: `i` is the match offset within `byte_li`, `i < byte_li.len()`
        let adv = if unsafe { *byte_li.get_unchecked(i) } == b'\r' {
          match byte_li.get(i + 1) {
            Some(&b'\n') => i + 2,
            Some(_) => {
              if self.bare_cr == 0 {
                self.bare_cr = line_no;
              }
              i + 1
            }
            None => i + 1,
          }
        } else {
          i + 1
        };
        // SAFETY: `i` falls on an ASCII newline byte, so `..i` is on a character boundary
        (unsafe { rest.get_unchecked(..i) }, adv)
      }
      None => (rest, rest.len()),
    };
    self.pos += adv;
    self.line_no = line_no;
    Some((line_no, line))
  }
}

/// Single-byte dispatch to classify one line; empty lines, all-space lines and comment lines return `None`
#[inline]
fn classify(raw: &str, line_no: u32) -> Result<Option<Tok<'_>>> {
  let byte_li = raw.as_bytes();
  let mut depth = 0usize;
  // SAFETY: the loop condition ensures `depth < byte_li.len()`
  while depth < byte_li.len() && unsafe { *byte_li.get_unchecked(depth) } == b' ' {
    depth += 1;
  }
  // SAFETY: `depth <= byte_li.len()`, so the slice is in bounds
  let rest_b = unsafe { byte_li.get_unchecked(depth..) };
  let Some(&first) = rest_b.first() else {
    return Ok(None);
  };
  if first == b'#' {
    return Ok(None);
  }
  // SAFETY: `depth` only crosses ASCII spaces, so it falls on a character boundary and `depth <= len`
  let rest = unsafe { raw.get_unchecked(depth..) };
  // Non-ASCII space indentation rejection: the UTF-8 leading byte of all 19 non-ASCII Unicode whitespace characters can only be 0xC2/0xE1/0xE2/0xE3,
  // so one comparison lets common Chinese/Japanese/Cyrillic/Emoji lines skip UTF-8 decoding
  // When Python whitespace (VT/FF and U+001C..=U+001F) appears at the line start, report the official invalid indentation error
  if is_ascii_py_ws(first) {
    return Err(SyntaxError::line(
      line_no,
      bad_indent_msg(char::from(first)),
    ));
  }
  if matches!(first, 0xC2 | 0xE1 | 0xE2 | 0xE3)
    && let Some(c) = rest.chars().next()
    && is_py_ws(c)
  {
    return Err(SyntaxError::line(line_no, bad_indent_msg(c)));
  }

  // Line-start marker detection has a single source: `is_list` / `is_block` / `is_key` and `scan` share the same set of byte patterns
  let kind = if is_list(rest) {
    let val = if rest.len() == 1 {
      ""
    } else {
      // SAFETY: `is_list` has confirmed `rest` is length 1 or its second byte is an ASCII `' '`, so index 2 is a character boundary and `<= rest.len()`
      unsafe { rest.get_unchecked(2..) }
    };
    match list_dict(val) {
      Some((key, val)) => LineKind::ListDict { key, val },
      None => LineKind::List(val),
    }
  } else if is_block(rest) {
    LineKind::Str(if rest.len() == 1 {
      ""
    } else {
      // SAFETY: `is_block` has confirmed an ASCII `' '` directly follows `>`, so index 2 is in bounds
      unsafe { rest.get_unchecked(2..) }
    })
  } else if is_key(rest) {
    LineKind::Key(if rest.len() == 1 {
      ""
    } else {
      // SAFETY: `is_key` has confirmed an ASCII `' '` directly follows `:`, so index 2 is in bounds
      unsafe { rest.get_unchecked(2..) }
    })
  } else {
    match first {
      b'[' => LineKind::InlineList(rest),
      b'{' => LineKind::InlineDict(rest),
      _ => match dict_key_val(rest) {
        Some((key, val)) => LineKind::Dict { key, val },
        // The official implementation reports `unrecognized line.` when reading this line, regardless of the enclosing container; so catch it at the lexing layer
        None => return Err(SyntaxError::line(line_no, UNRECOGNIZED_LINE)),
      },
    }
  };
  Ok(Some(Tok {
    line_no,
    depth: depth as u32,
    kind,
  }))
}
