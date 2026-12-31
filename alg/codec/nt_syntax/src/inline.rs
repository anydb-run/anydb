//! Byte-level zero-copy state machine parsing of inline collections `[...]` / `{...}`.

use crate::{
  MAX_DEPTH, Result, SyntaxError,
  error::{ERR_DEPTH, ERR_UNCLOSED, ERR_VALUE},
  parse::ValueSink,
  seen::{Seen, SeenPool},
  value::Value,
  ws::{is_ascii_py_ws, is_py_ws},
};

/// Assembler for inline parse results: `ValidateSink` allocates nothing, `ValueSink` borrows slices with zero copies
pub(crate) trait InlineSink<'a> {
  type Val;
  type ListAcc;
  type DictAcc;

  fn str_val(&mut self, s: &'a str) -> Self::Val;
  fn list_new(&mut self) -> Self::ListAcc;
  fn list_push(&mut self, acc: &mut Self::ListAcc, val: Self::Val);
  fn list_finish(&mut self, acc: Self::ListAcc) -> Self::Val;
  fn dict_new(&mut self) -> Self::DictAcc;
  fn dict_push(&mut self, acc: &mut Self::DictAcc, key: &'a str, val: Self::Val);
  fn dict_finish(&mut self, acc: Self::DictAcc) -> Self::Val;
}

/// 256-byte compile-time lookup table: marks inline collection delimiter bytes
/// bit 0: list item separators `[` `]` `{` `}` `,`
/// bit 1: dict key and string value separators (same as above + `:`)
const LUT: [u8; 256] = {
  let mut t = [0u8; 256];
  t[b'[' as usize] = 3;
  t[b']' as usize] = 3;
  t[b'{' as usize] = 3;
  t[b'}' as usize] = 3;
  t[b',' as usize] = 3;
  t[b':' as usize] = 2;
  t
};

const STOP_LIST: u8 = 1;
const STOP_DICT: u8 = 2;

/// Parse one line of an inline collection; extra characters at the end of the line are an error
pub(crate) fn parse_with<'a, S: InlineSink<'a>>(
  input: &'a str,
  line_no: u32,
  sink: &mut S,
) -> Result<S::Val> {
  let mut p = Inline {
    input,
    byte_li: input.as_bytes(),
    pos: 0,
    line_no,
    seen_pool: SeenPool::new(),
  };
  let val = p.value(sink, 0)?;
  p.skip_ws();
  if p.pos < p.byte_li.len() {
    // Same as the official implementation: `extra {character|characters} after closing delimiter: ‘{}’.`
    // SAFETY: `p.pos < byte_li.len()`, and `skip_ws` only stops on character boundaries
    let extra = unsafe { input.get_unchecked(p.pos..) };
    let unit = if extra.chars().nth(1).is_some() {
      "characters"
    } else {
      "character"
    };
    return Err(SyntaxError::line(
      line_no,
      format!("extra {unit} after closing delimiter: ‘{extra}’."),
    ));
  }
  Ok(val)
}

/// Convenience entry: parse into a [`Value`] that mixes owned and borrowed data
pub fn parse(input: &str, line_no: u32) -> Result<Value<'_>> {
  let mut sink = ValueSink;
  parse_with(input, line_no, &mut sink)
}

struct Inline<'a> {
  input: &'a str,
  byte_li: &'a [u8],
  pos: usize,
  line_no: u32,
  seen_pool: SeenPool<'a>,
}

impl<'a> Inline<'a> {
  fn value<S: InlineSink<'a>>(&mut self, sink: &mut S, depth: usize) -> Result<S::Val> {
    // The lexer guarantees this is only called at `[` / `{`; other input returns an error instead of panicking, keeping the public entry safe for all input
    match self.peek_byte() {
      Some(b'[') => self.list(sink, depth),
      Some(b'{') => self.dict(sink, depth),
      _ => Err(self.err("inline value must start with ‘[’ or ‘{’.")),
    }
  }

  fn list<S: InlineSink<'a>>(&mut self, sink: &mut S, depth: usize) -> Result<S::Val> {
    if depth >= MAX_DEPTH {
      return Err(self.err(ERR_DEPTH));
    }
    self.pos += 1; // consume '['
    let mut acc = sink.list_new();
    if self.peek_byte() == Some(b']') {
      self.pos += 1;
      return Ok(sink.list_finish(acc));
    }
    loop {
      self.skip_ws();
      let item = match self.peek_byte() {
        Some(b'[') => self.list(sink, depth + 1)?,
        Some(b'{') => self.dict(sink, depth + 1)?,
        Some(b'}') => return Err(self.err(ERR_VALUE)),
        _ => sink.str_val(self.scan_slice(STOP_LIST)),
      };
      sink.list_push(&mut acc, item);
      self.skip_ws();
      match self.peek_byte() {
        Some(b',') => self.pos += 1,
        Some(b']') => {
          self.pos += 1;
          return Ok(sink.list_finish(acc));
        }
        Some(_) => {
          let c = self.cur_char();
          return Err(self.err(format!("expected ‘,’ or ‘]’, found ‘{c}’.")));
        }
        None => return Err(self.err(ERR_UNCLOSED)),
      }
    }
  }

  fn dict<S: InlineSink<'a>>(&mut self, sink: &mut S, depth: usize) -> Result<S::Val> {
    if depth >= MAX_DEPTH {
      return Err(self.err(ERR_DEPTH));
    }
    self.pos += 1; // consume '{'
    let mut acc = sink.dict_new();
    if self.peek_byte() == Some(b'}') {
      self.pos += 1;
      return Ok(sink.dict_finish(acc));
    }
    let mut seen = Seen::new();
    let res = (|| {
      loop {
        self.skip_ws();
        let key = self.scan_slice(STOP_DICT);
        match self.peek_byte() {
          Some(b':') => self.pos += 1,
          Some(_) => {
            let c = self.cur_char();
            return Err(self.err(format!("expected ‘:’, found ‘{c}’.")));
          }
          None => return Err(self.err(ERR_UNCLOSED)),
        }
        self.skip_ws();
        let val = match self.peek_byte() {
          Some(b'[') => self.list(sink, depth + 1)?,
          Some(b'{') => self.dict(sink, depth + 1)?,
          Some(b'}' | b',') => sink.str_val(""),
          _ => sink.str_val(self.scan_slice(STOP_DICT)),
        };
        if !seen.insert_borrowed(key, &mut self.seen_pool) {
          return Err(SyntaxError::dup_key(self.line_no, key));
        }
        sink.dict_push(&mut acc, key, val);
        self.skip_ws();
        match self.peek_byte() {
          Some(b',') => {
            self.pos += 1;
            if self.peek_byte() == Some(b'}') {
              return Err(self.err(ERR_VALUE));
            }
          }
          Some(b'}') => {
            self.pos += 1;
            return Ok(sink.dict_finish(acc));
          }
          Some(_) => {
            let c = self.cur_char();
            return Err(self.err(format!("expected ‘,’ or ‘}}’, found ‘{c}’.")));
          }
          None => return Err(self.err(ERR_UNCLOSED)),
        }
      }
    })();
    self.seen_pool.recycle(seen);
    res
  }

  /// Byte-table-driven scan to a delimiter byte; trims leading and trailing whitespace with zero copies and returns `&'a str`
  ///
  /// Trimming uses [`is_py_ws`] (the official `str.strip()` semantics, including VT/FF and U+001C..=U+001F),
  /// which trims 4 more ASCII separators that Python treats as whitespace than `str::trim` does
  #[inline]
  fn scan_slice(&mut self, mask: u8) -> &'a str {
    let start = self.pos;
    let b = self.byte_li;
    let mut i = start;
    // SAFETY: the loop condition ensures `i < b.len()`
    while i < b.len() && (LUT[unsafe { *b.get_unchecked(i) } as usize] & mask) == 0 {
      i += 1;
    }
    self.pos = i;
    // SAFETY: the delimiters are all single-byte ASCII, so `start` (entry position) and `i` both fall on UTF-8 character boundaries
    unsafe { self.input.get_unchecked(start..i) }.trim_matches(is_py_ws)
  }

  #[inline]
  fn peek_byte(&self) -> Option<u8> {
    self.byte_li.get(self.pos).copied()
  }

  fn cur_char(&self) -> char {
    self.input[self.pos..].chars().next().unwrap_or('\0')
  }

  /// Skip all Python `str.isspace()` whitespace (4 more than `str::trim`: `\x1c`..=`\x1f`),
  /// consistent with the trimming semantics of `is_py_ws` / `scan_slice`
  #[inline]
  fn skip_ws(&mut self) {
    let b = self.byte_li;
    // SAFETY: the loop condition ensures `pos < b.len()`
    while self.pos < b.len() && is_ascii_py_ws(unsafe { *b.get_unchecked(self.pos) }) {
      self.pos += 1;
    }
    if self.pos < b.len() {
      // SAFETY: `pos < b.len()`
      let ws_head = matches!(
        unsafe { *b.get_unchecked(self.pos) },
        0xC2 | 0xE1 | 0xE2 | 0xE3
      );
      if ws_head {
        // SAFETY: `pos < b.len()`, and `pos` stops on a character boundary
        let rest = unsafe { self.input.get_unchecked(self.pos..) };
        let trimmed = rest.trim_start_matches(is_py_ws);
        self.pos += rest.len() - trimmed.len();
      }
    }
  }

  fn err(&self, msg: impl Into<String>) -> SyntaxError {
    SyntaxError::line(self.line_no, msg)
  }
}
