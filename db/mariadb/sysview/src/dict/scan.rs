//! Best-effort scanner over one stored `CREATE` definition.
//!
//! The dictionary renderer slices the submitted routine and trigger text into
//! its body, firing parts and parameter declarations without a full parse, so
//! `information_schema` and `SHOW` can answer from the stored payload alone.

use super::program::{DictParam, DictProgramKind};

/// Trailing words that still belong to a type spelling.
pub(super) const TYPE_TAIL_WORD_LI: [&str; 5] =
  ["unsigned", "signed", "zerofill", "precision", "varying"];

/// Splits `s` at the top-level occurrences of `sep`, ignoring quoted text.
pub(super) fn split_top_level(s: &str, sep: char) -> Vec<&str> {
  let mut out = Vec::new();
  let mut depth = 0usize;
  let mut start = 0usize;
  let mut quote = None;
  for (index, ch) in s.char_indices() {
    match quote {
      Some(open) if ch == open => quote = None,
      Some(_) => {}
      None => match ch {
        '\'' | '"' => quote = Some(ch),
        '(' => depth = depth.saturating_add(1),
        ')' => depth = depth.saturating_sub(1),
        _ if ch == sep && depth == 0 => {
          out.push(&s[start..index]);
          start = index + ch.len_utf8();
        }
        _ => {}
      },
    }
  }
  out.push(&s[start..]);
  out
}

/// Parses one `[MODE] name type` parameter declaration.
pub(super) fn parse_param(spec: &str) -> Option<DictParam> {
  let mut scan = Scan::new(spec);
  let mode = if scan.eat_word("IN") {
    "IN"
  } else if scan.eat_word("OUT") {
    "OUT"
  } else if scan.eat_word("INOUT") {
    "INOUT"
  } else {
    "IN"
  };
  scan.skip_blank();
  let name_len = scan.token_len();
  if name_len == 0 {
    return None;
  }
  let name = spec[scan.pos..scan.pos + name_len]
    .trim_matches('`')
    .to_owned();
  scan.pos += name_len;
  let (start, end) = scan.type_span();
  let mut param = parse_param_type(scan.s[start..end].trim())?;
  param.mode = mode;
  param.name = name;
  Some(param)
}

/// Parses one type spelling into a parameter descriptor.
pub(super) fn parse_param_type(type_text: &str) -> Option<DictParam> {
  let mut scan = Scan::new(type_text);
  scan.skip_blank();
  let base_len = scan.token_len();
  if base_len == 0 {
    return None;
  }
  let base = type_text[..base_len].to_ascii_lowercase();
  scan.pos += base_len;
  let (num_lo, num_hi) = scan.skip_length_group();
  let mut dtd = match (num_lo, num_hi) {
    (Some(lo), Some(hi)) => format!("{base}({lo},{hi})"),
    (Some(lo), None) | (None, Some(lo)) => format!("{base}({lo})"),
    (None, None) => base.clone(),
  };
  for word in scan.skip_type_tail() {
    dtd.push(' ');
    dtd.push_str(&word.to_ascii_lowercase());
  }
  let mut param = DictParam {
    mode: "",
    name: String::new(),
    data_type: base.clone(),
    dtd,
    char_len: None,
    num_precision: None,
    num_scale: None,
    datetime_precision: None,
    with_charset: matches!(
      base.as_str(),
      "char" | "varchar" | "text" | "tinytext" | "mediumtext" | "longtext" | "enum" | "set"
    ),
  };
  match base.as_str() {
    "char" | "varchar" | "binary" | "varbinary" => param.char_len = num_lo,
    "decimal" | "dec" | "numeric" | "fixed" => {
      param.num_precision = num_lo;
      param.num_scale = Some(num_hi.unwrap_or(0).min(i64::MAX as u64) as i64);
    }
    "datetime" | "timestamp" | "time" => param.datetime_precision = num_lo,
    "tinyint" | "int1" | "bool" | "boolean" => param.num_precision = Some(3),
    "smallint" | "int2" => param.num_precision = Some(5),
    "mediumint" | "int3" => param.num_precision = Some(7),
    "int" | "integer" | "int4" | "serial" => param.num_precision = Some(10),
    "bigint" | "int8" => param.num_precision = Some(19),
    "float" | "float4" => param.num_precision = Some(12),
    "double" | "real" | "float8" => param.num_precision = Some(22),
    _ => {}
  }
  if matches!(
    base.as_str(),
    "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint"
  ) {
    param.num_scale = Some(0);
  }
  Some(param)
}

/// Byte-level cursor over one stored definition.
pub(super) struct Scan<'a> {
  /// Scanned text.
  pub(super) s: &'a str,
  /// Current byte offset.
  pub(super) pos: usize,
}

impl<'a> Scan<'a> {
  /// Starts one cursor.
  pub(super) fn new(s: &'a str) -> Self {
    Self { s, pos: 0 }
  }

  /// Remaining text after the cursor.
  pub(super) fn rest(&self) -> &'a str {
    &self.s[self.pos..]
  }

  /// Skips whitespace.
  pub(super) fn skip_blank(&mut self) {
    let tail = &self.s[self.pos..];
    self.pos += tail.len() - tail.trim_start().len();
  }

  /// Length of the next identifier token: a backtick run or a bare word.
  pub(super) fn token_len(&self) -> usize {
    let tail = &self.s.as_bytes()[self.pos..];
    if tail.first() == Some(&b'`') {
      let mut i = 1;
      while i < tail.len() {
        if tail[i] == b'`' {
          if tail.get(i + 1) == Some(&b'`') {
            i += 2;
            continue;
          }
          return i + 1;
        }
        i += 1;
      }
      return tail.len();
    }
    tail
      .iter()
      .take_while(|byte| byte.is_ascii_alphanumeric() || **byte == b'_' || **byte == b'$')
      .count()
  }

  /// Consumes the next token when it spells `kw` case-insensitively.
  pub(super) fn eat_word(&mut self, kw: &str) -> bool {
    self.skip_blank();
    let len = self.token_len();
    if self.s[self.pos..self.pos + len].eq_ignore_ascii_case(kw) {
      self.pos += len;
      true
    } else {
      false
    }
  }

  /// Consumes one punctuation byte.
  pub(super) fn eat_ch(&mut self, ch: u8) -> bool {
    self.skip_blank();
    if self.s.as_bytes().get(self.pos) == Some(&ch) {
      self.pos += 1;
      true
    } else {
      false
    }
  }

  /// Skips one dotted identifier chain (`db`.`tbl` or tbl).
  pub(super) fn skip_name(&mut self) {
    loop {
      self.skip_blank();
      let len = self.token_len();
      if len == 0 {
        return;
      }
      self.pos += len;
      if !self.eat_ch(b'.') {
        return;
      }
    }
  }

  /// Skips a balanced parenthesized group, returning its content span.
  pub(super) fn skip_paren_group(&mut self) -> Option<(usize, usize)> {
    self.skip_blank();
    if self.s.as_bytes().get(self.pos) != Some(&b'(') {
      return None;
    }
    let buf = self.s.as_bytes();
    let start = self.pos + 1;
    let mut depth = 1usize;
    let mut i = start;
    while i < buf.len() {
      match buf[i] {
        b'\'' | b'"' => i = skip_quoted(buf, i),
        b'(' => depth = depth.saturating_add(1),
        b')' => {
          depth = depth.saturating_sub(1);
          if depth == 0 {
            self.pos = i + 1;
            return Some((start, i));
          }
        }
        _ => {}
      }
      i += 1;
    }
    None
  }

  /// Skips a trailing `(n[,m])` group, returning its numeric members.
  pub(super) fn skip_length_group(&mut self) -> (Option<u64>, Option<u64>) {
    let Some((start, end)) = self.skip_paren_group() else {
      return (None, None);
    };
    let mut num_iter = self.s[start..end]
      .split(',')
      .map(|part| part.trim().parse::<u64>().ok());
    let lo = num_iter.next().flatten();
    let hi = num_iter.next().flatten();
    (lo, hi)
  }

  /// Skips trailing words that still belong to the type spelling.
  pub(super) fn skip_type_tail(&mut self) -> Vec<&'a str> {
    let mut out = Vec::new();
    loop {
      self.skip_blank();
      let len = self.token_len();
      if len == 0 {
        return out;
      }
      let word = &self.s[self.pos..self.pos + len];
      if !TYPE_TAIL_WORD_LI
        .iter()
        .any(|kw| word.eq_ignore_ascii_case(kw))
      {
        return out;
      }
      out.push(word);
      self.pos += len;
    }
  }

  /// Skips one full type spelling, returning its text span.
  pub(super) fn type_span(&mut self) -> (usize, usize) {
    self.skip_blank();
    let start = self.pos;
    self.pos += self.token_len();
    let _ = self.skip_length_group();
    let _ = self.skip_type_tail();
    (start, self.pos)
  }

  /// Consumes the definition header up to the body for `kind`.
  ///
  /// Walks `CREATE [OR REPLACE] [DEFINER = user@host] PROCEDURE|FUNCTION
  /// name (params) [RETURNS type] [characteristics]` for routines and
  /// `CREATE [DEFINER = user@host] TRIGGER name moment event ON tbl
  /// [FOR EACH ROW] [FOLLOWS|PRECEDES name]` for triggers. On any unexpected
  /// spelling the cursor stops and the caller renders best-effort text.
  pub(super) fn eat_header(&mut self, kind: DictProgramKind) {
    self.eat_routine_head(kind);
    if kind == DictProgramKind::Trigger {
      if !self.eat_word("BEFORE") {
        let _ = self.eat_word("AFTER");
      }
      for word in ["INSERT", "UPDATE", "DELETE"] {
        if self.eat_word(word) {
          break;
        }
      }
      let _ = self.eat_word("ON");
      self.skip_name();
      if self.eat_word("FOR") {
        let _ = self.eat_word("EACH");
        let _ = self.eat_word("ROW");
      }
      if self.eat_word("FOLLOWS") || self.eat_word("PRECEDES") {
        self.skip_name();
      }
      if self.eat_word("DISABLE") {
        let _ = self.eat_word("ON");
        let _ = self.eat_word("SLAVE");
      }
      return;
    }
    let _ = self.skip_paren_group();
    if self.eat_word("RETURNS") {
      let _ = self.type_span();
    }
    self.eat_characteristic_li();
  }

  /// Consumes `CREATE [OR REPLACE] [DEFINER = user@host] <keyword> name`.
  pub(super) fn eat_routine_head(&mut self, kind: DictProgramKind) {
    let keyword = match kind {
      DictProgramKind::Procedure => "PROCEDURE",
      DictProgramKind::Function => "FUNCTION",
      DictProgramKind::Trigger => "TRIGGER",
    };
    if !self.eat_word("CREATE") {
      return;
    }
    if self.eat_word("OR") {
      let _ = self.eat_word("REPLACE");
    }
    if self.eat_word("DEFINER") {
      let _ = self.eat_ch(b'=');
      self.skip_name();
      let _ = self.eat_ch(b'@');
      self.skip_name();
    }
    if !self.eat_word(keyword) {
      return;
    }
    self.skip_name();
  }

  /// Consumes routine characteristic clauses preceding the body.
  pub(super) fn eat_characteristic_li(&mut self) {
    loop {
      self.skip_blank();
      let len = self.token_len();
      if len == 0 {
        return;
      }
      let word = &self.s[self.pos..self.pos + len];
      if !matches!(
        word.to_ascii_lowercase().as_str(),
        "language"
          | "sql"
          | "deterministic"
          | "not"
          | "contains"
          | "no"
          | "reads"
          | "modifies"
          | "data"
          | "security"
          | "definer"
          | "invoker"
          | "comment"
      ) {
        return;
      }
      self.pos += len;
      if word.eq_ignore_ascii_case("comment") {
        self.skip_quoted_literal();
      }
    }
  }

  /// Skips one single- or double-quoted literal with backslash escapes.
  pub(super) fn skip_quoted_literal(&mut self) {
    self.skip_blank();
    let buf = self.s.as_bytes();
    let Some(&quote) = buf.get(self.pos) else {
      return;
    };
    if quote == b'\'' || quote == b'"' {
      self.pos = skip_quoted(buf, self.pos);
    }
  }
}

/// Returns the offset one past the closing quote starting at `start`.
pub(super) fn skip_quoted(buf: &[u8], start: usize) -> usize {
  let quote = buf[start];
  let mut i = start + 1;
  while i < buf.len() {
    match buf[i] {
      b'\\' => i = i.saturating_add(2),
      _ if buf[i] == quote => {
        if buf.get(i + 1) == Some(&quote) {
          i += 2;
        } else {
          return i + 1;
        }
      }
      _ => i += 1,
    }
  }
  buf.len()
}
