//! SQL text auto-parameterization for the non-prepared plan cache.

use anydb_base::SqlType;

/// SQL text with safe literals replaced by positional placeholders.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NormalizedSql {
  /// Statement text with every extracted literal replaced by `$n`.
  pub text: String,
  /// Type of each extracted placeholder in placeholder order.
  pub param_type_li: Vec<SqlType>,
  /// Value text of each extracted literal in placeholder order.
  ///
  /// Strings are unquoted and unescaped; numbers keep their source spelling.
  /// A statement with existing
  /// placeholders leaves this list empty.
  pub param_text_li: Vec<String>,
}

/// Replaces string literals with bind placeholders.
///
/// Numeric literals stay in the SQL so plans keep their inferred operand types
/// and constant limits remain visible to pushdown planning. A statement that
/// already carries `$n` placeholders is returned unchanged, so a prepared
/// statement never mixes two numbering schemes.
pub fn normalize_sql(sql: &str) -> NormalizedSql {
  normalize_impl(sql, false)
}

/// Builds a canonical lookup key that also hides numeric literals in value
/// contexts (`=`, `<`, `>`, `IN`, arithmetic, `LIMIT`, `OFFSET`, commas, etc.)
/// while keeping `ORDER BY` / `GROUP BY` positional numbers and type modifiers
/// intact.
pub fn normalize_sql_key(sql: &str) -> NormalizedSql {
  normalize_impl(sql, true)
}

/// Significant preceding token kind used for syntax-aware numeric key normalization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PrevTok {
  None,
  IdentOrLiteral,
  OrderOrGroup,
  ClauseBy,
  Comma,
  OpenParen,
  ValueOp,
  ValueKw,
}

/// Tracks parenthesis-scoped type modifiers, `ORDER BY` / `GROUP BY` clauses,
/// and `LIMIT` / `OFFSET` / `FETCH` clauses.
struct KeyLexState {
  prev: PrevTok,
  paren_depth: usize,
  pending_type_mod: bool,
  type_mod_depth: Option<usize>,
  pos_clause_depth: Option<usize>,
  limit_clause_depth: Option<usize>,
}

impl KeyLexState {
  const fn new() -> Self {
    Self {
      prev: PrevTok::None,
      paren_depth: 0,
      pending_type_mod: false,
      type_mod_depth: None,
      pos_clause_depth: None,
      limit_clause_depth: None,
    }
  }

  fn on_word(&mut self, token: &str) {
    if is_limit_clause_kw(token) {
      if self.pos_clause_depth == Some(self.paren_depth) {
        self.pos_clause_depth = None;
      }
      self.limit_clause_depth = Some(self.paren_depth);
      self.pending_type_mod = false;
      self.prev = PrevTok::IdentOrLiteral;
      return;
    }
    if self.limit_clause_depth == Some(self.paren_depth) && !is_limit_clause_cont_kw(token) {
      self.limit_clause_depth = None;
    }
    if is_pos_clause_kw(token) {
      if self.pos_clause_depth == Some(self.paren_depth) {
        self.pos_clause_depth = None;
      }
      self.pending_type_mod = false;
      self.prev = PrevTok::OrderOrGroup;
      return;
    }
    if token.eq_ignore_ascii_case("BY") && self.prev == PrevTok::OrderOrGroup {
      self.pos_clause_depth = Some(self.paren_depth);
      self.pending_type_mod = false;
      self.prev = PrevTok::ClauseBy;
      return;
    }
    if self.pos_clause_depth == Some(self.paren_depth) && is_pos_clause_end_kw(token) {
      self.pos_clause_depth = None;
    }
    if is_type_mod_name(token) {
      self.pending_type_mod = true;
      self.prev = PrevTok::IdentOrLiteral;
      return;
    }
    self.pending_type_mod = false;
    self.prev = if is_value_kw(token) {
      PrevTok::ValueKw
    } else {
      PrevTok::IdentOrLiteral
    };
  }

  fn on_punct(&mut self, ch: char) {
    match ch {
      '(' => {
        self.paren_depth = self.paren_depth.saturating_add(1);
        if self.pending_type_mod && self.type_mod_depth.is_none() {
          self.type_mod_depth = Some(self.paren_depth);
        }
        self.pending_type_mod = false;
        self.prev = PrevTok::OpenParen;
      }
      ')' => {
        if self.type_mod_depth == Some(self.paren_depth) {
          self.type_mod_depth = None;
        }
        if self.pos_clause_depth == Some(self.paren_depth) {
          self.pos_clause_depth = None;
        }
        if self.limit_clause_depth == Some(self.paren_depth) {
          self.limit_clause_depth = None;
        }
        self.paren_depth = self.paren_depth.saturating_sub(1);
        self.pending_type_mod = false;
        self.prev = PrevTok::IdentOrLiteral;
      }
      ',' => {
        self.pending_type_mod = false;
        self.prev = PrevTok::Comma;
      }
      ';' => {
        self.pos_clause_depth = None;
        self.limit_clause_depth = None;
        self.type_mod_depth = None;
        self.pending_type_mod = false;
        self.prev = PrevTok::None;
      }
      '=' | '<' | '>' | '!' | '~' | '[' | '?' => {
        self.pending_type_mod = false;
        self.prev = PrevTok::ValueOp;
      }
      '+' | '-' => {
        // Unary signs keep `ValueOp` (e.g. `id = -1`, `IN (-1, 6)`), while
        // binary addition/subtraction preserves literal operand types.
        self.pending_type_mod = false;
        self.prev = if self.prev == PrevTok::IdentOrLiteral {
          PrevTok::IdentOrLiteral
        } else {
          PrevTok::ValueOp
        };
      }
      '*' | '/' | '%' | '^' | '&' | '|' => {
        self.pending_type_mod = false;
        self.prev = PrevTok::IdentOrLiteral;
      }
      _ => {
        self.pending_type_mod = false;
        self.prev = PrevTok::IdentOrLiteral;
      }
    }
  }

  /// Whether a numeric literal at the current lexer position should become `$n`.
  fn should_param_number(&self) -> bool {
    if self.type_mod_depth.is_some() {
      return false;
    }
    if self.limit_clause_depth == Some(self.paren_depth) {
      return false;
    }
    if self.pos_clause_depth == Some(self.paren_depth)
      && matches!(self.prev, PrevTok::ClauseBy | PrevTok::Comma)
    {
      return false;
    }
    matches!(
      self.prev,
      PrevTok::ValueOp | PrevTok::ValueKw | PrevTok::OpenParen | PrevTok::Comma
    )
  }
}

fn is_limit_clause_kw(token: &str) -> bool {
  matches_kw(token, &["LIMIT", "OFFSET", "FETCH"])
}

fn is_limit_clause_cont_kw(token: &str) -> bool {
  matches_kw(
    token,
    &[
      "LIMIT", "OFFSET", "FETCH", "FIRST", "NEXT", "ROW", "ROWS", "ONLY", "WITH", "TIES",
      "PERCENT", "ALL",
    ],
  )
}

fn is_pos_clause_kw(token: &str) -> bool {
  token.eq_ignore_ascii_case("ORDER") || token.eq_ignore_ascii_case("GROUP")
}

fn is_pos_clause_end_kw(token: &str) -> bool {
  matches_kw(
    token,
    &[
      "LIMIT",
      "OFFSET",
      "FETCH",
      "FOR",
      "HAVING",
      "WINDOW",
      "UNION",
      "INTERSECT",
      "EXCEPT",
      "INTO",
      "RETURNING",
      "WHERE",
      "FROM",
      "VALUES",
      "SET",
    ],
  )
}

fn is_type_mod_name(token: &str) -> bool {
  matches_kw(
    token,
    &[
      "VARCHAR",
      "NVARCHAR",
      "CHAR",
      "CHARACTER",
      "VARYING",
      "NUMERIC",
      "DECIMAL",
      "DEC",
      "FLOAT",
      "TIMESTAMP",
      "TIMESTAMPTZ",
      "TIME",
      "TIMETZ",
      "INTERVAL",
      "BIT",
      "VARBIT",
      "BINARY",
      "VARBINARY",
      "YEAR",
      "DATETIME",
    ],
  )
}

fn is_value_kw(token: &str) -> bool {
  matches_kw(
    token,
    &[
      "IN",
      "BETWEEN",
      "AND",
      "OR",
      "NOT",
      "LIKE",
      "ILIKE",
      "SIMILAR",
      "THEN",
      "ELSE",
      "WHEN",
      "CASE",
      "VALUES",
      "DEFAULT",
      "IS",
      "DISTINCT",
      "ALL",
      "ANY",
      "SOME",
      "ON",
      "HAVING",
      "WHERE",
      "SET",
      "RETURN",
      "RETURNING",
      "USING",
      "DIV",
      "MOD",
      "OVERLAPS",
      "AT",
    ],
  )
}

fn matches_kw(token: &str, kw_li: &[&str]) -> bool {
  kw_li.iter().any(|kw| token.eq_ignore_ascii_case(kw))
}

fn normalize_impl(sql: &str, numeric_key: bool) -> NormalizedSql {
  let bytes = sql.as_bytes();
  let mut out = String::with_capacity(sql.len());
  let mut param_type_li = Vec::new();
  let mut param_text_li = Vec::new();
  let mut state = KeyLexState::new();
  let mut i = 0usize;
  while i < bytes.len() {
    let byte = bytes[i];
    if byte == b'$' {
      if bytes.get(i + 1).is_some_and(u8::is_ascii_digit) {
        // Existing placeholders make this already parameterized.
        return NormalizedSql {
          text: sql.to_owned(),
          param_type_li: Vec::new(),
          param_text_li: Vec::new(),
        };
      }
      if let Some(end) = dollar_quote_end(bytes, i) {
        out.push_str(&sql[i..end]);
        state.pending_type_mod = false;
        state.prev = PrevTok::IdentOrLiteral;
        i = end;
        continue;
      }
      out.push('$');
      i += 1;
      continue;
    }
    if byte == b'\'' {
      let end = scan_string(bytes, i, false);
      out.push('$');
      push_param_number(&mut out, param_type_li.len() + 1);
      param_type_li.push(SqlType::Text);
      param_text_li.push(decode_string_literal(sql, bytes, i, end, false));
      state.pending_type_mod = false;
      state.prev = PrevTok::IdentOrLiteral;
      i = end;
      continue;
    }
    if byte == b'"' {
      let end = scan_quoted(bytes, i, b'"');
      out.push_str(&sql[i..end]);
      state.pending_type_mod = false;
      state.prev = PrevTok::IdentOrLiteral;
      i = end;
      continue;
    }
    if byte == b'-' && bytes.get(i + 1) == Some(&b'-') {
      let end = bytes[i..]
        .iter()
        .position(|byte| *byte == b'\n')
        .map_or(bytes.len(), |offset| i + offset);
      out.push_str(&sql[i..end]);
      i = end;
      continue;
    }
    if byte == b'/' && bytes.get(i + 1) == Some(&b'*') {
      let end = scan_block_comment(bytes, i);
      out.push_str(&sql[i..end]);
      i = end;
      continue;
    }
    if is_ident_start(byte) {
      let start = i;
      i += 1;
      while bytes.get(i).is_some_and(|byte| is_ident_body(*byte)) {
        i += 1;
      }
      let token = &sql[start..i];
      // One `E`/`e` directly before a quote opens an escape string and one
      // `N`/`n` a national string; the whole token parameterizes instead of
      // leaving a dangling prefix behind. A national string scans like a
      // plain string because its prefix never enables backslash escapes.
      let escape_prefix = matches!(token, "E" | "e");
      if (escape_prefix || matches!(token, "N" | "n")) && bytes.get(i) == Some(&b'\'') {
        let end = scan_string(bytes, i, escape_prefix);
        out.push('$');
        push_param_number(&mut out, param_type_li.len() + 1);
        param_type_li.push(SqlType::Text);
        param_text_li.push(decode_string_literal(sql, bytes, i, end, escape_prefix));
        state.pending_type_mod = false;
        state.prev = PrevTok::IdentOrLiteral;
        i = end;
        continue;
      }
      out.push_str(token);
      state.on_word(token);
      continue;
    }
    if byte.is_ascii_digit() {
      let (ty, end) = scan_number(bytes, i);
      if numeric_key && state.should_param_number() && !followed_by_arith_or_cast(bytes, end) {
        out.push('$');
        push_param_number(&mut out, param_type_li.len() + 1);
        param_type_li.push(ty);
        param_text_li.push(sql[i..end].to_owned());
      } else {
        out.push_str(&sql[i..end]);
      }
      state.pending_type_mod = false;
      state.prev = PrevTok::IdentOrLiteral;
      i = end;
      continue;
    }
    let mut chars = sql[i..].chars();
    match chars.next() {
      Some(ch) => {
        out.push(ch);
        if !ch.is_whitespace() {
          state.on_punct(ch);
        }
        i += ch.len_utf8();
      }
      None => break,
    }
  }
  NormalizedSql {
    text: out,
    param_type_li,
    param_text_li,
  }
}

/// Decodes one single-quoted string literal between `start` and `end`.
///
/// The returned value is the literal body without its surrounding quotes and
/// with doubled quotes (and backslash escapes for `E'...'`) resolved.
fn decode_string_literal(
  sql: &str,
  bytes: &[u8],
  start: usize,
  end: usize,
  backslash: bool,
) -> String {
  let body_end = if end > start + 1 && bytes.get(end - 1) == Some(&b'\'') {
    end - 1
  } else {
    end
  };
  let mut out = String::with_capacity(body_end.saturating_sub(start + 1));
  let mut i = start + 1;
  while i < body_end {
    if backslash && bytes[i] == b'\\' && i + 1 < body_end {
      let next = bytes[i + 1];
      match next {
        b'n' => out.push('\n'),
        b'r' => out.push('\r'),
        b't' => out.push('\t'),
        b'b' => out.push('\u{0008}'),
        b'f' => out.push('\u{000c}'),
        b'\\' => out.push('\\'),
        b'\'' => out.push('\''),
        b'"' => out.push('"'),
        other => out.push(other as char),
      }
      i += 2;
      continue;
    }
    if bytes[i] == b'\'' && i + 1 < body_end && bytes[i + 1] == b'\'' {
      out.push('\'');
      i += 2;
      continue;
    }
    let ch = sql[i..].chars().next().unwrap_or('\0');
    out.push(ch);
    i += ch.len_utf8();
  }
  out
}

/// Whether the numeric token ending at `end` is followed by an arithmetic/bitwise
/// operator or explicit `::` cast, where parameterizing alters inferred operand typing.
fn followed_by_arith_or_cast(bytes: &[u8], end: usize) -> bool {
  let mut j = end;
  while bytes.get(j).is_some_and(u8::is_ascii_whitespace) {
    j += 1;
  }
  let Some(&next) = bytes.get(j) else {
    return false;
  };
  let rest = &bytes[j..];
  if rest.starts_with(b"--") || rest.starts_with(b"/*") {
    return false;
  }
  matches!(
    next,
    b'+' | b'-' | b'*' | b'/' | b'%' | b'^' | b'&' | b'|'
  ) || rest.starts_with(b"::")
    || rest.starts_with(b"<<")
    || rest.starts_with(b">>")
}

/// Appends `n` as the digits of a placeholder.
fn push_param_number(out: &mut String, n: usize) {
  out.push_str(n.to_string().as_str());
}

/// Whether `byte` can start an unquoted identifier.
fn is_ident_start(byte: u8) -> bool {
  byte.is_ascii_alphabetic() || byte == b'_'
}

/// Whether `byte` can continue an unquoted identifier.
fn is_ident_body(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$'
}

/// Scans a numeric literal and infers its bind type.
fn scan_number(bytes: &[u8], start: usize) -> (SqlType, usize) {
  let mut i = start;
  let mut float = false;
  while let Some(byte) = bytes.get(i) {
    match byte {
      b'0'..=b'9' => i += 1,
      b'.' if bytes.get(i + 1).is_some_and(u8::is_ascii_digit) => {
        float = true;
        i += 1;
      }
      b'e' | b'E' => {
        let mut next = i + 1;
        if bytes
          .get(next)
          .is_some_and(|byte| matches!(byte, b'+' | b'-'))
        {
          next += 1;
        }
        if bytes.get(next).is_some_and(u8::is_ascii_digit) {
          float = true;
          i = next;
        } else {
          break;
        }
      }
      _ => break,
    }
  }
  (
    if float {
      SqlType::Float8
    } else {
      SqlType::Int8
    },
    i,
  )
}

/// Scans a single-quoted string, honouring doubled quotes and `E''` escapes.
///
/// `backslash` is set only for a string whose `E`/`e` prefix the lexer kept,
/// so an identifier that merely ends in `E` never enables escapes.
fn scan_string(bytes: &[u8], start: usize, backslash: bool) -> usize {
  let mut i = start + 1;
  while let Some(byte) = bytes.get(i) {
    match byte {
      b'\\' if backslash => i += 2,
      b'\'' if bytes.get(i + 1) == Some(&b'\'') => i += 2,
      b'\'' => {
        i += 1;
        break;
      }
      _ => i += 1,
    }
  }
  i.min(bytes.len())
}

/// Scans a quoted identifier and returns the exclusive end offset.
fn scan_quoted(bytes: &[u8], start: usize, quote: u8) -> usize {
  let mut i = start + 1;
  while let Some(byte) = bytes.get(i) {
    if *byte == quote {
      if bytes.get(i + 1) == Some(&quote) {
        i += 2;
      } else {
        return i + 1;
      }
    } else {
      i += 1;
    }
  }
  bytes.len()
}

/// Scans a `/* ... */` comment, including nested comments.
fn scan_block_comment(bytes: &[u8], start: usize) -> usize {
  let mut depth = 1usize;
  let mut i = start + 2;
  while let Some(byte) = bytes.get(i) {
    match (byte, bytes.get(i + 1)) {
      (b'/', Some(b'*')) => {
        depth += 1;
        i += 2;
      }
      (b'*', Some(b'/')) => {
        depth = depth.saturating_sub(1);
        i += 2;
        if depth == 0 {
          return i;
        }
      }
      _ => i += 1,
    }
  }
  bytes.len()
}

/// Returns the end of a `$tag$ ... $tag$` string when one starts at `start`.
///
/// A tag with no closing counterpart still consumes the whole tail, so an
/// unterminated dollar quote never degrades into per-character output.
fn dollar_quote_end(bytes: &[u8], start: usize) -> Option<usize> {
  let mut tag_end = start + 1;
  while let Some(byte) = bytes.get(tag_end) {
    if *byte == b'$' {
      break;
    }
    if !is_ident_body(*byte) {
      return None;
    }
    tag_end += 1;
  }
  if bytes.get(tag_end) != Some(&b'$') {
    return None;
  }
  let tag = bytes.get(start..=tag_end)?;
  let mut i = tag_end + 1;
  // Once fewer bytes than the tag remain, no later offset can close the
  // string either, so the tail is body and the loop falls through.
  while i + tag.len() <= bytes.len() {
    if bytes[i] == b'$' && &bytes[i..i + tag.len()] == tag {
      return Some(i + tag.len());
    }
    i += 1;
  }
  Some(bytes.len())
}
