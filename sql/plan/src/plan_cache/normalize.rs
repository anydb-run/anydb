//! SQL text auto-parameterization for the non-prepared plan cache.

use anydb_spi_type::SqlType;
use pg_sql_lex::{ErrorKind, Lexer, NumKind, StrKind, TokenKind, word};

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
  let mut lexer = Lexer::new(sql);
  let mut copied = 0usize;
  loop {
    let token = match lexer.next_token() {
      Ok(token) => token,
      Err(err) => {
        let pos = err.pos as usize;
        if err.kind == ErrorKind::Syntax && pos < sql.len() {
          let ch = sql[pos..].chars().next().unwrap_or('\0');
          let ch_len = ch.len_utf8();
          out.push_str(&sql[copied..pos + ch_len]);
          if ch != '$' && !ch.is_whitespace() {
            state.on_punct(ch);
          }
          copied = pos + ch_len;
          lexer = Lexer::at(sql, copied);
          continue;
        }
        out.push_str(&sql[copied..]);
        break;
      }
    };
    if matches!(&token.kind, TokenKind::Eof) {
      out.push_str(&sql[copied..]);
      break;
    }
    let start = token.span.0 as usize;
    let end = token.span.1 as usize;
    out.push_str(&sql[copied..start]);
    copied = end;
    // A one-byte `N` before a quote is the national-string prefix; skip it so
    // the following string token replaces the whole literal with one bind.
    if matches!(&token.kind, TokenKind::Keyword { text, .. } if *text == word::NCHAR)
      && end == start + 1
      && bytes.get(end) == Some(&b'\'')
    {
      continue;
    }
    match token.kind {
      TokenKind::Param(_) => {
        // Existing placeholders make this already parameterized.
        return NormalizedSql {
          text: sql.to_owned(),
          param_type_li: Vec::new(),
          param_text_li: Vec::new(),
        };
      }
      TokenKind::String { value, kind } => {
        let slice = &sql[start..end];
        if slice.starts_with('$') {
          // Dollar-quoted strings keep their original spelling.
          out.push_str(slice);
        } else {
          let prefix_len = match kind {
            StrKind::Standard | StrKind::Escape => 0,
            StrKind::Unicode => 2,
            StrKind::Bit | StrKind::Hex => 1,
          };
          if prefix_len > 0 {
            out.push_str(&sql[start..start + prefix_len]);
          }
          out.push('$');
          push_param_number(&mut out, param_type_li.len() + 1);
          param_type_li.push(SqlType::Text);
          param_text_li.push(value.as_str().to_owned());
        }
        state.pending_type_mod = false;
        state.prev = PrevTok::IdentOrLiteral;
      }
      TokenKind::Number { kind, .. } => {
        let ty = if kind == NumKind::Float {
          SqlType::Float8
        } else {
          SqlType::Int8
        };
        if numeric_key && state.should_param_number() && !followed_by_arith_or_cast(bytes, end) {
          out.push('$');
          push_param_number(&mut out, param_type_li.len() + 1);
          param_type_li.push(ty);
          param_text_li.push(sql[start..end].to_owned());
        } else {
          out.push_str(&sql[start..end]);
        }
        state.pending_type_mod = false;
        state.prev = PrevTok::IdentOrLiteral;
      }
      TokenKind::Keyword { .. } => {
        out.push_str(&sql[start..end]);
        state.on_word(&sql[start..end]);
      }
      TokenKind::Ident { quoted, .. } => {
        out.push_str(&sql[start..end]);
        if quoted {
          state.pending_type_mod = false;
          state.prev = PrevTok::IdentOrLiteral;
        } else {
          state.on_word(&sql[start..end]);
        }
      }
      _ => {
        out.push_str(&sql[start..end]);
        for ch in sql[start..end].chars() {
          if !ch.is_whitespace() {
            state.on_punct(ch);
          }
        }
      }
    }
  }
  NormalizedSql {
    text: out,
    param_type_li,
    param_text_li,
  }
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
  matches!(next, b'+' | b'-' | b'*' | b'/' | b'%' | b'^' | b'&' | b'|')
    || rest.starts_with(b"::")
    || rest.starts_with(b"<<")
    || rest.starts_with(b">>")
}

/// Appends `n` as the digits of a placeholder.
fn push_param_number(out: &mut String, n: usize) {
  out.push_str(n.to_string().as_str());
}
