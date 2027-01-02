//! SQL text auto-parameterization for the non-prepared plan cache.

use anydb_spi_type::SqlType;
use pg_sql_lex::{ErrorKind, KeywordInfo, Lexer, NumKind, StrKind, Token, TokenKind, word};

use super::{guc_bits, in_fold::try_fold_in_list};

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
  normalize_sql_with_guc(sql, guc_bits::STANDARD_CONFORMING_STRINGS)
}

/// Replaces string literals with bind placeholders under session `guc_bits`.
pub fn normalize_sql_with_guc(sql: &str, session_guc_bits: u64) -> NormalizedSql {
  let scs = (session_guc_bits & guc_bits::STANDARD_CONFORMING_STRINGS) != 0;
  normalize_impl(sql, false, scs)
}

/// Builds a canonical lookup key that also hides numeric literals in value
/// contexts (`=`, `<`, `>`, `IN`, arithmetic, `LIMIT`, `OFFSET`, commas, etc.)
/// while keeping `ORDER BY` / `GROUP BY` positional numbers and type modifiers
/// intact.
pub fn normalize_sql_key(sql: &str) -> NormalizedSql {
  normalize_sql_key_with_guc(sql, guc_bits::STANDARD_CONFORMING_STRINGS)
}

/// Builds a canonical lookup key under session `guc_bits` (respecting
/// `standard_conforming_strings` for backslash escapes inside `'...'`).
pub fn normalize_sql_key_with_guc(sql: &str, session_guc_bits: u64) -> NormalizedSql {
  let scs = (session_guc_bits & guc_bits::STANDARD_CONFORMING_STRINGS) != 0;
  normalize_impl(sql, true, scs)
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
/// `LIMIT` / `OFFSET` / `FETCH` clauses, and expression boundaries for `IN` folding.
struct KeyLexState {
  prev: PrevTok,
  paren_depth: usize,
  pending_type_mod: bool,
  type_mod_depth: Option<usize>,
  pos_clause_depth: Option<usize>,
  limit_clause_depth: Option<usize>,
  can_end_expr: bool,
  after_typecast: bool,
  /// Per-parenthesis `(cmp_prefix, pending_between_and)` flags.
  depth_state_li: Vec<(bool, bool)>,
  /// Saved `(paren_depth, cmp_prefix, pending_between_and)` for open `CASE` blocks.
  case_stack: Vec<(usize, bool, bool)>,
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
      can_end_expr: false,
      after_typecast: false,
      depth_state_li: Vec::new(),
      case_stack: Vec::new(),
    }
  }

  fn depth_state(&self) -> (bool, bool) {
    self
      .depth_state_li
      .get(self.paren_depth)
      .copied()
      .unwrap_or((false, false))
  }

  fn cmp_prefix_at_depth(&self) -> bool {
    self.depth_state().0
  }

  fn set_depth_state(&mut self, cmp_prefix: bool, pending_between: bool) {
    if self.depth_state_li.len() <= self.paren_depth {
      self
        .depth_state_li
        .resize(self.paren_depth + 1, (false, false));
    }
    if let Some(slot) = self.depth_state_li.get_mut(self.paren_depth) {
      *slot = (cmp_prefix, pending_between);
    }
  }

  fn on_word(&mut self, token: &str) {
    self.on_keyword_or_ident(token, None);
  }

  fn on_keyword_or_ident(&mut self, token: &str, kw_info: Option<KeywordInfo>) {
    let prev_after_typecast = self.after_typecast;
    self.after_typecast = prev_after_typecast && is_typecast_cont_kw(token, kw_info);
    if kw_info.is_some() && token.eq_ignore_ascii_case("CASE") {
      let (cmp, between) = self.depth_state();
      self.case_stack.push((self.paren_depth, cmp, between));
      self.set_depth_state(false, false);
    } else if kw_info.is_some() && token.eq_ignore_ascii_case("END") {
      if let Some(&(depth, cmp, between)) = self.case_stack.last()
        && depth == self.paren_depth
      {
        self.case_stack.pop();
        self.set_depth_state(cmp, between);
      }
    } else if kw_info.is_some() && token.eq_ignore_ascii_case("BETWEEN") {
      self.set_depth_state(true, true);
    } else if is_cmp_kw(token) {
      self.set_depth_state(true, false);
    } else if kw_info.is_some() && token.eq_ignore_ascii_case("AND") {
      let (_, between) = self.depth_state();
      self.set_depth_state(between, false);
    } else if is_clause_reset_kw(token) {
      self.set_depth_state(false, false);
    }
    let can_end = match kw_info {
      None => true,
      Some(info) => {
        !is_cmp_kw(token)
          && !is_clause_reset_kw(token)
          && !token.eq_ignore_ascii_case("CASE")
          && !token.eq_ignore_ascii_case("BETWEEN")
          && !token.eq_ignore_ascii_case("AND")
          && !token.eq_ignore_ascii_case("NOT")
          && (info.is_col_id() || prev_after_typecast || is_expr_end_kw(token))
      }
    };
    self.can_end_expr = can_end;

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
    self.after_typecast = false;
    match ch {
      '(' => {
        self.paren_depth = self.paren_depth.saturating_add(1);
        self.set_depth_state(false, false);
        if self.pending_type_mod && self.type_mod_depth.is_none() {
          self.type_mod_depth = Some(self.paren_depth);
        }
        self.pending_type_mod = false;
        self.can_end_expr = false;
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
        while self
          .case_stack
          .last()
          .is_some_and(|&(depth, ..)| depth >= self.paren_depth)
        {
          self.case_stack.pop();
        }
        self.paren_depth = self.paren_depth.saturating_sub(1);
        self.pending_type_mod = false;
        self.can_end_expr = true;
        self.prev = PrevTok::IdentOrLiteral;
      }
      ']' => {
        self.pending_type_mod = false;
        self.can_end_expr = true;
        self.prev = PrevTok::IdentOrLiteral;
      }
      ',' => {
        self.set_depth_state(false, false);
        self.pending_type_mod = false;
        self.can_end_expr = false;
        self.prev = PrevTok::Comma;
      }
      ';' => {
        self.pos_clause_depth = None;
        self.limit_clause_depth = None;
        self.type_mod_depth = None;
        self.pending_type_mod = false;
        self.can_end_expr = false;
        self.depth_state_li.clear();
        self.case_stack.clear();
        self.prev = PrevTok::None;
      }
      '=' | '<' | '>' => {
        self.set_depth_state(true, false);
        self.pending_type_mod = false;
        self.can_end_expr = false;
        self.prev = PrevTok::ValueOp;
      }
      '!' | '~' | '[' | '?' => {
        self.pending_type_mod = false;
        self.can_end_expr = false;
        self.prev = PrevTok::ValueOp;
      }
      '+' | '-' => {
        // Unary signs keep `ValueOp` (e.g. `id = -1`, `IN (-1, 6)`), while
        // binary addition/subtraction preserves literal operand types.
        self.pending_type_mod = false;
        self.can_end_expr = false;
        self.prev = if self.prev == PrevTok::IdentOrLiteral {
          PrevTok::IdentOrLiteral
        } else {
          PrevTok::ValueOp
        };
      }
      '*' | '/' | '%' | '^' | '&' | '|' => {
        self.pending_type_mod = false;
        self.can_end_expr = false;
        self.prev = PrevTok::IdentOrLiteral;
      }
      _ => {
        self.pending_type_mod = false;
        self.can_end_expr = false;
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

fn is_cmp_kw(token: &str) -> bool {
  matches_kw(token, &["IN", "LIKE", "ILIKE", "SIMILAR", "OVERLAPS"])
}

fn is_clause_reset_kw(token: &str) -> bool {
  const RESET_KW_LI: &[&str] = &[
    "OR",
    "IS",
    "WHERE",
    "ON",
    "HAVING",
    "WHEN",
    "THEN",
    "ELSE",
    "SET",
    "SELECT",
    "VALUES",
    "RETURN",
    "RETURNING",
    "FROM",
    "INTO",
    "GROUP",
    "ORDER",
    "LIMIT",
    "OFFSET",
    "FETCH",
    "UNION",
    "INTERSECT",
    "EXCEPT",
  ];
  matches_kw(token, RESET_KW_LI)
}

fn is_expr_end_kw(token: &str) -> bool {
  matches_kw(
    token,
    &[
      "TRUE",
      "FALSE",
      "NULL",
      "END",
      "USER",
      "CURRENT_DATE",
      "CURRENT_TIME",
      "CURRENT_TIMESTAMP",
      "LOCALTIME",
      "LOCALTIMESTAMP",
      "CURRENT_USER",
      "CURRENT_ROLE",
      "CURRENT_SCHEMA",
      "CURRENT_CATALOG",
      "SESSION_USER",
    ],
  )
}

fn is_typecast_cont_kw(token: &str, kw_info: Option<KeywordInfo>) -> bool {
  matches_kw(
    token,
    &["WITH", "WITHOUT", "TIME", "ZONE", "PRECISION", "VARYING"],
  ) || kw_info.is_some_and(KeywordInfo::is_col_id)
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

fn normalize_impl(
  sql: &str,
  numeric_key: bool,
  standard_conforming_strings: bool,
) -> NormalizedSql {
  let bytes = sql.as_bytes();
  // When `standard_conforming_strings = off`, plain `'...'` literals treat `\'`
  // as an escaped quote; skip auto-parameterization rather than mis-splitting
  // with the standard-conforming lexer.
  if !standard_conforming_strings && bytes.contains(&b'\'') && bytes.contains(&b'\\') {
    return NormalizedSql {
      text: sql.to_owned(),
      param_type_li: Vec::new(),
      param_text_li: Vec::new(),
    };
  }
  let mut out = String::with_capacity(sql.len());
  let mut param_type_li = Vec::new();
  let mut param_text_li = Vec::new();
  let mut state = KeyLexState::new();
  let mut lexer = Lexer::new(sql);
  let mut copied = 0usize;
  loop {
    let token: Token<'_> = match lexer.next_token() {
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
        if slice.starts_with('$') || matches!(kind, StrKind::Bit | StrKind::Hex | StrKind::Unicode)
        {
          // Keep dollar-quoted, bit (`B'...'`), hex (`X'...'`), and Unicode
          // (`U&'...'`) literals unparameterized so their SQL syntax and type
          // semantics stay intact.
          out.push_str(slice);
        } else {
          out.push('$');
          push_param_number(&mut out, param_type_li.len() + 1);
          param_type_li.push(SqlType::Text);
          param_text_li.push(value.as_str().to_owned());
        }
        state.pending_type_mod = false;
        state.after_typecast = false;
        state.can_end_expr = true;
        state.prev = PrevTok::IdentOrLiteral;
      }
      TokenKind::Number { kind, .. } => {
        let lit = &sql[start..end];
        let ty = if kind == NumKind::Float {
          SqlType::Float8
        } else if lit.parse::<i64>().is_ok() {
          SqlType::Int8
        } else {
          SqlType::Numeric
        };
        if numeric_key && state.should_param_number() && !followed_by_arith_or_cast(bytes, end) {
          out.push('$');
          push_param_number(&mut out, param_type_li.len() + 1);
          param_type_li.push(ty);
          param_text_li.push(lit.to_owned());
        } else {
          out.push_str(lit);
        }
        state.pending_type_mod = false;
        state.after_typecast = false;
        state.can_end_expr = true;
        state.prev = PrevTok::IdentOrLiteral;
      }
      TokenKind::Keyword { text, info } => {
        if numeric_key
          && state.can_end_expr
          && !state.cmp_prefix_at_depth()
          && let Some(folded) = try_fold_in_list(sql, text, end)
        {
          out.push_str(if folded.negated {
            "<> ALL($"
          } else {
            "= ANY($"
          });
          push_param_number(&mut out, param_type_li.len() + 1);
          out.push(')');
          param_type_li.push(folded.array_ty);
          param_text_li.push(folded.array_text);
          copied = folded.close_end;
          lexer = Lexer::at(sql, folded.close_end);
          state.pending_type_mod = false;
          state.after_typecast = false;
          state.can_end_expr = true;
          state.set_depth_state(true, false);
          state.prev = PrevTok::IdentOrLiteral;
          continue;
        }
        out.push_str(&sql[start..end]);
        state.on_keyword_or_ident(&sql[start..end], Some(info));
      }
      TokenKind::Ident { quoted, .. } => {
        out.push_str(&sql[start..end]);
        if quoted {
          state.pending_type_mod = false;
          state.after_typecast = false;
          state.can_end_expr = true;
          state.prev = PrevTok::IdentOrLiteral;
        } else {
          state.on_word(&sql[start..end]);
        }
      }
      TokenKind::Typecast => {
        out.push_str(&sql[start..end]);
        state.pending_type_mod = false;
        state.after_typecast = true;
        state.can_end_expr = false;
        state.prev = PrevTok::IdentOrLiteral;
      }
      TokenKind::Operator(_) => {
        out.push_str(&sql[start..end]);
        let (prev_cmp, prev_between) = state.depth_state();
        for ch in sql[start..end].chars() {
          if !ch.is_whitespace() {
            state.on_punct(ch);
          }
        }
        state.set_depth_state(prev_cmp, prev_between);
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
