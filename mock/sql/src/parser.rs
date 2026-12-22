//! Deterministic single-pass mock implementation of [`SqlParserSpi`].

use anydb_spi_sql::{CaseFold, ParsedStmt, QuoteStyle, SqlErr, SqlParserSpi, SqlResult, StmtKind};

/// Lightweight mock SQL parser supporting statement splitting, classification, and fault injection.
#[derive(Debug, Clone)]
pub struct MockParser {
  /// Identifier quote style recognized by this parser.
  pub quote_style: QuoteStyle,
  /// Case folding applied when normalizing extracted table names.
  pub fold: CaseFold,
  /// Optional substring that forces a syntax error when encountered.
  pub fail_on: Option<Box<str>>,
}

impl Default for MockParser {
  fn default() -> Self {
    Self::new(QuoteStyle::DoubleQuote, CaseFold::Lower)
  }
}

impl MockParser {
  /// Creates a mock parser with the given identifier quote and folding policy.
  pub const fn new(quote_style: QuoteStyle, fold: CaseFold) -> Self {
    Self {
      quote_style,
      fold,
      fail_on: None,
    }
  }

  /// Configures a substring trigger that injects a syntax error during parsing.
  pub fn with_fail_on(mut self, token: impl Into<Box<str>>) -> Self {
    self.fail_on = Some(token.into());
    self
  }

  fn fold_name(&self, raw: &str) -> Box<str> {
    let quote = self.quote_style.quote_char();
    if let Some(inner) = raw.strip_prefix(quote).and_then(|s| s.strip_suffix(quote)) {
      return inner.into();
    }
    match self.fold {
      CaseFold::Lower => raw.to_ascii_lowercase().into_boxed_str(),
      CaseFold::Upper => raw.to_ascii_uppercase().into_boxed_str(),
      CaseFold::Preserve => raw.into(),
    }
  }
}

type StmtSpan<'a> = (u32, u32, &'a str);

fn split_stmt(sql: &str) -> SqlResult<Vec<StmtSpan<'_>>> {
  let byte_li = sql.as_bytes();
  let mut out = Vec::new();
  let mut start = 0usize;
  let mut in_single = false;
  let mut idx = 0usize;

  while idx < byte_li.len() {
    match byte_li[idx] {
      b'\'' => {
        if in_single && byte_li.get(idx + 1) == Some(&b'\'') {
          idx += 2;
          continue;
        }
        in_single = !in_single;
      }
      b';' if !in_single => {
        let slice = &sql[start..idx];
        let trimmed = slice.trim();
        if !trimmed.is_empty() {
          let lead = slice.len() - slice.trim_start().len();
          let span_start = u32::try_from(start + lead).unwrap_or(u32::MAX);
          let span_end = u32::try_from(start + lead + trimmed.len()).unwrap_or(u32::MAX);
          out.push((span_start, span_end, trimmed));
        }
        start = idx + 1;
      }
      _ => {}
    }
    idx += 1;
  }

  if in_single {
    return Err(SqlErr::syntax(
      "unterminated single-quoted literal",
      Some(u32::try_from(byte_li.len()).unwrap_or(u32::MAX)),
    ));
  }

  let tail = &sql[start..];
  let trimmed = tail.trim();
  if !trimmed.is_empty() {
    let lead = tail.len() - tail.trim_start().len();
    let span_start = u32::try_from(start + lead).unwrap_or(u32::MAX);
    let span_end = u32::try_from(start + lead + trimmed.len()).unwrap_or(u32::MAX);
    out.push((span_start, span_end, trimmed));
  }

  Ok(out)
}

fn count_param(sql: &str) -> u16 {
  let byte_li = sql.as_bytes();
  let mut in_single = false;
  let mut cnt = 0u16;
  let mut idx = 0usize;

  while idx < byte_li.len() {
    match byte_li[idx] {
      b'\'' => {
        if in_single && byte_li.get(idx + 1) == Some(&b'\'') {
          idx += 2;
          continue;
        }
        in_single = !in_single;
      }
      b'?' if !in_single => {
        cnt = cnt.saturating_add(1);
      }
      b'$' if !in_single => {
        let start = idx + 1;
        let mut end = start;
        while byte_li.get(end).is_some_and(u8::is_ascii_digit) {
          end += 1;
        }
        if end > start {
          cnt = cnt.saturating_add(1);
          idx = end;
          continue;
        }
      }
      _ => {}
    }
    idx += 1;
  }
  cnt
}

fn next_word(input: &str) -> Option<(&str, &str)> {
  let trimmed = input.trim_start_matches(|ch: char| {
    ch.is_ascii_whitespace() || matches!(ch, '(' | ')' | ',' | ';')
  });
  if trimmed.is_empty() {
    return None;
  }
  let end = trimmed
    .find(|ch: char| ch.is_ascii_whitespace() || matches!(ch, '(' | ')' | ',' | ';'))
    .unwrap_or(trimmed.len());
  Some((&trimmed[..end], &trimmed[end..]))
}

fn classify_sql(sql: &str) -> StmtKind {
  let Some((first, rest)) = next_word(sql) else {
    return StmtKind::Other;
  };
  if first.eq_ignore_ascii_case("select") || first.eq_ignore_ascii_case("with") {
    StmtKind::Select
  } else if first.eq_ignore_ascii_case("insert") {
    StmtKind::Insert
  } else if first.eq_ignore_ascii_case("update") {
    StmtKind::Update
  } else if first.eq_ignore_ascii_case("delete") {
    StmtKind::Delete
  } else if first.eq_ignore_ascii_case("merge") {
    StmtKind::Merge
  } else if first.eq_ignore_ascii_case("truncate") {
    StmtKind::Truncate
  } else if first.eq_ignore_ascii_case("call") {
    StmtKind::Call
  } else if first.eq_ignore_ascii_case("begin") {
    StmtKind::Begin
  } else if first.eq_ignore_ascii_case("commit") {
    StmtKind::Commit
  } else if first.eq_ignore_ascii_case("rollback") {
    StmtKind::Rollback
  } else if first.eq_ignore_ascii_case("set") {
    StmtKind::Set
  } else if first.eq_ignore_ascii_case("explain") {
    StmtKind::Explain
  } else if first.eq_ignore_ascii_case("start") {
    if next_word(rest).is_some_and(|(w, _)| w.eq_ignore_ascii_case("transaction")) {
      StmtKind::Begin
    } else {
      StmtKind::Other
    }
  } else if first.eq_ignore_ascii_case("create") {
    classify_create(rest)
  } else if first.eq_ignore_ascii_case("alter") {
    if next_word(rest).is_some_and(|(w, _)| w.eq_ignore_ascii_case("table")) {
      StmtKind::AlterTable
    } else {
      StmtKind::Other
    }
  } else if first.eq_ignore_ascii_case("drop") {
    match next_word(rest).map(|(w, _)| w) {
      Some(w) if w.eq_ignore_ascii_case("table") => StmtKind::DropTable,
      Some(w) if w.eq_ignore_ascii_case("index") => StmtKind::DropIndex,
      Some(w) if w.eq_ignore_ascii_case("trigger") => StmtKind::DropTrigger,
      _ => StmtKind::Other,
    }
  } else {
    StmtKind::Other
  }
}

fn classify_create(rest: &str) -> StmtKind {
  let Some((mut word, mut tail)) = next_word(rest) else {
    return StmtKind::Other;
  };
  while word.eq_ignore_ascii_case("or")
    || word.eq_ignore_ascii_case("replace")
    || word.eq_ignore_ascii_case("unique")
    || word.eq_ignore_ascii_case("temp")
    || word.eq_ignore_ascii_case("temporary")
    || word.eq_ignore_ascii_case("constraint")
  {
    let Some((next, next_tail)) = next_word(tail) else {
      return StmtKind::Other;
    };
    word = next;
    tail = next_tail;
  }
  if word.eq_ignore_ascii_case("table") {
    StmtKind::CreateTable
  } else if word.eq_ignore_ascii_case("index") {
    StmtKind::CreateIndex
  } else if word.eq_ignore_ascii_case("trigger") {
    StmtKind::CreateTrigger
  } else if word.eq_ignore_ascii_case("function") || word.eq_ignore_ascii_case("procedure") {
    StmtKind::CreateRoutine
  } else {
    StmtKind::Other
  }
}

fn extract_target(kind: StmtKind, sql: &str) -> Option<&str> {
  let marker = match kind {
    StmtKind::Select | StmtKind::Delete => "from",
    StmtKind::Insert | StmtKind::Merge => "into",
    StmtKind::Update => "update",
    StmtKind::CreateTable | StmtKind::AlterTable | StmtKind::DropTable | StmtKind::Truncate => {
      "table"
    }
    _ => return None,
  };
  let mut cursor = sql;
  while let Some((word, rest)) = next_word(cursor) {
    if word.eq_ignore_ascii_case(marker) {
      let mut cand_rest = rest;
      while let Some((cand, tail)) = next_word(cand_rest) {
        if cand.eq_ignore_ascii_case("if")
          || cand.eq_ignore_ascii_case("not")
          || cand.eq_ignore_ascii_case("exists")
          || cand.eq_ignore_ascii_case("only")
        {
          cand_rest = tail;
          continue;
        }
        return Some(cand);
      }
      return None;
    }
    cursor = rest;
  }
  None
}

impl SqlParserSpi for MockParser {
  type Ast = ParsedStmt;

  fn parse(&self, sql: &str) -> SqlResult<Vec<ParsedStmt>> {
    if let Some(fail_tok) = &self.fail_on
      && let Some(pos) = sql.find(fail_tok.as_ref())
    {
      return Err(SqlErr::syntax(
        format!("injected syntax failure near '{fail_tok}'"),
        u32::try_from(pos).ok(),
      ));
    }

    let part_li = split_stmt(sql)?;
    let mut out = Vec::with_capacity(part_li.len());
    for (span_start, span_end, text) in part_li {
      let kind = classify_sql(text);
      let mut stmt = ParsedStmt::new(kind, text, span_start, span_end);
      stmt.param_cnt = count_param(text);
      stmt.target_table = extract_target(kind, text).map(|name| self.fold_name(name));
      out.push(stmt);
    }
    Ok(out)
  }

  fn parse_ast(&self, sql: &str) -> SqlResult<Vec<Self::Ast>> {
    self.parse(sql)
  }

  fn classify(&self, sql: &str) -> StmtKind {
    classify_sql(sql)
  }
}
