//! Constraint attribute and token scanning helpers.

use super::*;

pub(in crate::sql::ddl) fn unsupported_deferrable_error() -> Box<PgDiag> {
  pg_error(
    SQLSTATE_FEATURE_NOT_SUPPORTED,
    "deferrable constraints are not supported except on constraint triggers",
  )
}

pub(super) fn reject_unsupported_deferrable(attrs: &ConstraintAttrs) -> PgResult<()> {
  if attrs.initially_deferred && !attrs.deferrable {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "constraint declared INITIALLY DEFERRED must be DEFERRABLE",
    ));
  }
  if attrs.deferrable || attrs.initially_deferred {
    return Err(unsupported_deferrable_error());
  }
  Ok(())
}

pub(in super::super) fn check_table_constraint_deferrable(
  arena: &AstArena<'_>,
  sql: &str,
  tc: &TableConstraint,
) -> PgResult<()> {
  let attrs = parse_constraint_attrs(arena, sql, tc, "")?;
  reject_unsupported_deferrable(&attrs)
}

pub(in super::super) fn check_inline_col_constraint_deferrable(
  arena: &AstArena<'_>,
  sql: &str,
  node: &Constraint,
  span: anydb_pg_parser::Span,
) -> PgResult<()> {
  let c_sql = span.slice(sql);
  let tail = match node {
    Constraint::Check(expr_id) => slice_check_tail(arena, sql, *expr_id, span, c_sql),
    Constraint::References { .. } => slice_after_fk_ref_clause(c_sql),
    Constraint::PrimaryKey
    | Constraint::Unique { .. }
    | Constraint::NotNull
    | Constraint::Null
    | Constraint::Generic => slice_after_constraint_name(c_sql),
    _ => "",
  };
  let attrs = parse_attrs_from_tokens(&scan_keyword_tokens_outside_parens(tail));
  reject_unsupported_deferrable(&attrs)
}

fn slice_check_tail<'a>(
  arena: &AstArena<'_>,
  _sql: &str,
  expr_id: ExprAstId,
  span: anydb_pg_parser::Span,
  c_sql: &'a str,
) -> &'a str {
  let expr_end = arena.expr(expr_id).span().end() as usize;
  let tc_start = span.start() as usize;
  let tc_end = span.end() as usize;
  if expr_end >= tc_start && expr_end <= tc_end {
    slice_after_first_close_paren(&c_sql[(expr_end - tc_start)..])
  } else {
    slice_after_last_top_paren(c_sql)
  }
}

pub(super) fn parse_constraint_attrs(
  arena: &AstArena<'_>,
  sql: &str,
  tc: &TableConstraint,
  action_tail: &str,
) -> PgResult<ConstraintAttrs> {
  let tc_sql = tc.span.slice(sql);
  let tc_tail = match &tc.constraint {
    Constraint::Check(expr_id) => slice_check_tail(arena, sql, *expr_id, tc.span, tc_sql),
    Constraint::PrimaryKey | Constraint::Unique { .. } => slice_after_last_top_paren(tc_sql),
    Constraint::NotNull | Constraint::Null => {
      slice_after_ident(slice_after_constraint_name(tc_sql))
    }
    Constraint::References { .. } => slice_after_fk_ref_clause(tc_sql),
    Constraint::Generic => slice_after_constraint_name(tc_sql),
    _ => "",
  };
  let mut token_li = scan_keyword_tokens_outside_parens(tc_tail);
  token_li.extend(scan_keyword_tokens_outside_parens(action_tail));
  Ok(parse_attrs_from_tokens(&token_li))
}

fn parse_attrs_from_tokens(token_li: &[String]) -> ConstraintAttrs {
  let mut attrs = ConstraintAttrs::default();
  let mut idx = 0;
  while idx < token_li.len() {
    let tok = token_li[idx].as_str();
    let next = token_li.get(idx + 1).map(String::as_str);
    match (tok, next) {
      ("NOT", Some("VALID")) => {
        attrs.not_valid = true;
        idx += 2;
      }
      ("NOT", Some("ENFORCED")) => {
        attrs.not_enforced = true;
        idx += 2;
      }
      ("ENFORCED", _) => {
        attrs.not_enforced = false;
        idx += 1;
      }
      ("NOT", Some("DEFERRABLE")) => {
        attrs.deferrable = false;
        idx += 2;
      }
      ("DEFERRABLE", _) => {
        attrs.deferrable = true;
        idx += 1;
      }
      ("INITIALLY", Some("DEFERRED")) => {
        attrs.initially_deferred = true;
        idx += 2;
      }
      ("INITIALLY", Some("IMMEDIATE")) => {
        attrs.initially_deferred = false;
        idx += 2;
      }
      ("NO", Some("INHERIT")) => {
        attrs.no_inherit = true;
        idx += 2;
      }
      _ => idx += 1,
    }
  }
  attrs
}

pub(super) fn slice_after_first_close_paren(text: &str) -> &str {
  let mut in_single = false;
  let mut in_double = false;
  let mut depth = 0_usize;
  let bytes = text.as_bytes();
  let mut i = 0;
  while i < bytes.len() {
    let b = bytes[i];
    if in_single {
      if b == b'\'' {
        in_single = false;
      }
      i += 1;
      continue;
    }
    if in_double {
      if b == b'"' {
        in_double = false;
      }
      i += 1;
      continue;
    }
    match b {
      b'\'' => in_single = true,
      b'"' => in_double = true,
      b'(' => depth += 1,
      b')' => {
        if depth == 0 {
          return text.get(i + 1..).unwrap_or_default();
        }
        depth -= 1;
      }
      _ => {}
    }
    i += 1;
  }
  ""
}

pub(super) fn slice_after_last_top_paren(text: &str) -> &str {
  let mut in_single = false;
  let mut in_double = false;
  let mut depth = 0_usize;
  let mut last_close = None;
  let bytes = text.as_bytes();
  let mut i = 0;
  while i < bytes.len() {
    let b = bytes[i];
    if in_single {
      if b == b'\'' {
        in_single = false;
      }
      i += 1;
      continue;
    }
    if in_double {
      if b == b'"' {
        in_double = false;
      }
      i += 1;
      continue;
    }
    match b {
      b'\'' => in_single = true,
      b'"' => in_double = true,
      b'(' => depth += 1,
      b')' if depth > 0 => {
        depth -= 1;
        if depth == 0 {
          last_close = Some(i + 1);
        }
      }
      _ => {}
    }
    i += 1;
  }
  last_close
    .and_then(|pos| text.get(pos..))
    .unwrap_or_default()
}

pub(super) fn slice_after_fk_ref_clause(text: &str) -> &str {
  let upper = text.to_ascii_uppercase();
  let bytes = upper.as_bytes();
  let mut in_single = false;
  let mut in_double = false;
  let mut depth = 0_usize;
  let mut i = 0;
  while i < bytes.len() {
    let b = bytes[i];
    if in_single {
      if b == b'\'' {
        in_single = false;
      }
      i += 1;
      continue;
    }
    if in_double {
      if b == b'"' {
        in_double = false;
      }
      i += 1;
      continue;
    }
    if b == b'\'' {
      in_single = true;
    } else if b == b'"' {
      in_double = true;
    } else if b == b'(' {
      depth += 1;
    } else if b == b')' {
      depth = depth.saturating_sub(1);
    } else if depth == 0 && bytes.get(i..i + 10) == Some(b"REFERENCES") {
      return skip_ref_target_and_cols(text.get(i + 10..).unwrap_or_default());
    }
    i += 1;
  }
  ""
}

fn skip_ws(bytes: &[u8], mut i: usize) -> usize {
  while i < bytes.len() && bytes[i].is_ascii_whitespace() {
    i += 1;
  }
  i
}

fn skip_ident_token(bytes: &[u8], mut i: usize) -> usize {
  i = skip_ws(bytes, i);
  if i >= bytes.len() {
    return i;
  }
  if bytes[i] == b'"' {
    i += 1;
    while i < bytes.len() {
      if bytes[i] == b'"' {
        i += 1;
        if bytes.get(i) == Some(&b'"') {
          i += 1;
          continue;
        }
        break;
      }
      i += 1;
    }
    return i;
  }
  while i < bytes.len()
    && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'$')
  {
    i += 1;
  }
  i
}

fn skip_ref_target_and_cols(text: &str) -> &str {
  let bytes = text.as_bytes();
  let mut i = skip_ident_token(bytes, 0);
  loop {
    let ws = skip_ws(bytes, i);
    if bytes.get(ws) == Some(&b'.') {
      i = skip_ident_token(bytes, ws + 1);
    } else {
      i = ws;
      break;
    }
  }
  if bytes.get(i) == Some(&b'(') {
    let mut depth = 0_usize;
    let mut in_single = false;
    let mut in_double = false;
    while i < bytes.len() {
      let b = bytes[i];
      if in_single {
        if b == b'\'' {
          in_single = false;
        }
      } else if in_double {
        if b == b'"' {
          in_double = false;
        }
      } else if b == b'\'' {
        in_single = true;
      } else if b == b'"' {
        in_double = true;
      } else if b == b'(' {
        depth += 1;
      } else if b == b')' {
        depth = depth.saturating_sub(1);
        if depth == 0 {
          i += 1;
          break;
        }
      }
      i += 1;
    }
  }
  text.get(i..).unwrap_or_default()
}

fn slice_after_constraint_name(text: &str) -> &str {
  let trimmed = text.trim_start();
  let prefix = trimmed.get(..10);
  if prefix.is_some_and(|p| p.eq_ignore_ascii_case("CONSTRAINT"))
    && trimmed
      .as_bytes()
      .get(10)
      .is_some_and(u8::is_ascii_whitespace)
  {
    let end = skip_ident_token(trimmed.as_bytes(), 10);
    return trimmed.get(end..).unwrap_or_default();
  }
  trimmed
}

fn slice_after_ident(text: &str) -> &str {
  let bytes = text.as_bytes();
  let pos = skip_ident_token(bytes, 0);
  text.get(pos..).unwrap_or_default()
}

fn scan_keyword_tokens_outside_parens(text: &str) -> Vec<String> {
  let mut out = Vec::new();
  let mut cur = String::new();
  let mut in_single = false;
  let mut in_double = false;
  let mut depth = 0_usize;
  for ch in text.chars() {
    if in_single {
      if ch == '\'' {
        in_single = false;
      }
      continue;
    }
    if in_double {
      if ch == '"' {
        in_double = false;
      }
      continue;
    }
    if ch == '\'' {
      if depth == 0 && !cur.is_empty() {
        out.push(take(&mut cur).to_ascii_uppercase());
      }
      in_single = true;
    } else if ch == '"' {
      if depth == 0 && !cur.is_empty() {
        out.push(take(&mut cur).to_ascii_uppercase());
      }
      in_double = true;
    } else if ch == '(' {
      if depth == 0 && !cur.is_empty() {
        out.push(take(&mut cur).to_ascii_uppercase());
      }
      depth += 1;
    } else if ch == ')' {
      depth = depth.saturating_sub(1);
    } else if depth > 0 {
      continue;
    } else if ch.is_ascii_alphanumeric() || ch == '_' {
      cur.push(ch);
    } else if !cur.is_empty() {
      out.push(take(&mut cur).to_ascii_uppercase());
    }
  }
  if depth == 0 && !cur.is_empty() {
    out.push(cur.to_ascii_uppercase());
  }
  out
}
