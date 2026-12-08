//! SQL text classification and keyword helpers.

use super::*;

/// Strips SQL line comments (`--`) and nested block comments (`/* ... */`)
/// while preserving `'...'`, `"..."` and `$tag$...$tag$` literals intact.
pub(super) fn strip_comment(sql: &str) -> Cow<'_, str> {
  let raw = sql.as_bytes();
  if !sql.contains("--") && !sql.contains("/*") {
    return Cow::Borrowed(sql);
  }
  let mut out = String::with_capacity(sql.len());
  let mut idx = 0;
  let mut block_depth = 0_u32;
  let mut in_single = false;
  let mut in_escape_single = false;
  let mut in_double = false;
  let mut dollar_tag: Option<&str> = None;

  while idx < raw.len() {
    if block_depth > 0 {
      if raw[idx] == b'/' && raw.get(idx + 1) == Some(&b'*') {
        block_depth = block_depth.saturating_add(1);
        idx += 2;
      } else if raw[idx] == b'*' && raw.get(idx + 1) == Some(&b'/') {
        block_depth -= 1;
        idx += 2;
        if block_depth == 0 {
          out.push(' ');
        }
      } else {
        idx += 1;
      }
      continue;
    }

    if let Some(tag) = dollar_tag {
      if raw[idx] == b'$' && sql[idx..].starts_with(tag) {
        out.push_str(tag);
        idx += tag.len();
        dollar_tag = None;
        continue;
      }
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      continue;
    }

    if in_single {
      if in_escape_single && raw[idx] == b'\\' {
        out.push('\\');
        idx += 1;
        if idx < raw.len() {
          let ch = sql[idx..].chars().next().unwrap_or('\0');
          out.push(ch);
          idx += ch.len_utf8();
        }
        continue;
      }
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      if ch == '\'' {
        if raw.get(idx) == Some(&b'\'') {
          out.push('\'');
          idx += 1;
        } else {
          in_single = false;
          in_escape_single = false;
        }
      }
      continue;
    }

    if in_double {
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      if ch == '"' {
        if raw.get(idx) == Some(&b'"') {
          out.push('"');
          idx += 1;
        } else {
          in_double = false;
        }
      }
      continue;
    }

    if raw[idx] == b'-' && raw.get(idx + 1) == Some(&b'-') {
      idx += 2;
      while idx < raw.len() && raw[idx] != b'\n' {
        idx += 1;
      }
      if idx < raw.len() {
        out.push('\n');
        idx += 1;
      }
      continue;
    }

    if raw[idx] == b'/' && raw.get(idx + 1) == Some(&b'*') {
      block_depth = 1;
      idx += 2;
      continue;
    }

    if (raw[idx] == b'e' || raw[idx] == b'E')
      && raw.get(idx + 1) == Some(&b'\'')
      && (idx == 0 || !(raw[idx - 1].is_ascii_alphanumeric() || raw[idx - 1] == b'_'))
    {
      in_single = true;
      in_escape_single = true;
      out.push(raw[idx] as char);
      out.push('\'');
      idx += 2;
      continue;
    }

    if raw[idx] == b'\'' {
      in_single = true;
      in_escape_single = false;
      out.push('\'');
      idx += 1;
      continue;
    }

    if raw[idx] == b'"' {
      in_double = true;
      out.push('"');
      idx += 1;
      continue;
    }

    if raw[idx] == b'$'
      && let Some(end) = util::parse_dollar_tag(&sql[idx..])
    {
      let tag = &sql[idx..idx + end];
      out.push_str(tag);
      idx += end;
      dollar_tag = Some(tag);
      continue;
    }

    let ch = sql[idx..].chars().next().unwrap_or('\0');
    out.push(ch);
    idx += ch.len_utf8();
  }
  Cow::Owned(out)
}

/// Replaces the `session_user` keyword with a runtime `current_setting` call.
///
/// The binder folds niladic role keywords to a constant using the effective
/// role, which would make `session_user` follow `SET ROLE`. Rewriting only the
/// bare keyword (never inside literals, comments or quoted identifiers) keeps
/// `session_user` pinned to the login role while `current_user` stays dynamic.
pub(super) fn rewrite_session_user(sql: &str) -> Cow<'_, str> {
  if !contains_ci(sql, "session_user") {
    return Cow::Borrowed(sql);
  }
  let raw = sql.as_bytes();
  let mut out = String::with_capacity(sql.len() + 16);
  let mut idx = 0;
  let mut block_depth = 0_u32;
  let mut in_single = false;
  let mut in_escape_single = false;
  let mut in_double = false;
  let mut dollar_tag: Option<&str> = None;
  while idx < raw.len() {
    if block_depth > 0 {
      if raw[idx] == b'/' && raw.get(idx + 1) == Some(&b'*') {
        block_depth = block_depth.saturating_add(1);
      } else if raw[idx] == b'*' && raw.get(idx + 1) == Some(&b'/') {
        block_depth -= 1;
      }
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      continue;
    }
    if let Some(tag) = dollar_tag {
      if sql[idx..].starts_with(tag) {
        out.push_str(tag);
        idx += tag.len();
        dollar_tag = None;
        continue;
      }
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      continue;
    }
    if in_single {
      if in_escape_single && raw[idx] == b'\\' {
        out.push('\\');
        idx += 1;
        if idx < raw.len() {
          let ch = sql[idx..].chars().next().unwrap_or('\0');
          out.push(ch);
          idx += ch.len_utf8();
        }
        continue;
      }
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      if ch == '\'' {
        if raw.get(idx) == Some(&b'\'') {
          out.push('\'');
          idx += 1;
        } else {
          in_single = false;
          in_escape_single = false;
        }
      }
      continue;
    }
    if in_double {
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      if ch == '"' {
        if raw.get(idx) == Some(&b'"') {
          out.push('"');
          idx += 1;
        } else {
          in_double = false;
        }
      }
      continue;
    }
    if raw[idx] == b'-' && raw.get(idx + 1) == Some(&b'-') {
      let end = sql[idx..].find('\n').map_or(sql.len(), |pos| idx + pos);
      out.push_str(&sql[idx..end]);
      idx = end;
      continue;
    }
    if raw[idx] == b'/' && raw.get(idx + 1) == Some(&b'*') {
      block_depth = 1;
      out.push_str("/*");
      idx += 2;
      continue;
    }
    if (raw[idx] == b'e' || raw[idx] == b'E')
      && raw.get(idx + 1) == Some(&b'\'')
      && (idx == 0 || !(raw[idx - 1].is_ascii_alphanumeric() || raw[idx - 1] == b'_'))
    {
      in_single = true;
      in_escape_single = true;
      out.push(raw[idx] as char);
      out.push('\'');
      idx += 2;
      continue;
    }
    if raw[idx] == b'\'' {
      in_single = true;
      out.push('\'');
      idx += 1;
      continue;
    }
    if raw[idx] == b'"' {
      in_double = true;
      out.push('"');
      idx += 1;
      continue;
    }
    if raw[idx] == b'$'
      && let Some(tag_len) = util::parse_dollar_tag(&sql[idx..])
    {
      let tag = &sql[idx..idx + tag_len];
      out.push_str(tag);
      idx += tag_len;
      dollar_tag = Some(tag);
      continue;
    }
    const SESSION_USER: &str = "session_user";
    let token_end = idx.saturating_add(SESSION_USER.len());
    if ident_byte(raw[idx])
      && (idx == 0 || !ident_byte(raw[idx - 1]))
      && token_end <= raw.len()
      && sql[idx..token_end].eq_ignore_ascii_case(SESSION_USER)
      && raw.get(token_end).is_none_or(|byte| !ident_byte(*byte))
    {
      out.push_str("current_setting('session_authorization')");
      idx = token_end;
      continue;
    }
    let ch = sql[idx..].chars().next().unwrap_or('\0');
    out.push(ch);
    idx += ch.len_utf8();
  }
  Cow::Owned(out)
}

pub(super) fn split_statement(sql: &str) -> Vec<&str> {
  if let Ok(parsed) = parse(sql)
    && !parsed.stmt_li.is_empty()
  {
    let mut out: Vec<&str> = parsed
      .stmt_li
      .iter()
      .map(|id| parsed.stmt(*id).span().slice(sql).trim())
      .filter(|text| !text.is_empty())
      .collect();
    if out.is_empty() {
      out.push("");
    }
    return out;
  }
  let mut out: Vec<&str> = util::split_top_level(sql, ';')
    .into_iter()
    .map(str::trim)
    .filter(|text| !text.is_empty())
    .collect();
  if out.is_empty() {
    out.push("");
  }
  out
}

pub(crate) fn clean_ident(text: &str) -> String {
  let text = text.trim().trim_matches('"');
  text
    .rsplit('.')
    .next()
    .unwrap_or(text)
    .trim_matches('"')
    .to_owned()
}

pub(super) fn ident_after(text: &str, keyword: &str) -> Option<String> {
  let rest = text.get(keyword.len()..)?.trim();
  let name = clean_ident(rest.trim_end_matches(';').trim());
  (!name.is_empty()).then_some(name)
}

pub(super) fn starts_with_ci(text: &str, prefix: &str) -> bool {
  text
    .get(..prefix.len())
    .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
}

pub(super) fn eq_kw(text: &str, kw: &str) -> bool {
  text.eq_ignore_ascii_case(kw)
}

pub(super) fn starts_with_kw(text: &str, kw: &str) -> bool {
  starts_with_ci(text, kw)
    && text
      .as_bytes()
      .get(kw.len())
      .is_some_and(u8::is_ascii_whitespace)
}

/// Whether `text` starts with the command word `kw`, allowing `(` directly after it.
pub(super) fn command_starts(text: &str, kw: &str) -> bool {
  starts_with_ci(text, kw)
    && text
      .as_bytes()
      .get(kw.len())
      .is_none_or(|byte| !byte.is_ascii_alphanumeric() && *byte != b'_')
}

pub(super) fn contains_ci(haystack: &str, needle: &str) -> bool {
  let nb = needle.as_bytes();
  if nb.is_empty() {
    return true;
  }
  haystack
    .as_bytes()
    .windows(nb.len())
    .any(|win| win.eq_ignore_ascii_case(nb))
}

pub(super) fn is_ddl_keyword(text: &str) -> bool {
  let kw_end = text
    .as_bytes()
    .iter()
    .position(|b| !b.is_ascii_alphanumeric() && *b != b'_')
    .unwrap_or(text.len());
  let kw = &text[..kw_end];
  kw.eq_ignore_ascii_case("create")
    || kw.eq_ignore_ascii_case("alter")
    || kw.eq_ignore_ascii_case("drop")
    || kw.eq_ignore_ascii_case("grant")
    || kw.eq_ignore_ascii_case("revoke")
    || kw.eq_ignore_ascii_case("reassign")
    || kw.eq_ignore_ascii_case("truncate")
    || kw.eq_ignore_ascii_case("refresh")
}

pub(super) fn is_tier2_candidate(text: &str) -> bool {
  starts_with_kw(text, "DO")
    || starts_with_ci(text, "DO$")
    || util::has_kw_prefix(text, &["CREATE", "FUNCTION"])
    || util::has_kw_prefix(text, &["CREATE", "OR", "REPLACE", "FUNCTION"])
    || util::has_kw_prefix(text, &["CREATE", "PROCEDURE"])
    || util::has_kw_prefix(text, &["CREATE", "OR", "REPLACE", "PROCEDURE"])
    || starts_with_kw(text, "CALL")
    || starts_with_kw(text, "LISTEN")
    || starts_with_kw(text, "UNLISTEN")
    || starts_with_kw(text, "NOTIFY")
    || is_simple_select_call(text)
}

pub(super) fn is_plpgsql_routine(text: &str) -> bool {
  if let Ok(parsed) = parse(text)
    && let Some(&stmt_id) = parsed.stmt_li.first()
    && let Stmt::Create(create) = parsed.stmt(stmt_id)
    && let CreateObject::Function(def) = &create.object
  {
    let lang = parsed
      .arena
      .list_slice(def.language)
      .last()
      .and_then(|&id| match parsed.arena.node(id) {
        Node::Ident(ident) => Some(ident.name.as_str()),
        Node::Expr(Expr::Literal { span, .. }) => Some(span.slice(text).trim_matches('\'')),
        _ => None,
      });
    return lang.is_some_and(|l| l.eq_ignore_ascii_case("plpgsql"));
  }
  false
}

pub(super) fn is_query_or_dml_plan(plan: &PlanIr) -> bool {
  matches!(
    plan.stmt_kind(),
    StmtKind::Select
      | StmtKind::Insert
      | StmtKind::Update
      | StmtKind::Delete
      | StmtKind::Merge
      | StmtKind::Copy
  )
}

pub(super) fn routine_name(text: &str) -> Option<String> {
  let rest = if starts_with_ci(text, "CALL ") {
    &text[5..]
  } else if starts_with_ci(text, "SELECT ") {
    &text[7..]
  } else {
    return None;
  };
  let rest = rest.trim().trim_end_matches(';').trim();
  let head = rest.split('(').next().unwrap_or("");
  let name = clean_ident(head.split_ascii_whitespace().next().unwrap_or(""));
  (!name.is_empty()).then_some(name)
}

pub(super) fn is_simple_select_call(text: &str) -> bool {
  let body = text.trim().trim_end_matches(';').trim();
  let Some(rest) = body.get(..7).filter(|h| h.eq_ignore_ascii_case("select ")) else {
    return false;
  };
  let _ = rest;
  let rest = body[7..].trim();
  let Some(open) = rest.find('(') else {
    return false;
  };
  let head = rest[..open].trim();
  !head.is_empty()
    && rest.ends_with(')')
    && head
      .chars()
      .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '.')
}

pub(super) fn parse_notify(text: &str) -> Option<(String, String)> {
  let rest = text.get(7..)?.trim().trim_end_matches(';').trim();
  let (channel, payload) = match rest.split_once(',') {
    Some((channel, payload)) => (channel.trim(), util::unquote(payload.trim())),
    None => (rest, ""),
  };
  let channel = clean_ident(channel);
  (!channel.is_empty()).then(|| (channel, payload.to_owned()))
}

pub(super) fn split_assignment(text: &str) -> Option<(&str, &str)> {
  let (key, value) = text.split_once('=')?;
  Some((key.trim(), value.trim()))
}

/// Splits the `SET name TO value` spelling accepted by PostgreSQL.
pub(super) fn split_to_assignment(text: &str) -> Option<(&str, &str)> {
  let lower = text.to_ascii_lowercase();
  let pos = lower.find(" to ")?;
  Some((text[..pos].trim(), text[pos + 4..].trim()))
}

pub(super) fn extract_snapshot_name(rest: &str) -> Option<String> {
  let lower = rest.to_ascii_lowercase();
  let pos = lower.find("snapshot")?;
  let tail = rest[pos + 8..].trim_start();
  let after_quote = tail.strip_prefix('\'')?;
  let mut out = String::new();
  let mut iter = after_quote.chars();
  while let Some(ch) = iter.next() {
    if ch == '\'' {
      if iter.clone().next() == Some('\'') {
        let _ = iter.next();
        out.push('\'');
        continue;
      }
      return Some(out);
    }
    out.push(ch);
  }
  None
}

/// Whether a statement mutates data or catalog state, so a read-only
/// transaction must reject it with SQLSTATE 25006.
pub(super) fn statement_writes(text: &str) -> bool {
  if starts_with_kw(text, "COPY") {
    return contains_ci(text, "FROM");
  }
  // `DO` blocks may execute any statement, so they always count as writes.
  if starts_with_kw(text, "DO") {
    return true;
  }
  // Data-modifying CTEs (`WITH ... INSERT/UPDATE/DELETE/MERGE`) must be caught
  // even though the outer statement starts with `WITH`.
  if let Ok(parsed) = parse(text)
    && let Some(&stmt_id) = parsed.stmt_li.first()
    && ast_writes(&parsed, stmt_id)
  {
    return true;
  }
  [
    "INSERT", "UPDATE", "DELETE", "MERGE", "TRUNCATE", "CREATE", "ALTER", "DROP", "GRANT",
    "REVOKE", "REASSIGN", "COMMENT", "VACUUM", "ANALYZE", "REINDEX", "CLUSTER", "CALL",
  ]
  .iter()
  .any(|kw| starts_with_kw(text, kw))
}

/// Whether `stmt_id` or one of its common table expressions mutates data.
fn ast_writes(parsed: &Parsed<'_>, stmt_id: StmtId) -> bool {
  match parsed.stmt(stmt_id) {
    Stmt::Insert(_)
    | Stmt::Update(_)
    | Stmt::Delete(_)
    | Stmt::Merge(_)
    | Stmt::Create(_)
    | Stmt::Alter(_)
    | Stmt::Drop(_)
    | Stmt::Truncate(_)
    | Stmt::Grant(_)
    | Stmt::Do(_) => true,
    Stmt::Copy(copy) => copy.direction == CopyDirection::From,
    Stmt::Select(select) => select.with.as_ref().is_some_and(|with| {
      parsed
        .arena
        .list_slice(with.cte_li)
        .iter()
        .any(|&node| match parsed.arena.node(node) {
          Node::Cte(cte) => ast_writes(parsed, cte.query),
          _ => false,
        })
    }),
    _ => false,
  }
}

pub(super) fn isolation_of(text: &str) -> IsolationLevel {
  if contains_ci(text, "SERIALIZABLE") {
    IsolationLevel::Serializable
  } else if contains_ci(text, "REPEATABLE READ") {
    IsolationLevel::RepeatableRead
  } else {
    IsolationLevel::ReadCommitted
  }
}

pub(super) fn savepoint_name<'a>(text: &'a str, prefix: &str) -> PgResult<&'a str> {
  let rest = text.get(prefix.len()..).map_or(text, str::trim).trim();
  let rest = if rest
    .get(..9)
    .is_some_and(|head| head.eq_ignore_ascii_case("SAVEPOINT"))
  {
    rest[9..].trim()
  } else {
    rest
  };
  let name = util::unquote(rest);
  if name.is_empty() {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "savepoint name is missing"));
  }
  Ok(name)
}

/// Whether `text` ends or aborts the current transaction block.
pub(super) fn is_txn_control(text: &str) -> bool {
  eq_kw(text, "COMMIT")
    || eq_kw(text, "END")
    || eq_kw(text, "ABORT")
    || eq_kw(text, "ROLLBACK")
    || starts_with_kw(text, "COMMIT")
    || starts_with_kw(text, "ROLLBACK")
}

pub(super) fn no_txn_diag(command: &str) -> Box<PgDiag> {
  pg_error(
    SQLSTATE_NO_ACTIVE_SQL_TRANSACTION,
    format!("{command} can only be used in transaction blocks"),
  )
}

pub(super) fn failed_txn_diag() -> Box<PgDiag> {
  pg_error(
    "25P02",
    "current transaction is aborted, commands ignored until end of transaction block",
  )
}

/// Whether `byte` can appear inside an unquoted SQL identifier.
pub(super) fn ident_byte(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$'
}

/// Finds a case-insensitive keyword delimited by non-identifier bytes.
pub(super) fn find_keyword(text: &str, kw: &str, from: usize) -> Option<usize> {
  let hay = text.get(from..)?;
  let lower = hay.to_ascii_lowercase();
  let needle = kw.to_ascii_lowercase();
  if needle.is_empty() {
    return None;
  }
  let mut offset = 0;
  while let Some(rel) = lower.get(offset..)?.find(&needle) {
    let at = offset + rel;
    let end = at + needle.len();
    let before_ok = at == 0 || !ident_byte(hay.as_bytes()[at - 1]);
    let after_ok = end >= hay.len() || !ident_byte(hay.as_bytes()[end]);
    if before_ok && after_ok {
      return Some(from + at);
    }
    offset = at + 1;
  }
  None
}

pub(super) fn parse_bool_text(value: &str) -> PgResult<bool> {
  match value.trim().to_ascii_lowercase().as_str() {
    "on" | "true" | "1" | "yes" => Ok(true),
    "off" | "false" | "0" | "no" => Ok(false),
    _ => Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("invalid boolean value \"{value}\""),
    )),
  }
}

pub(super) fn is_timeout_guc(key: &str) -> bool {
  matches!(
    key,
    GUC_STMT | GUC_TXN | GUC_LOCK | GUC_IDLE_SESSION | GUC_IDLE_TXN
  )
}
