//! SQL text scanning and AST/lexer option parsing shared by database and role DDL.

use anydb_base::{TimeoutKind, parse_duration_ms};
use anydb_pg_err::{
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_SYNTAX_ERROR,
};
use anydb_pg_parser::{AstArena, DatabaseOpts, Lexer, RoleDef, Token, TokenKind};
use anydb_pg_proto::{PgResult, pg_error};

use crate::sql::guc::parse_search_path_setting;

/// Parsed attributes and defaults from a [`RoleDef`] AST node.
#[derive(Default)]
pub(super) struct RoleOptSpec {
  pub is_user: bool,
  pub superuser: Option<bool>,
  pub can_create_db: Option<bool>,
  pub can_create_role: Option<bool>,
  pub can_login: Option<bool>,
  pub inherit: Option<bool>,
  pub can_replicate: Option<bool>,
  pub bypass_rls: Option<bool>,
  pub password: Option<Option<String>>,
  pub in_database: Option<String>,
  pub setting: Option<RoleSettingStmt>,
  pub timeout_li: Vec<(TimeoutKind, u64)>,
}

/// Scoped GUC changes accepted by ALTER ROLE.
pub(super) enum RoleSettingStmt {
  Role(String),
  SearchPath(Option<String>),
  ResetAll,
}

impl RoleOptSpec {
  /// Whether any privilege-gating role attribute was explicitly named.
  pub(super) const fn touches_role_attr(&self) -> bool {
    self.superuser.is_some()
      || self.bypass_rls.is_some()
      || self.can_create_db.is_some()
      || self.can_create_role.is_some()
      || self.can_login.is_some()
      || self.inherit.is_some()
      || self.can_replicate.is_some()
  }

  fn timeout_scope_check(&self, name: &str) -> PgResult<()> {
    if self.in_database.is_some()
      && (timeout_kind_of(name).is_some()
        || name.eq_ignore_ascii_case("idle_session_timeout")
        || name.eq_ignore_ascii_case("idle_in_transaction_session_timeout"))
    {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "database-scoped role timeouts are not supported",
      ));
    }
    Ok(())
  }
}

/// Parses `CREATE ROLE/USER` or `ALTER ROLE/USER` options anchored at `def`.
pub(super) fn parse_role_def_opt(
  arena: &AstArena<'_>,
  def: &RoleDef,
  sql: &str,
) -> PgResult<RoleOptSpec> {
  let mut spec = RoleOptSpec::default();
  if let Ok(tok) = Lexer::new(def.span.slice(sql)).next_token()
    && word_ci(&tok).is_some_and(|w| w.eq_ignore_ascii_case("user"))
  {
    spec.is_user = true;
  }
  let opt_start = arena
    .list_slice(def.name)
    .last()
    .map_or(def.span.start() as usize, |id| {
      arena.node(*id).span().end() as usize
    });
  let opt_end = (def.span.end() as usize).min(sql.len());
  let option_sql = sql.get(opt_start.min(opt_end)..opt_end).unwrap_or_default();
  if option_sql.trim().is_empty() {
    return Ok(spec);
  }
  let token_li = lex_stmt_token_li(option_sql)?;
  let mut idx = usize::from(
    token_li
      .first()
      .and_then(word_ci)
      .is_some_and(|w| w.eq_ignore_ascii_case("with")),
  );
  while idx < token_li.len() {
    let Some(word) = word_ci(&token_li[idx]) else {
      idx += 1;
      continue;
    };
    if word.eq_ignore_ascii_case("superuser") {
      spec.superuser = Some(true);
      idx += 1;
    } else if word.eq_ignore_ascii_case("nosuperuser") {
      spec.superuser = Some(false);
      idx += 1;
    } else if word.eq_ignore_ascii_case("createdb") {
      spec.can_create_db = Some(true);
      idx += 1;
    } else if word.eq_ignore_ascii_case("nocreatedb") {
      spec.can_create_db = Some(false);
      idx += 1;
    } else if word.eq_ignore_ascii_case("createrole") {
      spec.can_create_role = Some(true);
      idx += 1;
    } else if word.eq_ignore_ascii_case("nocreaterole") {
      spec.can_create_role = Some(false);
      idx += 1;
    } else if word.eq_ignore_ascii_case("login") {
      spec.can_login = Some(true);
      idx += 1;
    } else if word.eq_ignore_ascii_case("nologin") {
      spec.can_login = Some(false);
      idx += 1;
    } else if word.eq_ignore_ascii_case("replication") {
      spec.can_replicate = Some(true);
      idx += 1;
    } else if word.eq_ignore_ascii_case("noreplication") {
      spec.can_replicate = Some(false);
      idx += 1;
    } else if word.eq_ignore_ascii_case("bypassrls") {
      spec.bypass_rls = Some(true);
      idx += 1;
    } else if word.eq_ignore_ascii_case("nobypassrls") {
      spec.bypass_rls = Some(false);
      idx += 1;
    } else if word.eq_ignore_ascii_case("noinherit") || word.eq_ignore_ascii_case("inherit") {
      spec.inherit = Some(word.eq_ignore_ascii_case("inherit"));
      idx += 1;
    } else if word.eq_ignore_ascii_case("encrypted") || word.eq_ignore_ascii_case("unencrypted") {
      idx += 1;
    } else if word.eq_ignore_ascii_case("password") {
      idx += 1;
      let Some(tok) = token_li.get(idx) else {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "PASSWORD requires a string literal or NULL",
        ));
      };
      match &tok.kind {
        TokenKind::String { value, .. } => {
          spec.password = Some(Some(value.to_string()));
          idx += 1;
        }
        _ if word_ci(tok).is_some_and(|w| w.eq_ignore_ascii_case("null")) => {
          spec.password = Some(None);
          idx += 1;
        }
        _ => {
          return Err(pg_error(
            SQLSTATE_SYNTAX_ERROR,
            "PASSWORD requires a string literal or NULL",
          ));
        }
      }
    } else if word.eq_ignore_ascii_case("in")
      && token_li
        .get(idx + 1)
        .and_then(word_ci)
        .is_some_and(|w| w.eq_ignore_ascii_case("database"))
      && let Some(db_name) = token_li.get(idx + 2).and_then(ident_text)
    {
      spec.in_database = Some(db_name);
      idx += 3;
    } else if word.eq_ignore_ascii_case("set") {
      let Some(guc) = token_li.get(idx + 1).and_then(ident_text) else {
        idx += 1;
        continue;
      };
      spec.timeout_scope_check(&guc)?;
      if guc.eq_ignore_ascii_case("search_path") {
        let start = token_li[idx].span.start() as usize;
        if token_li
          .get(idx + 2)
          .and_then(word_ci)
          .is_some_and(|w| w.eq_ignore_ascii_case("from"))
        {
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "ALTER ROLE SET search_path FROM CURRENT is not supported",
          ));
        }
        let value = parse_search_path_setting(&option_sql[start..])?;
        spec.setting = Some(RoleSettingStmt::SearchPath(value));
        break;
      }
      idx += 2;
      if let Some(op) = token_li.get(idx) {
        if matches!(op.kind, TokenKind::Eq)
          || word_ci(op).is_some_and(|w| w.eq_ignore_ascii_case("to"))
        {
          idx += 1;
        } else if word_ci(op).is_some_and(|w| w.eq_ignore_ascii_case("from"))
          && token_li
            .get(idx + 1)
            .and_then(word_ci)
            .is_some_and(|w| w.eq_ignore_ascii_case("current"))
        {
          idx += 2;
          continue;
        }
      }
      if guc.eq_ignore_ascii_case("role") {
        if let Some(tok) = token_li.get(idx) {
          let val = match &tok.kind {
            TokenKind::String { value, .. } => Some(value.to_string()),
            _ => ident_text(tok),
          };
          if let Some(val) = val {
            spec.setting = Some(RoleSettingStmt::Role(val));
            idx += 1;
          }
        }
      } else if let Some(kind) = timeout_kind_of(&guc) {
        if let Some((ms, consumed)) = parse_timeout_token_li(&token_li[idx..]) {
          spec.timeout_li.push((kind, ms));
          idx += consumed;
        }
      } else if token_li.get(idx).is_some() {
        idx += 1;
      }
    } else if word.eq_ignore_ascii_case("reset") {
      if let Some(guc) = token_li.get(idx + 1).and_then(ident_text) {
        spec.timeout_scope_check(&guc)?;
        if guc.eq_ignore_ascii_case("role") {
          spec.setting = Some(RoleSettingStmt::Role(String::from("default")));
        } else if guc.eq_ignore_ascii_case("search_path") {
          spec.setting = Some(RoleSettingStmt::SearchPath(None));
        } else if let Some(kind) = timeout_kind_of(&guc) {
          spec.timeout_li.push((kind, 0));
        } else if guc.eq_ignore_ascii_case("all") {
          spec.setting = Some(RoleSettingStmt::ResetAll);
          if spec.in_database.is_none() {
            spec.timeout_li.push((TimeoutKind::Statement, 0));
            spec.timeout_li.push((TimeoutKind::Transaction, 0));
            spec.timeout_li.push((TimeoutKind::Lock, 0));
          }
        }
        idx += 2;
      } else {
        idx += 1;
      }
    } else if word.eq_ignore_ascii_case("connection")
      && token_li
        .get(idx + 1)
        .and_then(word_ci)
        .is_some_and(|w| w.eq_ignore_ascii_case("limit"))
    {
      idx += 2;
      if matches!(token_li.get(idx).map(|t| &t.kind), Some(TokenKind::Minus)) {
        idx += 1;
      }
      if matches!(
        token_li.get(idx).map(|t| &t.kind),
        Some(TokenKind::Number { .. })
      ) {
        idx += 1;
      }
    } else if word.eq_ignore_ascii_case("valid")
      && token_li
        .get(idx + 1)
        .and_then(word_ci)
        .is_some_and(|w| w.eq_ignore_ascii_case("until"))
    {
      idx += 2;
      if matches!(
        token_li.get(idx).map(|t| &t.kind),
        Some(TokenKind::String { .. })
      ) {
        idx += 1;
      }
    } else {
      idx += 1;
    }
  }
  Ok(spec)
}

/// Resolves `SET` / `RESET` options parsed into [`DatabaseOpts`], failing closed
/// on `FROM CURRENT` and unsupported database-level GUCs (`GV8_06`).
pub(super) fn timeout_opts_from_db_opts(opts: &DatabaseOpts) -> PgResult<Vec<(TimeoutKind, u64)>> {
  if let Some(guc) = opts.from_current_li.first() {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      format!("ALTER DATABASE ... SET \"{guc}\" FROM CURRENT is not supported"),
    ));
  }
  let mut out = Vec::new();
  for (key, val) in &opts.set_param_li {
    let Some(kind) = timeout_kind_of(key) else {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("ALTER DATABASE ... SET \"{key}\" is not supported"),
      ));
    };
    let ms = if val.eq_ignore_ascii_case("default") {
      0
    } else {
      parse_duration_ms(val)
        .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?
    };
    out.push((kind, ms));
  }
  for key in &opts.reset_param_li {
    if key.eq_ignore_ascii_case("all") {
      out.push((TimeoutKind::Statement, 0));
      out.push((TimeoutKind::Transaction, 0));
      out.push((TimeoutKind::Lock, 0));
    } else if let Some(kind) = timeout_kind_of(key) {
      out.push((kind, 0));
    } else {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("ALTER DATABASE ... RESET \"{key}\" is not supported"),
      ));
    }
  }
  Ok(out)
}

fn lex_stmt_token_li(sql: &str) -> PgResult<Vec<Token<'_>>> {
  let mut lexer = Lexer::new(sql);
  let mut out = Vec::new();
  loop {
    let tok = lexer
      .next_token()
      .map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    if matches!(tok.kind, TokenKind::Eof | TokenKind::Semicolon) {
      break;
    }
    out.push(tok);
  }
  Ok(out)
}

fn word_ci<'a>(tok: &'a Token<'a>) -> Option<&'a str> {
  match &tok.kind {
    TokenKind::Keyword { text, .. } => Some(*text),
    TokenKind::Ident {
      name,
      quoted: false,
    } => Some(name.as_str()),
    _ => None,
  }
}

fn ident_text(tok: &Token<'_>) -> Option<String> {
  match &tok.kind {
    TokenKind::Keyword { text, .. } => Some((*text).to_owned()),
    TokenKind::Ident { name, .. } => Some(name.to_string()),
    _ => None,
  }
}

fn timeout_kind_of(name: &str) -> Option<TimeoutKind> {
  if name.eq_ignore_ascii_case("statement_timeout") {
    Some(TimeoutKind::Statement)
  } else if name.eq_ignore_ascii_case("transaction_timeout") {
    Some(TimeoutKind::Transaction)
  } else if name.eq_ignore_ascii_case("lock_timeout") {
    Some(TimeoutKind::Lock)
  } else {
    None
  }
}

fn parse_timeout_token_li(tail: &[Token<'_>]) -> Option<(u64, usize)> {
  let first = tail.first()?;
  match &first.kind {
    TokenKind::String { value, .. } => parse_duration_ms(value.as_str()).ok().map(|ms| (ms, 1)),
    TokenKind::Number { text, .. } => {
      if let Some(unit) = tail.get(1).and_then(word_ci) {
        let joined = format!("{text}{unit}");
        if let Ok(ms) = parse_duration_ms(&joined) {
          return Some((ms, 2));
        }
      }
      parse_duration_ms(text).ok().map(|ms| (ms, 1))
    }
    _ if word_ci(first).is_some_and(|w| w.eq_ignore_ascii_case("default")) => Some((0, 1)),
    _ => None,
  }
}
