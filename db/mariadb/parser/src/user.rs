//! MariaDB account and privilege management statements.
//!
//! `CREATE USER`, `ALTER USER`, `DROP USER`, `GRANT`, `REVOKE` and
//! `FLUSH PRIVILEGES` lower onto the shared DDL action set so the executor can
//! enforce tenant-scoped privileges without a MariaDB-only IR variant.

use anydb_sql_ir::{
  DdlAction, DdlStmt, GrantScope, Ident, IrStmt, Result as IrResult, UserIdent, UserSpec,
};

use crate::{lexer::TokenKind, show::parse_account_host, stmt::Parser};

/// Parses one account or privilege statement.
pub(crate) fn parse_user_admin(parser: &mut Parser<'_>) -> IrResult<IrStmt> {
  let action = if parser.eat_word("CREATE") {
    parser.expect_word("USER")?;
    let if_not_exists = parse_if_not_exists(parser)?;
    DdlAction::CreateUser {
      if_not_exists,
      user_li: parse_spec_li(parser)?,
    }
  } else if parser.eat_word("ALTER") {
    parser.expect_word("USER")?;
    DdlAction::AlterUser {
      user_li: parse_spec_li(parser)?,
    }
  } else if parser.eat_word("DROP") {
    parser.expect_word("USER")?;
    let if_exists = parse_if_exists(parser)?;
    DdlAction::DropUser {
      if_exists,
      user_li: parse_account_li(parser)?,
    }
  } else if parser.eat_word("GRANT") {
    let (priv_li, scope) = parse_priv_scope(parser)?;
    parser.expect_word("TO")?;
    let user_li = parse_account_li(parser)?;
    let mut with_grant_option = false;
    if parser.eat_word("WITH") {
      parser.expect_word("GRANT")?;
      parser.expect_word("OPTION")?;
      with_grant_option = true;
    }
    DdlAction::Grant {
      priv_li,
      scope,
      user_li,
      with_grant_option,
    }
  } else if parser.eat_word("REVOKE") {
    let (priv_li, scope) = parse_priv_scope(parser)?;
    parser.expect_word("FROM")?;
    DdlAction::Revoke {
      priv_li,
      scope,
      user_li: parse_account_li(parser)?,
    }
  } else {
    parser.expect_word("FLUSH")?;
    parser.expect_word("PRIVILEGES")?;
    DdlAction::FlushPrivileges
  };
  Ok(IrStmt::Ddl(Box::new(DdlStmt { action })))
}

/// Parses `IF NOT EXISTS`.
fn parse_if_not_exists(parser: &mut Parser<'_>) -> IrResult<bool> {
  if parser.eat_word("IF") {
    parser.expect_word("NOT")?;
    parser.expect_word("EXISTS")?;
    return Ok(true);
  }
  Ok(false)
}

/// Parses `IF EXISTS`.
fn parse_if_exists(parser: &mut Parser<'_>) -> IrResult<bool> {
  if parser.eat_word("IF") {
    parser.expect_word("EXISTS")?;
    return Ok(true);
  }
  Ok(false)
}

/// Parses one comma-separated account list.
fn parse_account_li(parser: &mut Parser<'_>) -> IrResult<Vec<UserIdent>> {
  let mut out = Vec::new();
  loop {
    out.push(parse_account(parser)?);
    if !parser.eat_symbol(",") {
      break;
    }
  }
  Ok(out)
}

/// Parses one `'user'@'host'` reference.
fn parse_account(parser: &mut Parser<'_>) -> IrResult<UserIdent> {
  let user = parse_ident_or_string(parser)?;
  let host = parse_account_host(parser)?;
  Ok(UserIdent { user, host })
}

/// Parses one account specification with an optional password.
fn parse_spec_li(parser: &mut Parser<'_>) -> IrResult<Vec<UserSpec>> {
  let mut out = Vec::new();
  loop {
    let user = parse_ident_or_string(parser)?;
    let host = parse_account_host(parser)?;
    let mut password = None;
    if parser.eat_word("IDENTIFIED") {
      if parser.eat_word("WITH") {
        let _ = parser.ident()?;
      }
      if parser.eat_word("BY") || parser.eat_word("AS") {
        password = Some(parser.string()?);
      }
    }
    out.push(UserSpec {
      user,
      host,
      password,
    });
    if !parser.eat_symbol(",") {
      break;
    }
  }
  Ok(out)
}

/// Parses a bare word or quoted/string account name.
fn parse_ident_or_string(parser: &mut Parser<'_>) -> IrResult<Ident> {
  if parser.peek().kind == TokenKind::Str {
    return Ok(Ident::new(parser.string()?));
  }
  parser.ident()
}

/// Parses `<privs> ON <scope>` of one `GRANT` or `REVOKE`.
fn parse_priv_scope(parser: &mut Parser<'_>) -> IrResult<(Vec<String>, GrantScope)> {
  let priv_li = parse_priv_li(parser)?;
  parser.expect_word("ON")?;
  Ok((priv_li, parse_scope(parser)?))
}

/// Parses one comma-separated privilege name list.
fn parse_priv_li(parser: &mut Parser<'_>) -> IrResult<Vec<String>> {
  let mut out = Vec::new();
  loop {
    if parser.eat_word("ALL") {
      parser.eat_word("PRIVILEGES");
      out.push(String::from("ALL"));
    } else {
      let name = parser.ident()?.as_str().to_owned();
      if name.eq_ignore_ascii_case("GRANT") && parser.eat_word("OPTION") {
        out.push(String::from("GRANT OPTION"));
      } else {
        out.push(name);
      }
    }
    if !parser.eat_symbol(",") {
      break;
    }
  }
  Ok(out)
}

/// Parses the `ON <scope>` object of one privilege statement.
fn parse_scope(parser: &mut Parser<'_>) -> IrResult<GrantScope> {
  if parser.eat_symbol("*") {
    parser.expect_symbol(".")?;
    parser.expect_symbol("*")?;
    return Ok(GrantScope::Global);
  }
  let first = parser.ident()?;
  if !parser.eat_symbol(".") {
    return Ok(GrantScope::Table(anydb_sql_ir::ObjectName::new(vec![
      first,
    ])));
  }
  if parser.eat_symbol("*") {
    return Ok(GrantScope::Database(first));
  }
  let mut part_li = vec![first, parser.ident()?];
  while parser.eat_symbol(".") {
    part_li.push(parser.ident()?);
  }
  Ok(GrantScope::Table(anydb_sql_ir::ObjectName::new(part_li)))
}
