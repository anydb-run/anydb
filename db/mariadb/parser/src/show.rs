//! MariaDB `SHOW` lowering and `SET` session statements.

use anydb_sql_ir::{
  Error as IrError, Ident, IrExpr, IrStmt, Result as IrResult, ShowScope, ShowStmt, ShowTarget,
};

use crate::{expr::parse_expr, lexer::TokenKind, stmt::Parser};

/// Parses one `SHOW` statement.
pub(crate) fn parse_show(parser: &mut Parser<'_>) -> IrResult<IrStmt> {
  parser.expect_word("SHOW")?;
  let mut full = false;
  let mut scope = ShowScope::Session;
  loop {
    if parser.eat_word("FULL") || parser.eat_word("EXTENDED") {
      full = true;
      continue;
    }
    if parser.eat_word("GLOBAL") {
      scope = ShowScope::Global;
      continue;
    }
    if parser.eat_word("SESSION") || parser.eat_word("LOCAL") {
      scope = ShowScope::Session;
      continue;
    }
    break;
  }
  if parser.eat_word("VARIABLES") {
    let (filter, where_clause) = parse_filter(parser)?;
    return Ok(show(
      ShowTarget::VariableList { scope },
      filter,
      where_clause,
    ));
  }
  if parser.eat_word("STATUS") {
    let (filter, where_clause) = parse_filter(parser)?;
    return Ok(show(ShowTarget::StatusList { scope }, filter, where_clause));
  }
  if parser.eat_word("DATABASES") {
    let (filter, where_clause) = parse_filter(parser)?;
    return Ok(show(ShowTarget::DatabaseList, filter, where_clause));
  }
  if parser.eat_word("SCHEMAS") {
    let (filter, where_clause) = parse_filter(parser)?;
    return Ok(show(ShowTarget::SchemaList, filter, where_clause));
  }
  if parser.eat_word("TABLES") {
    let schema = parse_schema(parser)?;
    let (filter, where_clause) = parse_filter(parser)?;
    return Ok(show(
      ShowTarget::TableList { schema, full },
      filter,
      where_clause,
    ));
  }
  if parser.eat_word("COLUMNS") || parser.eat_word("FIELDS") {
    if !parser.eat_word("FROM") {
      parser.eat_word("IN");
    }
    let table = parser.object_name()?;
    let schema = parse_schema(parser)?;
    let (filter, where_clause) = parse_filter(parser)?;
    return Ok(show(
      ShowTarget::ColumnList {
        table,
        schema,
        full,
      },
      filter,
      where_clause,
    ));
  }
  if parser.eat_word("INDEX") || parser.eat_word("INDEXES") || parser.eat_word("KEYS") {
    if !parser.eat_word("FROM") {
      parser.eat_word("IN");
    }
    let table = parser.object_name()?;
    let schema = parse_schema(parser)?;
    return Ok(show(ShowTarget::IndexList { table, schema }, None, None));
  }
  if parser.eat_word("TABLE") {
    parser.expect_word("STATUS")?;
    let schema = parse_schema(parser)?;
    let (filter, where_clause) = parse_filter(parser)?;
    return Ok(show(
      ShowTarget::TableStatus { schema },
      filter,
      where_clause,
    ));
  }
  if parser.eat_word("CREATE") {
    if parser.eat_word("DATABASE") || parser.eat_word("SCHEMA") {
      let name = parser.ident()?;
      return Ok(show(ShowTarget::CreateDatabase(name), None, None));
    }
    parser.expect_word("TABLE")?;
    let name = parser.object_name()?;
    return Ok(show(ShowTarget::CreateTable(name), None, None));
  }
  if parser.eat_word("ENGINES") {
    return Ok(show(ShowTarget::EngineList, None, None));
  }
  if parser.eat_word("CHARACTER") {
    parser.expect_word("SET")?;
    let (filter, where_clause) = parse_filter(parser)?;
    return Ok(show(
      ShowTarget::CharsetList { pattern: filter },
      None,
      where_clause,
    ));
  }
  if parser.eat_word("CHARSET") {
    let (filter, where_clause) = parse_filter(parser)?;
    return Ok(show(
      ShowTarget::CharsetList { pattern: filter },
      None,
      where_clause,
    ));
  }
  if parser.eat_word("COLLATION") {
    let (filter, where_clause) = parse_filter(parser)?;
    return Ok(show(
      ShowTarget::CollationList { pattern: filter },
      None,
      where_clause,
    ));
  }
  if parser.eat_word("TRIGGERS") {
    let schema = parse_schema(parser)?;
    let (filter, where_clause) = parse_filter(parser)?;
    return Ok(show(
      ShowTarget::TriggerList { schema },
      filter,
      where_clause,
    ));
  }
  if parser.eat_word("PROCESSLIST") {
    return Ok(show(ShowTarget::ProcessList { full }, None, None));
  }
  if parser.eat_word("GRANTS") {
    let (user, host) = parse_grant_account(parser)?;
    return Ok(show(ShowTarget::GrantList { user, host }, None, None));
  }
  if parser.eat_word("WARNINGS") {
    return Ok(show(ShowTarget::WarningList, None, None));
  }
  if parser.eat_word("ERRORS") {
    return Ok(show(ShowTarget::ErrorList, None, None));
  }
  let token = parser.peek();
  if token.kind == TokenKind::Word && is_unsupported_show(token.text) {
    return Err(IrError::Unsupported(format!("SHOW {}", token.text).into()));
  }
  let name = parser.ident()?;
  Ok(show(ShowTarget::Variable(name), None, None))
}

/// Parses an optional `FROM db` or `IN db` schema restriction.
fn parse_schema(parser: &mut Parser<'_>) -> IrResult<Option<Ident>> {
  if parser.eat_word("FROM") || parser.eat_word("IN") {
    return Ok(Some(parser.ident()?));
  }
  Ok(None)
}

/// Parsed `LIKE` and `WHERE` filters of one `SHOW` statement.
type FilterOut = (Option<String>, Option<Box<IrExpr>>);

/// Parses an optional `LIKE 'pattern'` or `WHERE <expr>` filter.
fn parse_filter(parser: &mut Parser<'_>) -> IrResult<FilterOut> {
  if parser.eat_word("LIKE") {
    return Ok((Some(parser.string()?), None));
  }
  if parser.eat_word("WHERE") {
    return Ok((None, Some(Box::new(parse_expr(parser)?))));
  }
  Ok((None, None))
}

/// Parses the optional `FOR 'user'@'host'` clause of `SHOW GRANTS`.
type GrantAccountOut = (Option<Ident>, Option<String>);

fn parse_grant_account(parser: &mut Parser<'_>) -> IrResult<GrantAccountOut> {
  if !parser.eat_word("FOR") {
    return Ok((None, None));
  }
  if parser.eat_word("CURRENT_USER") {
    if parser.eat_symbol("(") {
      parser.expect_symbol(")")?;
    }
    return Ok((None, None));
  }
  let user = match parser.peek().kind {
    TokenKind::Str => Ident::new(parser.string()?),
    _ => parser.ident()?,
  };
  let host = parse_account_host(parser)?;
  Ok((Some(user), host))
}

/// Parses the optional `@'host'` suffix of one account reference.
pub(crate) fn parse_account_host(parser: &mut Parser<'_>) -> IrResult<Option<String>> {
  let token = parser.peek();
  if token.kind != TokenKind::Variable || token.text != "@" {
    return Ok(None);
  }
  parser.advance();
  let host = match parser.peek().kind {
    TokenKind::Str => parser.string()?,
    _ => parser.ident()?.as_str().to_owned(),
  };
  Ok(Some(host))
}

/// Builds a `SHOW` statement.
fn show(target: ShowTarget, filter: Option<String>, where_clause: Option<Box<IrExpr>>) -> IrStmt {
  IrStmt::Show(Box::new(ShowStmt {
    target,
    filter,
    where_clause,
  }))
}

/// Whether a bare SHOW class has no shared IR node.
fn is_unsupported_show(word: &str) -> bool {
  matches!(
    word.to_ascii_lowercase().as_str(),
    "privileges"
      | "master"
      | "slave"
      | "replica"
      | "binary"
      | "binlog"
      | "open"
      | "plugins"
      | "profiles"
      | "events"
      | "function"
      | "procedure"
  )
}

/// Parses and validates a `SET` statement; session state has no IR node.
pub(crate) fn parse_set(parser: &mut Parser<'_>) -> IrResult<()> {
  parser.expect_word("SET")?;
  if parser.eat_word("NAMES") {
    let _ = parse_charset(parser)?;
    if parser.eat_word("COLLATE") {
      let _ = parse_charset(parser)?;
    }
    return Ok(());
  }
  if parser.eat_word("CHARACTER") {
    parser.expect_word("SET")?;
    let _ = parse_charset(parser)?;
    return Ok(());
  }
  parser.eat_word("SESSION");
  parser.eat_word("GLOBAL");
  parser.eat_word("LOCAL");
  if parser.eat_word("TRANSACTION") {
    consume_rest(parser);
    return Ok(());
  }
  if parser.eat_word("PASSWORD") {
    consume_rest(parser);
    return Ok(());
  }
  loop {
    parse_set_target(parser)?;
    if !parser.eat_symbol("=") && !parser.eat_symbol(":=") {
      return parser.error("expected = in SET");
    }
    let _ = parse_expr(parser)?;
    if !parser.eat_symbol(",") {
      break;
    }
  }
  Ok(())
}

/// Parses the left side of one `SET` assignment.
fn parse_set_target(parser: &mut Parser<'_>) -> IrResult<()> {
  let token = parser.peek();
  if token.kind == TokenKind::Variable {
    parser.advance();
    while parser.eat_symbol(".") {
      let _ = parser.ident()?;
    }
    return Ok(());
  }
  let _ = parser.ident()?;
  while parser.eat_symbol(".") {
    let _ = parser.ident()?;
  }
  Ok(())
}

/// Parses a charset or collation name.
fn parse_charset(parser: &mut Parser<'_>) -> IrResult<String> {
  match parser.peek().kind {
    TokenKind::Str => parser.string(),
    _ => Ok(parser.ident()?.as_str().to_owned()),
  }
}

/// Consumes every remaining token in the statement.
fn consume_rest(parser: &mut Parser<'_>) {
  while !parser.at_eof() {
    parser.advance();
  }
}
