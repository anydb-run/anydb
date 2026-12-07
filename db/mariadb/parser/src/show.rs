//! MariaDB `SHOW` lowering and `SET` session statements.

use anydb_sql_ir::{Error as IrError, Ident, IrStmt, Result as IrResult, ShowStmt, ShowTarget};

use crate::{expr::parse_expr, lexer::TokenKind, stmt::Parser};

/// Parses one `SHOW` statement.
pub(crate) fn parse_show(parser: &mut Parser<'_>) -> IrResult<IrStmt> {
  parser.expect_word("SHOW")?;
  parser.eat_word("FULL");
  parser.eat_word("EXTENDED");
  parser.eat_word("GLOBAL");
  parser.eat_word("SESSION");
  parser.eat_word("LOCAL");
  if parser.eat_word("VARIABLES") {
    return Ok(show(ShowTarget::VariableList, parse_filter(parser)?));
  }
  if parser.eat_word("TABLES") {
    let schema = parse_schema(parser)?;
    return Ok(show(
      ShowTarget::TableList { schema },
      parse_filter(parser)?,
    ));
  }
  if parser.eat_word("DATABASES") {
    return Ok(show(ShowTarget::DatabaseList, parse_filter(parser)?));
  }
  if parser.eat_word("SCHEMAS") {
    return Ok(show(ShowTarget::SchemaList, parse_filter(parser)?));
  }
  if parser.eat_word("TABLE") {
    parser.expect_word("STATUS")?;
    let schema = parse_schema(parser)?;
    return Ok(show(
      ShowTarget::TableStatus { schema },
      parse_filter(parser)?,
    ));
  }
  if parser.eat_word("CREATE") {
    parser.expect_word("TABLE")?;
    let name = parser.object_name()?;
    return Ok(show(ShowTarget::CreateTable(name), None));
  }
  let token = parser.peek();
  if token.kind == TokenKind::Word && is_diagnostic_show(token.text) {
    return Err(IrError::Unsupported(format!("SHOW {}", token.text).into()));
  }
  let name = parser.ident()?;
  Ok(show(ShowTarget::Variable(name), None))
}

/// Parses an optional `FROM db` or `IN db` schema restriction.
fn parse_schema(parser: &mut Parser<'_>) -> IrResult<Option<Ident>> {
  if parser.eat_word("FROM") || parser.eat_word("IN") {
    return Ok(Some(parser.ident()?));
  }
  Ok(None)
}

/// Parses an optional `LIKE 'pattern'` filter.
fn parse_filter(parser: &mut Parser<'_>) -> IrResult<Option<String>> {
  if parser.eat_word("LIKE") {
    return Ok(Some(parser.string()?));
  }
  if parser.at_word("WHERE") {
    return Err(IrError::Unsupported("SHOW WHERE filter".into()));
  }
  Ok(None)
}

/// Builds a `SHOW` statement.
fn show(target: ShowTarget, filter: Option<String>) -> IrStmt {
  IrStmt::Show(Box::new(ShowStmt { target, filter }))
}

/// Whether a bare SHOW class has no shared IR node.
fn is_diagnostic_show(word: &str) -> bool {
  matches!(
    word.to_ascii_lowercase().as_str(),
    "warnings"
      | "errors"
      | "engines"
      | "status"
      | "processlist"
      | "grants"
      | "privileges"
      | "master"
      | "slave"
      | "replica"
      | "binary"
      | "binlog"
      | "character"
      | "collation"
      | "open"
      | "plugins"
      | "profiles"
      | "triggers"
      | "events"
      | "function"
      | "procedure"
      | "index"
      | "columns"
      | "fields"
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
