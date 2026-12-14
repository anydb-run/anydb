//! MariaDB `SHOW` lowering and `SET` session statements.

use anydb_sql_ir::{
  Error as IrError, Ident, IrExpr, IrStmt, ObjectName, Result as IrResult, SetScope, SetStmt,
  SetValue, ShowScope, ShowStmt, ShowTarget, UseStmt, VarAssignment,
};

use crate::{dml, expr::parse_expr, lexer::TokenKind, stmt::Parser};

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
  if parser.eat_word("PROCEDURE") {
    parser.expect_word("STATUS")?;
    let (filter, where_clause) = parse_filter(parser)?;
    return Ok(show(ShowTarget::ProcedureStatus, filter, where_clause));
  }
  if parser.eat_word("FUNCTION") {
    parser.expect_word("STATUS")?;
    let (filter, where_clause) = parse_filter(parser)?;
    return Ok(show(ShowTarget::FunctionStatus, filter, where_clause));
  }
  if parser.eat_word("EVENTS") {
    let schema = parse_schema(parser)?;
    let (filter, where_clause) = parse_filter(parser)?;
    return Ok(show(ShowTarget::EventList { schema }, filter, where_clause));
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
  if parser.eat_word("MASTER") {
    parser.expect_word("STATUS")?;
    return Ok(show(ShowTarget::MasterStatus, None, None));
  }
  if parser.eat_word("SLAVE") {
    parser.expect_word("STATUS")?;
    return Ok(show(ShowTarget::SlaveStatus, None, None));
  }
  if parser.eat_word("BINARY") {
    parser.expect_word("LOGS")?;
    return Ok(show(ShowTarget::BinaryLogs, None, None));
  }
  if parser.eat_word("BINLOG") {
    parser.expect_word("EVENTS")?;
    return Ok(show(parse_binlog_events(parser)?, None, None));
  }
  let token = parser.peek();
  if token.kind == TokenKind::Word && is_unsupported_show(token.text) {
    return Err(IrError::Unsupported(format!("SHOW {}", token.text).into()));
  }
  let name = parser.ident()?;
  Ok(show(ShowTarget::Variable(name), None, None))
}

/// Parses the optional `IN`, `FROM` and `LIMIT` clauses of
/// `SHOW BINLOG EVENTS`.
fn parse_binlog_events(parser: &mut Parser<'_>) -> IrResult<ShowTarget> {
  let log_name = if parser.eat_word("IN") {
    Some(parser.string()?)
  } else {
    None
  };
  let from_pos = if parser.eat_word("FROM") {
    Some(position(parser)?)
  } else {
    None
  };
  let (offset, limit) = if parser.eat_word("LIMIT") {
    let first = position(parser)?;
    if parser.eat_symbol(",") {
      (Some(first), Some(position(parser)?))
    } else {
      (None, Some(first))
    }
  } else {
    (None, None)
  };
  Ok(ShowTarget::BinlogEvents {
    log_name,
    from_pos,
    limit,
    offset,
  })
}

fn position(parser: &mut Parser<'_>) -> IrResult<u64> {
  let value = parser.integer()?;
  u64::try_from(value).map_err(|_| IrError::InvalidLiteral(format!("position {value}")))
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
  )
}

/// Parses one `SET` statement into its typed assignments.
pub(crate) fn parse_set(parser: &mut Parser<'_>) -> IrResult<IrStmt> {
  parser.expect_word("SET")?;
  let scope = parse_set_scope(parser);
  if parser.eat_word("NAMES") {
    let charset = parse_charset(parser)?;
    let mut assignment_li = charset_assignment_li(&charset);
    if parser.eat_word("COLLATE") {
      let collation = parse_charset(parser)?;
      assignment_li.push(text_assignment("collation_connection", &collation));
    }
    return Ok(set_stmt(scope, assignment_li));
  }
  if parser.eat_word("CHARACTER") {
    parser.expect_word("SET")?;
    let charset = parse_charset(parser)?;
    return Ok(set_stmt(scope, charset_assignment_li(&charset)));
  }
  if parser.eat_word("TRANSACTION") {
    let assignment_li = parse_transaction_option_li(parser)?;
    return Ok(set_stmt(scope, assignment_li));
  }
  if parser.eat_word("PASSWORD") {
    return Err(IrError::Unsupported("SET PASSWORD".into()));
  }
  let mut assignment_li = Vec::new();
  loop {
    let name = parse_set_target(parser)?;
    if !parser.eat_symbol("=") && !parser.eat_symbol(":=") {
      return parser.error("expected = in SET");
    }
    let value = assignment_value(parse_expr(parser)?);
    assignment_li.push(VarAssignment::new(name, value));
    if !parser.eat_symbol(",") {
      break;
    }
  }
  let scope = target_scope(scope, &assignment_li);
  Ok(set_stmt(scope, assignment_li))
}

/// Lifts a uniform `@@global` or `@@session` target prefix onto the statement.
fn target_scope(default_scope: SetScope, assignment_li: &[VarAssignment]) -> SetScope {
  let mut scope = None;
  for assignment in assignment_li {
    let Some(first) = assignment.name.part_li.first().map(Ident::as_str) else {
      return default_scope;
    };
    let target = if first.eq_ignore_ascii_case("@@global") {
      SetScope::Global
    } else if first.eq_ignore_ascii_case("@@session") || first.eq_ignore_ascii_case("@@local") {
      SetScope::Session
    } else {
      return default_scope;
    };
    match scope {
      Some(previous) if previous != target => return default_scope,
      _ => scope = Some(target),
    }
  }
  match scope {
    Some(scope) => scope,
    None => default_scope,
  }
}

/// Parses one `USE database` statement.
pub(crate) fn parse_use(parser: &mut Parser<'_>) -> IrResult<IrStmt> {
  parser.expect_word("USE")?;
  let database = parser.ident()?;
  Ok(IrStmt::Use(UseStmt { database }))
}

/// Parses `EXPLAIN`, `DESCRIBE` and `DESC`.
///
/// A statement form lowers to the statement it describes, while a relation
/// form lowers to the same `SHOW COLUMNS` node the equivalent `SHOW` uses.
pub(crate) fn parse_explain(parser: &mut Parser<'_>) -> IrResult<Vec<IrStmt>> {
  let explain = parser.eat_word("EXPLAIN");
  if explain {
    parser.eat_word("EXTENDED");
    parser.eat_word("PARTITIONS");
  } else if !parser.eat_word("DESCRIBE") {
    parser.expect_word("DESC")?;
  }
  if parser.at_word("SELECT")
    || parser.at_word("WITH")
    || parser.at_word("VALUES")
    || parser.at_symbol("(")
  {
    let query = parser.parse_query()?;
    return Ok(vec![IrStmt::Select(Box::new(query))]);
  }
  if parser.at_word("INSERT") || parser.at_word("REPLACE") {
    return dml::parse_insert(parser);
  }
  if parser.at_word("UPDATE") {
    let stmt = dml::parse_update(parser)?;
    return Ok(vec![IrStmt::Update(Box::new(stmt))]);
  }
  if parser.at_word("DELETE") {
    let stmt = dml::parse_delete(parser)?;
    return Ok(vec![IrStmt::Delete(Box::new(stmt))]);
  }
  let table = parser.object_name()?;
  let filter = match parser.peek().kind {
    TokenKind::Eof => None,
    TokenKind::Word | TokenKind::Quoted => Some(parser.ident()?.as_str().to_owned()),
    _ => return parser.error("unexpected token after relation name"),
  };
  Ok(vec![show(
    ShowTarget::ColumnList {
      table,
      schema: None,
      full: false,
    },
    filter,
    None,
  )])
}

/// Parses the optional `SESSION`, `GLOBAL` or `LOCAL` layer of a `SET`.
fn parse_set_scope(parser: &mut Parser<'_>) -> SetScope {
  if parser.eat_word("GLOBAL") {
    SetScope::Global
  } else if parser.eat_word("LOCAL") {
    SetScope::Local
  } else {
    parser.eat_word("SESSION");
    SetScope::Session
  }
}

/// Parses the left side of one `SET` assignment.
fn parse_set_target(parser: &mut Parser<'_>) -> IrResult<ObjectName> {
  let token = parser.peek();
  if token.kind == TokenKind::Variable {
    parser.advance();
    return variable_name(parser, token.text);
  }
  let mut part_li = vec![parser.ident()?];
  while parser.eat_symbol(".") {
    part_li.push(parser.ident()?);
  }
  Ok(ObjectName::new(part_li))
}

/// Lowers one `@name` or `@@[scope.]name` assignment target.
fn variable_name(parser: &mut Parser<'_>, raw: &str) -> IrResult<ObjectName> {
  let Some(rest) = raw.strip_prefix("@@") else {
    return Ok(ObjectName::simple(raw));
  };
  let scope = if rest.eq_ignore_ascii_case("global") {
    Some("@@global")
  } else if rest.eq_ignore_ascii_case("session") {
    Some("@@session")
  } else if rest.eq_ignore_ascii_case("local") {
    Some("@@local")
  } else {
    None
  };
  let Some(scope) = scope else {
    return Ok(ObjectName::new(vec![
      Ident::new("@@"),
      Ident::new(rest.to_owned()),
    ]));
  };
  parser.expect_symbol(".")?;
  let name = parser.ident()?;
  Ok(ObjectName::new(vec![Ident::new(scope), name]))
}

/// Parses `SET TRANSACTION` characteristics into typed assignments.
fn parse_transaction_option_li(parser: &mut Parser<'_>) -> IrResult<Vec<VarAssignment>> {
  let mut assignment_li = Vec::new();
  loop {
    if parser.eat_word("ISOLATION") {
      parser.expect_word("LEVEL")?;
      let level = parse_isolation_level(parser)?;
      assignment_li.push(text_assignment("transaction_isolation", level));
    } else if parser.eat_word("READ") {
      if parser.eat_word("ONLY") {
        assignment_li.push(bool_assignment("transaction_read_only", true));
      } else if parser.eat_word("WRITE") {
        assignment_li.push(bool_assignment("transaction_read_only", false));
      } else {
        return parser.error("expected ONLY or WRITE after READ");
      }
    } else {
      return parser.error("expected ISOLATION LEVEL or READ");
    }
    if !parser.eat_symbol(",") {
      break;
    }
  }
  Ok(assignment_li)
}

/// Parses one transaction isolation level.
fn parse_isolation_level(parser: &mut Parser<'_>) -> IrResult<&'static str> {
  if parser.eat_word("SERIALIZABLE") {
    return Ok("SERIALIZABLE");
  }
  if parser.eat_word("REPEATABLE") {
    parser.expect_word("READ")?;
    return Ok("REPEATABLE-READ");
  }
  if parser.eat_word("READ") {
    if parser.eat_word("COMMITTED") {
      return Ok("READ-COMMITTED");
    }
    if parser.eat_word("UNCOMMITTED") {
      return Ok("READ-UNCOMMITTED");
    }
    return parser.error("expected COMMITTED or UNCOMMITTED");
  }
  parser.error("expected an isolation level")
}

/// Maps a nullary `DEFAULT` call onto the explicit reset form.
fn assignment_value(expr: IrExpr) -> SetValue {
  if let IrExpr::FuncCall(call) = &expr
    && call.name.part_li.len() == 1
    && call.name.part_li[0]
      .as_str()
      .eq_ignore_ascii_case("default")
    && call.arg_li.is_empty()
  {
    return SetValue::Default;
  }
  SetValue::Expr(expr)
}

/// Assignments that implement `SET NAMES` and `SET CHARACTER SET`.
fn charset_assignment_li(charset: &str) -> Vec<VarAssignment> {
  [
    "character_set_client",
    "character_set_connection",
    "character_set_results",
  ]
  .into_iter()
  .map(|name| text_assignment(name, charset))
  .collect()
}

/// Builds one text-valued assignment.
fn text_assignment(name: &str, value: &str) -> VarAssignment {
  VarAssignment::new(
    ObjectName::simple(name),
    IrExpr::Text(value.to_owned().into()),
  )
}

/// Builds one boolean-valued assignment.
fn bool_assignment(name: &str, value: bool) -> VarAssignment {
  VarAssignment::new(ObjectName::simple(name), IrExpr::Bool(value))
}

/// Wraps one assignment list into a `SET` statement.
fn set_stmt(scope: SetScope, assignment_li: Vec<VarAssignment>) -> IrStmt {
  IrStmt::Set(SetStmt::assign(scope, assignment_li))
}

/// Parses a charset or collation name.
fn parse_charset(parser: &mut Parser<'_>) -> IrResult<String> {
  match parser.peek().kind {
    TokenKind::Str => parser.string(),
    _ => Ok(parser.ident()?.as_str().to_owned()),
  }
}
