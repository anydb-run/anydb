//! MariaDB DDL lowering: `CREATE`, `ALTER`, `TRUNCATE`, `RENAME` and `DROP`.

use anydb_sql_ir::{
  AlterTableAction, DdlAction, DdlStmt, Error as IrError, Ident, IndexDef, IrStmt, ObjectName,
  Result as IrResult, SequenceDef, ViewDef,
};

use crate::{
  expr::{parse_expr, parse_order_li},
  lexer::TokenKind,
  stmt::Parser,
  table::{parse_add_action, parse_column_action, parse_create_table, parse_index_column_li},
};

/// Parses one DDL statement and returns every IR statement it produces.
pub(crate) fn parse_ddl(parser: &mut Parser<'_>) -> IrResult<Vec<IrStmt>> {
  if parser.eat_word("CREATE") {
    return parse_create(parser);
  }
  if parser.eat_word("ALTER") {
    return parse_alter(parser);
  }
  if parser.eat_word("TRUNCATE") {
    return parse_truncate(parser);
  }
  if parser.eat_word("RENAME") {
    return parse_rename(parser);
  }
  if parser.eat_word("DROP") {
    return parse_drop(parser);
  }
  parser.error("expected DDL statement")
}

/// Parses a `CREATE` statement.
fn parse_create(parser: &mut Parser<'_>) -> IrResult<Vec<IrStmt>> {
  let or_replace = if parser.eat_word("OR") {
    parser.expect_word("REPLACE")?;
    true
  } else {
    false
  };
  let temporary = parser.eat_word("TEMPORARY");
  let unique = parser.eat_word("UNIQUE");
  let fulltext = parser.eat_word("FULLTEXT");
  let spatial = parser.eat_word("SPATIAL");
  if parser.eat_word("TABLE") {
    if or_replace || unique || fulltext || spatial {
      return parser.error("invalid CREATE TABLE modifier");
    }
    let if_not_exists = parse_if_not_exists(parser)?;
    return parse_create_table(parser, temporary, if_not_exists);
  }
  if parser.eat_word("INDEX") {
    return Ok(vec![parse_create_index(parser, unique, fulltext, spatial)?]);
  }
  if parser.eat_word("VIEW") {
    let if_not_exists = parse_if_not_exists(parser)?;
    return Ok(vec![parse_create_view(parser, or_replace, if_not_exists)?]);
  }
  if parser.eat_word("DATABASE") || parser.eat_word("SCHEMA") {
    let if_not_exists = parse_if_not_exists(parser)?;
    let name = parser.object_name()?;
    parse_database_option_li(parser)?;
    return Ok(vec![ddl(DdlAction::CreateSchema {
      name,
      if_not_exists,
    })]);
  }
  if parser.eat_word("SEQUENCE") {
    let if_not_exists = parse_if_not_exists(parser)?;
    let name = parser.object_name()?;
    let def = parse_sequence(parser)?;
    return Ok(vec![ddl(DdlAction::CreateSequence {
      name,
      def: Box::new(def),
      if_not_exists,
    })]);
  }
  parser.error("unsupported CREATE statement")
}

/// Parses `CREATE [UNIQUE|FULLTEXT|SPATIAL] INDEX`.
fn parse_create_index(
  parser: &mut Parser<'_>,
  unique: bool,
  fulltext: bool,
  spatial: bool,
) -> IrResult<IrStmt> {
  let name = parser.ident()?;
  let mut method = if fulltext {
    Some("fulltext")
  } else if spatial {
    Some("spatial")
  } else {
    None
  };
  method = method.or(parse_using_method(parser));
  parser.expect_word("ON")?;
  let table = parser.object_name()?;
  let column_li = parse_index_column_li(parser)?;
  Ok(ddl(DdlAction::CreateIndex {
    def: Box::new(IndexDef {
      name: Some(name),
      table,
      column_li,
      unique,
      method: method.map(Into::into),
    }),
    if_not_exists: false,
  }))
}

/// Parses `CREATE [OR REPLACE] VIEW`.
fn parse_create_view(
  parser: &mut Parser<'_>,
  or_replace: bool,
  if_not_exists: bool,
) -> IrResult<IrStmt> {
  let name = parser.object_name()?;
  let column_li = if parser.at_symbol("(") {
    parse_ident_li(parser)?
  } else {
    Vec::new()
  };
  parser.expect_word("AS")?;
  let query = parser.parse_query()?;
  if parser.eat_word("WITH") {
    parser.eat_word("CASCADED");
    parser.eat_word("LOCAL");
    parser.expect_word("CHECK")?;
    parser.expect_word("OPTION")?;
  }
  Ok(ddl(DdlAction::CreateView {
    name,
    def: Box::new(ViewDef {
      query: Box::new(query),
      column_li,
      or_replace,
    }),
    if_not_exists,
  }))
}

/// Parses sequence options with MariaDB defaults.
fn parse_sequence(parser: &mut Parser<'_>) -> IrResult<SequenceDef> {
  let mut def = SequenceDef::default();
  while !parser.at_eof() {
    if parser.eat_word("START") {
      parser.eat_word("WITH");
      def.start = parser.integer()?;
    } else if parser.eat_word("INCREMENT") {
      parser.eat_word("BY");
      def.increment = parser.integer()?;
    } else if parser.eat_word("MINVALUE") {
      def.min_value = Some(parser.integer()?);
    } else if parser.eat_word("MAXVALUE") {
      def.max_value = Some(parser.integer()?);
    } else if parser.eat_word("NOMINVALUE") {
      def.min_value = None;
    } else if parser.eat_word("NOMAXVALUE") {
      def.max_value = None;
    } else if parser.eat_word("CACHE") {
      let _ = parser.integer()?;
    } else if parser.eat_word("NOCACHE") {
    } else if parser.eat_word("CYCLE") {
      def.cycle = true;
    } else if parser.eat_word("NOCYCLE") {
      def.cycle = false;
    } else if parser.eat_word("NO") {
      if parser.eat_word("MINVALUE") {
        def.min_value = None;
      } else if parser.eat_word("MAXVALUE") {
        def.max_value = None;
      } else if parser.eat_word("CACHE") {
      } else if parser.eat_word("CYCLE") {
        def.cycle = false;
      } else {
        return parser.error("unexpected sequence option after NO");
      }
    } else {
      return parser.error("unexpected sequence option");
    }
  }
  Ok(def)
}

/// Parses `CREATE DATABASE` options and rejects unknown trailing tokens.
fn parse_database_option_li(parser: &mut Parser<'_>) -> IrResult<()> {
  loop {
    if parser.at_eof() {
      return Ok(());
    }
    if parser.eat_word("DEFAULT") {
      if parser.at_eof() {
        return parser.error("expected database option after DEFAULT");
      }
      continue;
    }
    if parser.eat_word("CHARACTER") {
      parser.expect_word("SET")?;
      parser.eat_symbol("=");
      let _ = parser.ident()?;
    } else if parser.eat_word("CHARSET") || parser.eat_word("COLLATE") {
      parser.eat_symbol("=");
      let _ = parser.ident()?;
    } else if parser.eat_word("COMMENT") || parser.eat_word("ENCRYPTION") {
      parser.eat_symbol("=");
      let _ = parser.string()?;
    } else {
      return parser.error("unexpected database option");
    }
  }
}

/// Parses an `ALTER TABLE` statement.
fn parse_alter(parser: &mut Parser<'_>) -> IrResult<Vec<IrStmt>> {
  if !parser.eat_word("TABLE") {
    return Err(IrError::Unsupported("ALTER statement".into()));
  }
  let table = parser.object_name()?;
  let mut action_li = Vec::new();
  loop {
    let mut action = parse_alter_action(parser)?;
    action_li.append(&mut action);
    if !parser.eat_symbol(",") {
      break;
    }
  }
  Ok(vec![ddl(DdlAction::AlterTable { table, action_li })])
}

/// Parses one comma-separated `ALTER TABLE` action.
fn parse_alter_action(parser: &mut Parser<'_>) -> IrResult<Vec<AlterTableAction>> {
  if parser.at_word("ADD") {
    return parse_add_action(parser);
  }
  if parser.eat_word("MODIFY") {
    parser.eat_word("COLUMN");
    return parse_column_action(parser, None);
  }
  if parser.eat_word("CHANGE") {
    parser.eat_word("COLUMN");
    let from = parser.ident()?;
    return parse_column_action(parser, Some(from));
  }
  if parser.eat_word("DROP") {
    return parse_alter_drop(parser);
  }
  if parser.eat_word("RENAME") {
    if !parser.eat_word("TO") {
      parser.expect_word("AS")?;
    }
    let to = parser.object_name()?;
    return Ok(vec![AlterTableAction::RenameTable { to }]);
  }
  if parser.eat_word("ALTER") {
    parser.eat_word("COLUMN");
    return parse_alter_column(parser);
  }
  if parser.eat_word("CONVERT") {
    parser.expect_word("TO")?;
    parser.expect_word("CHARACTER")?;
    parser.expect_word("SET")?;
    let _ = parser.ident()?;
    if parser.eat_word("COLLATE") {
      let _ = parser.ident()?;
    }
    return Ok(Vec::new());
  }
  if parser.eat_word("ALGORITHM") || parser.eat_word("LOCK") || parser.eat_word("ENGINE") {
    parser.eat_symbol("=");
    let _ = parser.ident()?;
    return Ok(Vec::new());
  }
  if parser.eat_word("AUTO_INCREMENT") {
    parser.eat_symbol("=");
    let _ = parser.integer()?;
    return Ok(Vec::new());
  }
  if parser.eat_word("ORDER") {
    parser.expect_word("BY")?;
    let _ = parse_order_li(parser)?;
    return Ok(Vec::new());
  }
  if parser.eat_word("DISABLE") || parser.eat_word("ENABLE") {
    parser.expect_word("KEYS")?;
    return Ok(Vec::new());
  }
  if parser.eat_word("FORCE") {
    return Ok(Vec::new());
  }
  if parser.at_word("DEFAULT")
    || parser.at_word("CHARACTER")
    || parser.at_word("CHARSET")
    || parser.at_word("COLLATE")
  {
    parse_alter_table_option(parser)?;
    return Ok(Vec::new());
  }
  parser.error("unsupported ALTER TABLE action")
}

/// Parses a `[DEFAULT] CHARSET|CHARACTER SET|COLLATE` alter option.
fn parse_alter_table_option(parser: &mut Parser<'_>) -> IrResult<()> {
  parser.eat_word("DEFAULT");
  if parser.eat_word("CHARACTER") {
    parser.expect_word("SET")?;
  } else if parser.eat_word("CHARSET") || parser.eat_word("COLLATE") {
  } else {
    return parser.error("expected CHARACTER SET, CHARSET or COLLATE");
  }
  parser.eat_symbol("=");
  let _ = parser.ident()?;
  Ok(())
}

/// Parses `ALTER TABLE ... DROP ...`.
fn parse_alter_drop(parser: &mut Parser<'_>) -> IrResult<Vec<AlterTableAction>> {
  if parser.eat_word("INDEX") || parser.eat_word("KEY") {
    let name = parser.ident()?;
    return Ok(vec![AlterTableAction::DropConstraint {
      name,
      if_exists: false,
    }]);
  }
  if parser.eat_word("PRIMARY") {
    parser.expect_word("KEY")?;
    return Ok(vec![AlterTableAction::DropConstraint {
      name: Ident::new("PRIMARY"),
      if_exists: false,
    }]);
  }
  if parser.eat_word("FOREIGN") {
    parser.expect_word("KEY")?;
    let name = parser.ident()?;
    return Ok(vec![AlterTableAction::DropConstraint {
      name,
      if_exists: false,
    }]);
  }
  if parser.eat_word("CONSTRAINT") || parser.eat_word("CHECK") {
    let name = parser.ident()?;
    return Ok(vec![AlterTableAction::DropConstraint {
      name,
      if_exists: false,
    }]);
  }
  parser.eat_word("COLUMN");
  let if_exists = parse_if_exists(parser)?;
  let name = parser.ident()?;
  Ok(vec![AlterTableAction::DropColumn { name, if_exists }])
}

/// Parses `ALTER TABLE ... ALTER [COLUMN] col ...`.
fn parse_alter_column(parser: &mut Parser<'_>) -> IrResult<Vec<AlterTableAction>> {
  let name = parser.ident()?;
  if parser.eat_word("SET") {
    if parser.eat_word("DEFAULT") {
      let value = parse_expr(parser)?;
      return Ok(vec![AlterTableAction::SetDefault { name, value }]);
    }
    parser.expect_word("NOT")?;
    parser.expect_word("NULL")?;
    return Ok(vec![AlterTableAction::SetNotNull { name }]);
  }
  if parser.eat_word("DROP") {
    if parser.eat_word("DEFAULT") {
      return Ok(vec![AlterTableAction::DropDefault { name }]);
    }
    parser.expect_word("NOT")?;
    parser.expect_word("NULL")?;
    return Ok(vec![AlterTableAction::DropNotNull { name }]);
  }
  parser.error("unsupported ALTER COLUMN action")
}

/// Parses `TRUNCATE [TABLE] names`.
fn parse_truncate(parser: &mut Parser<'_>) -> IrResult<Vec<IrStmt>> {
  parser.eat_word("TABLE");
  let table_li = parse_name_li(parser)?;
  Ok(vec![ddl(DdlAction::Truncate {
    table_li,
    restart_identity: false,
  })])
}

/// Parses `RENAME TABLE old TO new [, ...]`.
fn parse_rename(parser: &mut Parser<'_>) -> IrResult<Vec<IrStmt>> {
  parser.expect_word("TABLE")?;
  let mut stmt_li = Vec::new();
  loop {
    let from = parser.object_name()?;
    parser.expect_word("TO")?;
    let to = parser.object_name()?;
    stmt_li.push(ddl(DdlAction::AlterTable {
      table: from,
      action_li: vec![AlterTableAction::RenameTable { to }],
    }));
    if !parser.eat_symbol(",") {
      break;
    }
  }
  Ok(stmt_li)
}

/// Parses a `DROP` statement.
fn parse_drop(parser: &mut Parser<'_>) -> IrResult<Vec<IrStmt>> {
  parser.eat_word("TEMPORARY");
  if parser.eat_word("TABLE") {
    let if_exists = parse_if_exists(parser)?;
    let table_li = parse_name_li(parser)?;
    let cascade = parse_cascade(parser);
    return Ok(vec![ddl(DdlAction::DropTable {
      table_li,
      if_exists,
      cascade,
    })]);
  }
  if parser.eat_word("VIEW") {
    let if_exists = parse_if_exists(parser)?;
    let view_li = parse_name_li(parser)?;
    let cascade = parse_cascade(parser);
    return Ok(vec![ddl(DdlAction::DropView {
      view_li,
      if_exists,
      cascade,
    })]);
  }
  if parser.eat_word("INDEX") {
    let if_exists = parse_if_exists(parser)?;
    let name = parser.object_name()?;
    parser.expect_word("ON")?;
    let _ = parser.object_name()?;
    let cascade = parse_cascade(parser);
    return Ok(vec![ddl(DdlAction::DropIndex {
      index_li: vec![name],
      if_exists,
      cascade,
    })]);
  }
  if parser.eat_word("DATABASE") || parser.eat_word("SCHEMA") {
    let if_exists = parse_if_exists(parser)?;
    let name = parser.object_name()?;
    let cascade = parse_cascade(parser);
    return Ok(vec![ddl(DdlAction::DropSchema {
      name,
      if_exists,
      cascade,
    })]);
  }
  if parser.eat_word("SEQUENCE") {
    let if_exists = parse_if_exists(parser)?;
    let sequence_li = parse_name_li(parser)?;
    let cascade = parse_cascade(parser);
    return Ok(vec![ddl(DdlAction::DropSequence {
      sequence_li,
      if_exists,
      cascade,
    })]);
  }
  Err(IrError::Unsupported("DROP statement".into()))
}

/// Parses `IF [NOT] EXISTS`.
fn parse_if_not_exists(parser: &mut Parser<'_>) -> IrResult<bool> {
  if !parser.eat_word("IF") {
    return Ok(false);
  }
  parser.expect_word("NOT")?;
  parser.expect_word("EXISTS")?;
  Ok(true)
}

/// Parses `IF EXISTS`.
fn parse_if_exists(parser: &mut Parser<'_>) -> IrResult<bool> {
  if !parser.eat_word("IF") {
    return Ok(false);
  }
  parser.expect_word("EXISTS")?;
  Ok(true)
}

/// Parses an optional `CASCADE` or `RESTRICT` suffix.
fn parse_cascade(parser: &mut Parser<'_>) -> bool {
  if parser.eat_word("CASCADE") {
    return true;
  }
  parser.eat_word("RESTRICT");
  false
}

/// Parses a comma-separated object-name list.
fn parse_name_li(parser: &mut Parser<'_>) -> IrResult<Vec<ObjectName>> {
  let mut name_li = vec![parser.object_name()?];
  while parser.eat_symbol(",") {
    name_li.push(parser.object_name()?);
  }
  Ok(name_li)
}

/// Parses a parenthesised identifier list.
fn parse_ident_li(parser: &mut Parser<'_>) -> IrResult<Vec<Ident>> {
  parser.expect_symbol("(")?;
  let mut ident_li = vec![parser.ident()?];
  while parser.eat_symbol(",") {
    ident_li.push(parser.ident()?);
  }
  parser.expect_symbol(")")?;
  Ok(ident_li)
}

/// Parses an optional `USING method` clause.
fn parse_using_method(parser: &mut Parser<'_>) -> Option<&'static str> {
  if !parser.eat_word("USING") {
    return None;
  }
  let token = parser.peek();
  if token.kind != TokenKind::Word {
    return None;
  }
  parser.advance();
  if token.text.eq_ignore_ascii_case("HASH") {
    Some("hash")
  } else {
    Some("btree")
  }
}

/// Wraps one DDL action into a statement.
fn ddl(action: DdlAction) -> IrStmt {
  IrStmt::Ddl(Box::new(DdlStmt { action }))
}
