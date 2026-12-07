//! `CREATE TABLE` parsing: columns, constraints and inline indexes.

use anydb_sql_ir::{
  AlterTableAction, ColumnDef, ConstraintKind, DdlAction, DdlStmt, Ident, IndexColumn, IndexDef,
  IrExpr, IrStmt, NullOrder, ReferentialAction, Result as IrResult, SortDir, TableConstraint,
  TableDef,
};

use crate::{expr::parse_expr, lexer::TokenKind, sql_type::parse_type, stmt::Parser};

/// One inline index collected while scanning a table definition.
struct IndexAux {
  /// Optional index name.
  name: Option<Ident>,
  /// Indexed expressions.
  column_li: Vec<IndexColumn>,
  /// Whether the index is unique.
  unique: bool,
  /// Access method recorded for full-text and spatial indexes.
  method: Option<&'static str>,
}

/// Parses a table definition after `CREATE [TEMPORARY] TABLE [IF NOT EXISTS]`.
pub(crate) fn parse_create_table(
  parser: &mut Parser<'_>,
  temporary: bool,
  if_not_exists: bool,
) -> IrResult<Vec<IrStmt>> {
  let table = parser.object_name()?;
  parser.expect_symbol("(")?;
  let mut column_li = Vec::new();
  let mut constraint_li = Vec::new();
  let mut index_li = Vec::new();
  loop {
    if parser.at_symbol(")") {
      break;
    }
    if parser.at_eof() {
      return parser.error("unterminated table definition");
    }
    if parser.at_word("CONSTRAINT")
      || parser.at_word("PRIMARY")
      || parser.at_word("UNIQUE")
      || parser.at_word("FOREIGN")
      || parser.at_word("CHECK")
      || parser.at_word("KEY")
      || parser.at_word("INDEX")
      || parser.at_word("FULLTEXT")
      || parser.at_word("SPATIAL")
    {
      parse_table_constraint(parser, &mut constraint_li, &mut index_li)?;
    } else {
      let (column, column_constraint_li, column_index_li) = parse_column(parser)?;
      column_li.push(column);
      constraint_li.extend(column_constraint_li);
      index_li.extend(column_index_li);
    }
    if !parser.eat_symbol(",") {
      break;
    }
  }
  parser.expect_symbol(")")?;
  parse_table_option_li(parser)?;
  let mut stmt_li = vec![IrStmt::Ddl(Box::new(DdlStmt {
    action: DdlAction::CreateTable {
      table: table.clone(),
      def: Box::new(TableDef {
        column_li,
        constraint_li,
        temporary,
      }),
      if_not_exists,
    },
  }))];
  for index in index_li {
    stmt_li.push(IrStmt::Ddl(Box::new(DdlStmt {
      action: DdlAction::CreateIndex {
        def: Box::new(IndexDef {
          name: index.name,
          table: table.clone(),
          column_li: index.column_li,
          unique: index.unique,
          method: index.method.map(Into::into),
        }),
        if_not_exists: false,
      },
    })));
  }
  Ok(stmt_li)
}

/// Parses the table option list following a `CREATE TABLE` definition.
fn parse_table_option_li(parser: &mut Parser<'_>) -> IrResult<()> {
  loop {
    if parser.at_eof() {
      return Ok(());
    }
    if parser.at_word("PARTITION") {
      parse_partition_clause(parser)?;
      continue;
    }
    if parser.at_word("SELECT") || parser.eat_word("AS") {
      let _ = parser.parse_query()?;
      continue;
    }
    if parser.eat_word("DEFAULT") {
      if parser.at_eof() {
        return parser.error("expected table option after DEFAULT");
      }
      continue;
    }
    if parser.eat_word("ENGINE")
      || parser.eat_word("ROW_FORMAT")
      || parser.eat_word("CHARSET")
      || parser.eat_word("COLLATE")
    {
      parser.eat_symbol("=");
      let _ = parser.ident()?;
    } else if parser.eat_word("CHARACTER") {
      parser.expect_word("SET")?;
      parser.eat_symbol("=");
      let _ = parser.ident()?;
    } else if parser.eat_word("COMMENT") {
      parser.eat_symbol("=");
      let _ = parser.string()?;
    } else if parser.eat_word("AUTO_INCREMENT") || parser.eat_word("KEY_BLOCK_SIZE") {
      parser.eat_symbol("=");
      let _ = parser.integer()?;
    } else if parser.eat_word("COMPRESSION") {
      parser.eat_symbol("=");
      parse_table_option_value(parser)?;
    } else {
      return parser.error("unexpected table option");
    }
  }
}

/// Parses a scalar table option value that may be a string or a word.
fn parse_table_option_value(parser: &mut Parser<'_>) -> IrResult<()> {
  if parser.peek().kind == TokenKind::Str {
    let _ = parser.string()?;
  } else {
    let _ = parser.ident()?;
  }
  Ok(())
}

/// Parses a terminal `PARTITION BY ...` clause that the IR does not model.
fn parse_partition_clause(parser: &mut Parser<'_>) -> IrResult<()> {
  parser.expect_word("PARTITION")?;
  parser.expect_word("BY")?;
  while !parser.at_eof() {
    parser.advance();
  }
  Ok(())
}

/// Parses one `ALTER TABLE ... ADD` action.
pub(crate) fn parse_add_action(parser: &mut Parser<'_>) -> IrResult<Vec<AlterTableAction>> {
  parser.expect_word("ADD")?;
  parser.eat_word("COLUMN");
  if parser.eat_word("IF") {
    parser.expect_word("NOT")?;
    parser.expect_word("EXISTS")?;
  }
  if parser.at_word("CONSTRAINT")
    || parser.at_word("PRIMARY")
    || parser.at_word("UNIQUE")
    || parser.at_word("FOREIGN")
    || parser.at_word("CHECK")
  {
    let mut constraint_li = Vec::new();
    let mut index_li = Vec::new();
    parse_table_constraint(parser, &mut constraint_li, &mut index_li)?;
    if !index_li.is_empty() {
      return parser.error("ALTER TABLE ADD INDEX is not modelled");
    }
    return Ok(
      constraint_li
        .into_iter()
        .map(AlterTableAction::AddConstraint)
        .collect(),
    );
  }
  if parser.at_word("KEY")
    || parser.at_word("INDEX")
    || parser.at_word("FULLTEXT")
    || parser.at_word("SPATIAL")
  {
    return parser.error("ALTER TABLE ADD INDEX is not modelled");
  }
  let (def, constraint_li, index_li) = parse_column(parser)?;
  if !index_li.is_empty() {
    return parser.error("ALTER TABLE ADD INDEX is not modelled");
  }
  let mut action_li = vec![AlterTableAction::AddColumn(Box::new(def))];
  action_li.extend(
    constraint_li
      .into_iter()
      .map(AlterTableAction::AddConstraint),
  );
  Ok(action_li)
}

/// Parses `MODIFY` or `CHANGE` after its leading keyword.
pub(crate) fn parse_column_action(
  parser: &mut Parser<'_>,
  rename_from: Option<Ident>,
) -> IrResult<Vec<AlterTableAction>> {
  let (def, constraint_li, index_li) = parse_column(parser)?;
  if !index_li.is_empty() {
    return parser.error("ALTER TABLE column index is not modelled");
  }
  let mut action_li = Vec::new();
  if let Some(from) = rename_from {
    action_li.push(AlterTableAction::RenameColumn {
      from,
      to: def.name.clone(),
    });
  }
  action_li.push(AlterTableAction::AlterColumnType {
    name: def.name.clone(),
    type_name: def.type_name,
  });
  if def.nullable {
    action_li.push(AlterTableAction::DropNotNull {
      name: def.name.clone(),
    });
  } else {
    action_li.push(AlterTableAction::SetNotNull {
      name: def.name.clone(),
    });
  }
  if let Some(value) = def.default {
    action_li.push(AlterTableAction::SetDefault {
      name: def.name,
      value,
    });
  }
  action_li.extend(
    constraint_li
      .into_iter()
      .map(AlterTableAction::AddConstraint),
  );
  Ok(action_li)
}

/// Column definition together with the constraints and indexes it declares.
type ColumnOut = (ColumnDef, Vec<TableConstraint>, Vec<IndexAux>);

/// Parses one column definition and its column-level constraints.
fn parse_column(parser: &mut Parser<'_>) -> IrResult<ColumnOut> {
  let name = parser.ident()?;
  let type_name = parse_type(parser)?;
  let mut def = ColumnDef {
    name: name.clone(),
    type_name,
    nullable: true,
    default: None,
    comment: None,
  };
  let mut constraint_li = Vec::new();
  loop {
    if parser.at_symbol(",") || parser.at_symbol(")") || parser.at_eof() {
      break;
    }
    if parser.eat_word("NOT") {
      parser.expect_word("NULL")?;
      def.nullable = false;
    } else if parser.eat_word("NULL") {
      def.nullable = true;
    } else if parser.eat_word("DEFAULT") {
      def.default = Some(parse_expr(parser)?);
    } else if parser.eat_word("AUTO_INCREMENT") {
    } else if parser.eat_word("PRIMARY") {
      parser.expect_word("KEY")?;
      def.nullable = false;
      constraint_li.push(TableConstraint {
        name: None,
        kind: ConstraintKind::PrimaryKey(vec![name.clone()]),
      });
    } else if parser.eat_word("UNIQUE") {
      parser.eat_word("KEY");
      parser.eat_word("INDEX");
      constraint_li.push(TableConstraint {
        name: None,
        kind: ConstraintKind::Unique(vec![name.clone()]),
      });
    } else if parser.eat_word("KEY") {
      def.nullable = false;
      constraint_li.push(TableConstraint {
        name: None,
        kind: ConstraintKind::PrimaryKey(vec![name.clone()]),
      });
    } else if parser.eat_word("COMMENT") {
      def.comment = Some(parser.string()?.into());
    } else if parser.eat_word("FIRST") {
    } else if parser.eat_word("AFTER") {
      let _ = parser.ident()?;
    } else if parser.eat_word("ON") {
      parser.expect_word("UPDATE")?;
      parse_expr(parser)?;
    } else if parser.eat_word("GENERATED") {
      parser.eat_word("ALWAYS");
      parser.expect_word("AS")?;
      parser.expect_symbol("(")?;
      parse_expr(parser)?;
      parser.expect_symbol(")")?;
      parser.eat_word("VIRTUAL");
      parser.eat_word("STORED");
      parser.eat_word("PERSISTENT");
    } else if parser.eat_word("AS") {
      parser.expect_symbol("(")?;
      parse_expr(parser)?;
      parser.expect_symbol(")")?;
      parser.eat_word("VIRTUAL");
      parser.eat_word("STORED");
      parser.eat_word("PERSISTENT");
    } else if parser.eat_word("CHECK") {
      parser.expect_symbol("(")?;
      let expr = parse_expr(parser)?;
      parser.expect_symbol(")")?;
      parser.eat_word("NOT");
      parser.eat_word("ENFORCED");
      constraint_li.push(TableConstraint {
        name: None,
        kind: ConstraintKind::Check(expr),
      });
    } else if parser.eat_word("REFERENCES") {
      constraint_li.push(parse_reference(parser, vec![name.clone()])?);
    } else if parser.eat_word("COLLATE") {
      let _ = parser.ident()?;
    } else if parser.eat_word("CHARACTER") {
      parser.expect_word("SET")?;
      let _ = parser.ident()?;
    } else if parser.eat_word("CHARSET") {
      let _ = parser.ident()?;
    } else if parser.eat_word("SRID") {
      let _ = parser.integer()?;
    } else if parser.eat_word("COLUMN_FORMAT") || parser.eat_word("STORAGE") {
      let _ = parser.ident()?;
    } else if parser.eat_word("INVISIBLE")
      || parser.eat_word("VISIBLE")
      || parser.eat_word("VIRTUAL")
      || parser.eat_word("STORED")
      || parser.eat_word("PERSISTENT")
    {
    } else {
      return parser.error("unexpected column attribute");
    }
  }
  Ok((def, constraint_li, Vec::new()))
}

/// Parses one table-level constraint or inline index.
fn parse_table_constraint(
  parser: &mut Parser<'_>,
  constraint_li: &mut Vec<TableConstraint>,
  index_li: &mut Vec<IndexAux>,
) -> IrResult<()> {
  let mut name = None;
  if parser.eat_word("CONSTRAINT")
    && !parser.at_word("PRIMARY")
    && !parser.at_word("UNIQUE")
    && !parser.at_word("FOREIGN")
    && !parser.at_word("CHECK")
  {
    name = Some(parser.ident()?);
  }
  if parser.eat_word("PRIMARY") {
    parser.expect_word("KEY")?;
    let _ = parse_index_method(parser)?;
    let column_li = parse_ident_li(parser)?;
    let _ = parse_index_option_li(parser)?;
    constraint_li.push(TableConstraint {
      name,
      kind: ConstraintKind::PrimaryKey(column_li),
    });
    return Ok(());
  }
  if parser.eat_word("UNIQUE") {
    parser.eat_word("KEY");
    parser.eat_word("INDEX");
    let index_name = parse_optional_index_name(parser)?;
    let mut method = parse_index_method(parser)?;
    let column_li = parse_index_column_li(parser)?;
    method = method.or(parse_index_option_li(parser)?);
    if name.is_none() && index_name.is_some() {
      index_li.push(IndexAux {
        name: index_name,
        column_li,
        unique: true,
        method,
      });
    } else {
      constraint_li.push(TableConstraint {
        name,
        kind: ConstraintKind::Unique(column_to_ident_li(&column_li)),
      });
    }
    return Ok(());
  }
  if parser.eat_word("FOREIGN") {
    parser.expect_word("KEY")?;
    let _ = parse_optional_index_name(parser)?;
    let column_li = parse_ident_li(parser)?;
    let mut foreign = parse_reference(parser, column_li)?;
    foreign.name = name;
    constraint_li.push(foreign);
    return Ok(());
  }
  if parser.eat_word("CHECK") {
    parser.expect_symbol("(")?;
    let expr = parse_expr(parser)?;
    parser.expect_symbol(")")?;
    parser.eat_word("NOT");
    parser.eat_word("ENFORCED");
    constraint_li.push(TableConstraint {
      name,
      kind: ConstraintKind::Check(expr),
    });
    return Ok(());
  }
  let method = if parser.eat_word("FULLTEXT") {
    parser.eat_word("KEY");
    parser.eat_word("INDEX");
    Some("fulltext")
  } else if parser.eat_word("SPATIAL") {
    parser.eat_word("KEY");
    parser.eat_word("INDEX");
    Some("spatial")
  } else if parser.eat_word("KEY") || parser.eat_word("INDEX") {
    None
  } else {
    return parser.error("expected table constraint");
  };
  let index_name = parse_optional_index_name(parser)?;
  let mut method = method.or(parse_index_method(parser)?);
  let column_li = parse_index_column_li(parser)?;
  method = method.or(parse_index_option_li(parser)?);
  index_li.push(IndexAux {
    name: index_name,
    column_li,
    unique: false,
    method,
  });
  Ok(())
}

/// Parses `REFERENCES table [(columns)] [ON DELETE|UPDATE action]`.
fn parse_reference(parser: &mut Parser<'_>, column_li: Vec<Ident>) -> IrResult<TableConstraint> {
  let table = parser.object_name()?;
  let ref_column_li = if parser.at_symbol("(") {
    parse_ident_li(parser)?
  } else {
    Vec::new()
  };
  let mut on_delete = None;
  let mut on_update = None;
  while parser.eat_word("ON") {
    if parser.eat_word("DELETE") {
      on_delete = Some(parse_referential_action(parser)?);
    } else if parser.eat_word("UPDATE") {
      on_update = Some(parse_referential_action(parser)?);
    } else {
      return parser.error("expected DELETE or UPDATE");
    }
  }
  Ok(TableConstraint {
    name: None,
    kind: ConstraintKind::ForeignKey {
      column_li,
      table,
      ref_column_li,
      on_delete,
      on_update,
    },
  })
}

/// Parses one referential action.
fn parse_referential_action(parser: &mut Parser<'_>) -> IrResult<ReferentialAction> {
  if parser.eat_word("CASCADE") {
    return Ok(ReferentialAction::Cascade);
  }
  if parser.eat_word("RESTRICT") {
    return Ok(ReferentialAction::Restrict);
  }
  if parser.eat_word("SET") {
    if parser.eat_word("NULL") {
      return Ok(ReferentialAction::SetNull);
    }
    parser.expect_word("DEFAULT")?;
    return Ok(ReferentialAction::SetDefault);
  }
  if parser.eat_word("NO") {
    parser.expect_word("ACTION")?;
    return Ok(ReferentialAction::NoAction);
  }
  parser.error("expected referential action")
}

/// Parses a parenthesised identifier list.
fn parse_ident_li(parser: &mut Parser<'_>) -> IrResult<Vec<Ident>> {
  parser.expect_symbol("(")?;
  if parser.at_symbol(")") {
    parser.advance();
    return Ok(Vec::new());
  }
  let mut ident_li = vec![parser.ident()?];
  while parser.eat_symbol(",") {
    ident_li.push(parser.ident()?);
  }
  parser.expect_symbol(")")?;
  Ok(ident_li)
}

/// Parses a parenthesised index column list with optional sort direction.
pub(crate) fn parse_index_column_li(parser: &mut Parser<'_>) -> IrResult<Vec<IndexColumn>> {
  parser.expect_symbol("(")?;
  if parser.at_symbol(")") {
    parser.advance();
    return Ok(Vec::new());
  }
  let mut column_li = Vec::new();
  loop {
    let expr = parse_expr(parser)?;
    let direction = if parser.eat_word("ASC") {
      SortDir::Asc
    } else if parser.eat_word("DESC") {
      SortDir::Desc
    } else {
      SortDir::Default
    };
    column_li.push(IndexColumn {
      expr,
      direction,
      null_order: NullOrder::Default,
    });
    if !parser.eat_symbol(",") {
      break;
    }
  }
  parser.expect_symbol(")")?;
  Ok(column_li)
}

/// Parses an optional `USING method` clause.
fn parse_index_method(parser: &mut Parser<'_>) -> IrResult<Option<&'static str>> {
  if !parser.eat_word("USING") {
    return Ok(None);
  }
  Ok(Some(parse_using_kind(parser)?))
}

/// Parses `BTREE` or `HASH` after `USING`.
fn parse_using_kind(parser: &mut Parser<'_>) -> IrResult<&'static str> {
  let token = parser.peek();
  if token.kind != TokenKind::Word {
    return parser.error("expected BTREE or HASH");
  }
  let method = if token.text.eq_ignore_ascii_case("HASH") {
    "hash"
  } else if token.text.eq_ignore_ascii_case("BTREE") {
    "btree"
  } else {
    return parser.error("expected BTREE or HASH");
  };
  parser.advance();
  Ok(method)
}

/// Parses trailing key options and returns the access method they declare.
fn parse_index_option_li(parser: &mut Parser<'_>) -> IrResult<Option<&'static str>> {
  let mut method = None;
  loop {
    if parser.eat_word("USING") {
      method = Some(parse_using_kind(parser)?);
    } else if parser.eat_word("COMMENT") {
      let _ = parser.string()?;
    } else if parser.eat_word("KEY_BLOCK_SIZE") {
      parser.eat_symbol("=");
      let _ = parser.integer()?;
    } else if parser.eat_word("WITH") {
      parser.expect_word("PARSER")?;
      let _ = parser.ident()?;
    } else if parser.eat_word("VISIBLE") || parser.eat_word("INVISIBLE") {
    } else {
      break;
    }
  }
  Ok(method)
}

/// Parses an optional index name before a column list.
fn parse_optional_index_name(parser: &mut Parser<'_>) -> IrResult<Option<Ident>> {
  if parser.at_symbol("(") || parser.at_word("USING") {
    return Ok(None);
  }
  Ok(Some(parser.ident()?))
}

/// Extracts identifier text from index expressions for a unique constraint.
fn column_to_ident_li(column_li: &[IndexColumn]) -> Vec<Ident> {
  column_li.iter().filter_map(column_ident).collect()
}

/// Extracts a plain column identifier from an index expression.
fn column_ident(column: &IndexColumn) -> Option<Ident> {
  match &column.expr {
    IrExpr::Column { name, .. } => Some(name.clone()),
    _ => None,
  }
}
