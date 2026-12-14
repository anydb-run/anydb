//! MariaDB DML lowering: `INSERT`, `REPLACE`, `UPDATE` and `DELETE`.

use anydb_sql_ir::{
  Assignment, ConflictAction, ConflictClause, ConflictTarget, DeleteStmt, Error as IrError,
  FromItem, Ident, InsertSource, InsertStmt, IrExpr, IrStmt, ObjectName, Result as IrResult,
  SelectItem, UpdateStmt,
};

use crate::{
  expr::{parse_expr, parse_expr_li, parse_order_li},
  from::parse_from_li,
  stmt::Parser,
};

/// Parses `INSERT` or `REPLACE` and returns the emitted statements.
pub(crate) fn parse_insert(parser: &mut Parser<'_>) -> IrResult<Vec<IrStmt>> {
  let replace = parser.eat_word("REPLACE");
  if !replace {
    parser.expect_word("INSERT")?;
  }
  parser.eat_word("LOW_PRIORITY");
  parser.eat_word("DELAYED");
  parser.eat_word("HIGH_PRIORITY");
  let ignore = parser.eat_word("IGNORE");
  parser.eat_word("INTO");
  let table = parser.object_name()?;
  let mut column_li = if parser.at_symbol("(") {
    parse_ident_li(parser)?
  } else {
    Vec::new()
  };
  let source = parse_insert_source(parser, &mut column_li)?;
  let mut on_conflict = if parser.eat_word("ON") {
    parser.expect_word("DUPLICATE")?;
    parser.expect_word("KEY")?;
    parser.expect_word("UPDATE")?;
    let set_li = parse_assignment_li(parser)?;
    Some(ConflictClause {
      target: ConflictTarget::Any,
      action: ConflictAction::DoUpdate {
        set_li,
        where_clause: None,
      },
    })
  } else if ignore {
    Some(ConflictClause {
      target: ConflictTarget::Any,
      action: ConflictAction::DoNothing,
    })
  } else {
    None
  };
  if replace && on_conflict.is_none() {
    on_conflict = replace_conflict(&column_li, &source);
  }
  let returning_li = parse_returning_li(parser)?;
  Ok(vec![IrStmt::Insert(Box::new(InsertStmt {
    with: None,
    table,
    alias: None,
    column_li,
    source,
    on_conflict,
    returning_li,
    returning_into_li: Vec::new(),
  }))])
}

/// Parses the row source of an `INSERT`.
fn parse_insert_source(
  parser: &mut Parser<'_>,
  column_li: &mut Vec<Ident>,
) -> IrResult<InsertSource> {
  if parser.eat_word("VALUES") || parser.eat_word("VALUE") {
    return Ok(InsertSource::RowList(parse_row_li(parser)?));
  }
  if parser.eat_word("SET") {
    let assignment_li = parse_assignment_li(parser)?;
    let mut value_li = Vec::with_capacity(assignment_li.len());
    for assignment in assignment_li {
      column_li.push(assignment.target);
      value_li.push(assignment.value);
    }
    return Ok(InsertSource::RowList(vec![value_li]));
  }
  if parser.at_word("SELECT") || parser.at_word("WITH") {
    return Ok(InsertSource::Query(Box::new(parser.parse_query()?)));
  }
  if parser.at_symbol("(") {
    parser.advance();
    let query = parser.parse_query()?;
    parser.expect_symbol(")")?;
    return Ok(InsertSource::Query(Box::new(query)));
  }
  parser.error("expected VALUES, SET or SELECT")
}

/// Parses a `VALUES (...), (...)` row list.
fn parse_row_li(parser: &mut Parser<'_>) -> IrResult<Vec<Vec<IrExpr>>> {
  let mut row_li = Vec::new();
  loop {
    parser.expect_symbol("(")?;
    let row = if parser.at_symbol(")") {
      Vec::new()
    } else {
      parse_expr_li(parser)?
    };
    parser.expect_symbol(")")?;
    row_li.push(row);
    if !parser.eat_symbol(",") {
      break;
    }
  }
  Ok(row_li)
}

/// Builds a replace-style conflict action from the first inserted row.
///
/// The shared IR has no `REPLACE` node, so the replace is modelled as an
/// upsert that assigns every inserted column to its incoming value.
fn replace_conflict(column_li: &[Ident], source: &InsertSource) -> Option<ConflictClause> {
  let InsertSource::RowList(row_li) = source else {
    return None;
  };
  let row = row_li.first()?;
  let mut set_li = Vec::new();
  for (column, value) in column_li.iter().zip(row.iter()) {
    set_li.push(Assignment {
      target: column.clone(),
      value: value.clone(),
    });
  }
  Some(ConflictClause {
    target: ConflictTarget::Any,
    action: ConflictAction::DoUpdate {
      set_li,
      where_clause: None,
    },
  })
}

/// Parses `UPDATE` including its multi-table form.
pub(crate) fn parse_update(parser: &mut Parser<'_>) -> IrResult<UpdateStmt> {
  parser.expect_word("UPDATE")?;
  parser.eat_word("LOW_PRIORITY");
  parser.eat_word("IGNORE");
  let from_li = parse_from_li(parser)?;
  let (table, alias, from_li) = split_target(from_li)?;
  parser.expect_word("SET")?;
  let set_li = parse_assignment_li(parser)?;
  let where_clause = if parser.eat_word("WHERE") {
    Some(Box::new(parse_expr(parser)?))
  } else {
    None
  };
  parse_update_tail(parser)?;
  Ok(UpdateStmt {
    with: None,
    table,
    alias,
    set_li,
    from_li,
    where_clause,
    returning_li: Vec::new(),
    returning_into_li: Vec::new(),
  })
}

/// Parses and discards `ORDER BY` and `LIMIT` on `UPDATE`.
fn parse_update_tail(parser: &mut Parser<'_>) -> IrResult<()> {
  if parser.eat_word("ORDER") {
    parser.expect_word("BY")?;
    let _ = parse_order_li(parser)?;
  }
  if parser.eat_word("LIMIT") {
    let _ = parse_expr(parser)?;
    if parser.eat_symbol(",") {
      let _ = parse_expr(parser)?;
    }
  }
  Ok(())
}

/// Parses `DELETE` including its multi-table forms.
pub(crate) fn parse_delete(parser: &mut Parser<'_>) -> IrResult<DeleteStmt> {
  parser.expect_word("DELETE")?;
  parser.eat_word("LOW_PRIORITY");
  parser.eat_word("QUICK");
  parser.eat_word("IGNORE");
  let (table, alias, using_li) = if parser.eat_word("FROM") {
    let from_li = parse_from_li(parser)?;
    if parser.eat_word("USING") {
      let using_li = parse_from_li(parser)?;
      let (table, alias, _) = split_target(from_li)?;
      (table, alias, using_li)
    } else {
      split_target(from_li)?
    }
  } else {
    let target_li = parse_name_li(parser)?;
    parser.expect_word("FROM")?;
    let from_li = parse_from_li(parser)?;
    let table = take_first(&target_li)?;
    let alias = find_alias(&from_li, &table);
    let using_li = if target_li.len() == 1 {
      dedup_single(from_li, &table)
    } else {
      from_li
    };
    (table, alias, using_li)
  };
  let where_clause = if parser.eat_word("WHERE") {
    Some(Box::new(parse_expr(parser)?))
  } else {
    None
  };
  let returning_li = parse_returning_li(parser)?;
  parse_update_tail(parser)?;
  Ok(DeleteStmt {
    with: None,
    table,
    alias,
    using_li,
    where_clause,
    returning_li,
    returning_into_li: Vec::new(),
  })
}

/// Target table, alias and remaining table references.
type Target = (ObjectName, Option<Ident>, Vec<FromItem>);

/// Splits the first table factor from the rest of a table-reference list.
fn split_target(from_li: Vec<FromItem>) -> IrResult<Target> {
  let mut iter = from_li.into_iter();
  let Some(first) = iter.next() else {
    return Err(IrError::Unsupported("empty table reference".into()));
  };
  let rest = iter.collect::<Vec<_>>();
  match first {
    FromItem::Table { name, alias } => Ok((name, alias, rest)),
    other => {
      let Some((name, alias)) = leftmost_table(&other) else {
        return Err(IrError::Unsupported(
          "table reference without base table".into(),
        ));
      };
      let mut kept = vec![other];
      kept.extend(rest);
      Ok((name, alias, kept))
    }
  }
}

/// Removes a leading table factor that matches the delete target.
fn dedup_single(from_li: Vec<FromItem>, table: &ObjectName) -> Vec<FromItem> {
  let mut iter = from_li.into_iter();
  match iter.next() {
    Some(FromItem::Table { name, .. }) if &name == table => iter.collect(),
    Some(other) => {
      let mut kept = vec![other];
      kept.extend(iter);
      kept
    }
    None => Vec::new(),
  }
}

/// Returns the leftmost base table of a join tree.
fn leftmost_table(item: &FromItem) -> Option<(ObjectName, Option<Ident>)> {
  match item {
    FromItem::Table { name, alias } => Some((name.clone(), alias.clone())),
    FromItem::Join { left, .. } => leftmost_table(left),
    _ => None,
  }
}

/// Finds the alias of a table inside a `FROM` list.
fn find_alias(from_li: &[FromItem], table: &ObjectName) -> Option<Ident> {
  from_li.iter().find_map(|item| match item {
    FromItem::Table { name, alias } if name == table => alias.clone(),
    _ => None,
  })
}

/// Takes the first name or reports an empty target list.
fn take_first(name_li: &[ObjectName]) -> IrResult<ObjectName> {
  match name_li.first() {
    Some(name) => Ok(name.clone()),
    None => Err(IrError::Unsupported("empty table reference".into())),
  }
}

/// Parses `target = value` assignments.
fn parse_assignment_li(parser: &mut Parser<'_>) -> IrResult<Vec<Assignment>> {
  let mut assignment_li = Vec::new();
  loop {
    let mut target = parser.ident()?;
    while parser.eat_symbol(".") {
      target = parser.ident()?;
    }
    parser.expect_symbol("=")?;
    let value = parse_expr(parser)?;
    assignment_li.push(Assignment { target, value });
    if !parser.eat_symbol(",") {
      break;
    }
  }
  Ok(assignment_li)
}

/// Parses a comma-separated identifier list.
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

/// Parses a comma-separated object-name list.
fn parse_name_li(parser: &mut Parser<'_>) -> IrResult<Vec<ObjectName>> {
  let mut name_li = vec![parser.object_name()?];
  while parser.eat_symbol(",") {
    name_li.push(parser.object_name()?);
  }
  Ok(name_li)
}

/// Parses an optional `RETURNING` item list.
fn parse_returning_li(parser: &mut Parser<'_>) -> IrResult<Vec<SelectItem>> {
  if !parser.eat_word("RETURNING") {
    return Ok(Vec::new());
  }
  let mut item_li = Vec::new();
  loop {
    let expr = parse_expr(parser)?;
    let alias = if parser.eat_word("AS") {
      Some(parser.ident()?)
    } else {
      None
    };
    item_li.push(SelectItem { expr, alias });
    if !parser.eat_symbol(",") {
      break;
    }
  }
  Ok(item_li)
}
