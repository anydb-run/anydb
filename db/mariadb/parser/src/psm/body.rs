//! Statement-level parsing of a stored-program body.

use anydb_sql_ir::{
  Ident, IrStmt, PsmBlock, PsmBranch, PsmCondition, PsmDecl, PsmDiagField, PsmHandlerKind, PsmStmt,
  QueryStmt, Result as IrResult, SelectCore, SelectItem, SetExpr,
};

use crate::{
  dml,
  expr::{parse_expr, parse_expr_li},
  from::parse_from_li,
  lexer::TokenKind,
  sql_type::parse_type,
  stmt::Parser,
};

pub(super) fn parse_block(parser: &mut Parser<'_>, label: Option<Ident>) -> IrResult<PsmBlock> {
  parse_block_with(parser, label, true)
}

/// Parses a block; the top-level routine block ends at the delimiter instead
/// of a semicolon.
pub(super) fn parse_block_top(parser: &mut Parser<'_>) -> IrResult<PsmBlock> {
  parse_block_with(parser, None, false)
}

fn parse_block_with(
  parser: &mut Parser<'_>,
  label: Option<Ident>,
  require_semi: bool,
) -> IrResult<PsmBlock> {
  parser.expect_word("BEGIN")?;
  let mut decl_li = Vec::new();
  while parser.at_word("DECLARE") {
    parse_decl(parser, &mut decl_li)?;
  }
  let mut stmt_li = Vec::new();
  while !parser.at_word("END") && !parser.at_eof() {
    parse_stmt(parser, &mut stmt_li)?;
  }
  parser.expect_word("END")?;
  if let Some(label) = &label {
    parser.eat_word(label.as_str());
  }
  if require_semi {
    parser.expect_symbol(";")?;
  } else {
    parser.eat_symbol(";");
  }
  Ok(PsmBlock {
    label,
    decl_li,
    stmt_li,
  })
}

pub(super) fn parse_decl(parser: &mut Parser<'_>, decl_li: &mut Vec<PsmDecl>) -> IrResult<()> {
  parser.expect_word("DECLARE")?;
  if parser.at_word("CONTINUE") || parser.at_word("EXIT") {
    let kind = if parser.eat_word("CONTINUE") {
      PsmHandlerKind::Continue
    } else {
      parser.expect_word("EXIT")?;
      PsmHandlerKind::Exit
    };
    parser.expect_word("HANDLER")?;
    parser.expect_word("FOR")?;
    let mut condition_li = vec![parse_condition(parser)?];
    while parser.eat_symbol(",") {
      condition_li.push(parse_condition(parser)?);
    }
    let mut body_stmt = Vec::new();
    parse_stmt(parser, &mut body_stmt)?;
    decl_li.push(PsmDecl::Handler {
      kind,
      condition_li,
      body: Box::new(PsmBlock {
        label: None,
        decl_li: Vec::new(),
        stmt_li: body_stmt,
      }),
    });
    return Ok(());
  }
  let name = parser.ident()?;
  if parser.eat_word("CONDITION") {
    parser.expect_word("FOR")?;
    let sqlstate = parse_sqlstate_literal(parser)?;
    parser.expect_symbol(";")?;
    decl_li.push(PsmDecl::Condition { name, sqlstate });
    return Ok(());
  }
  if parser.eat_word("CURSOR") {
    parser.expect_word("FOR")?;
    let query = parser.parse_query()?;
    parser.expect_symbol(";")?;
    decl_li.push(PsmDecl::Cursor {
      name,
      query: Box::new(query),
    });
    return Ok(());
  }
  let mut name_li = vec![name];
  while parser.eat_symbol(",") {
    name_li.push(parser.ident()?);
  }
  let type_name = parse_type(parser)?;
  let (constant, not_null) = parse_var_suffix(parser)?;
  let default = if parser.eat_word("DEFAULT") {
    Some(parse_expr(parser)?)
  } else {
    None
  };
  parser.expect_symbol(";")?;
  for name in name_li {
    decl_li.push(PsmDecl::Var {
      name,
      type_name: type_name.clone(),
      default: default.clone(),
      constant,
      not_null,
    });
  }
  Ok(())
}

pub(super) fn parse_var_suffix(parser: &mut Parser<'_>) -> IrResult<(bool, bool)> {
  let mut constant = false;
  let mut not_null = false;
  loop {
    if parser.eat_word("CONSTANT") {
      constant = true;
      continue;
    }
    if parser.eat_word("NOT") {
      parser.expect_word("NULL")?;
      not_null = true;
      continue;
    }
    return Ok((constant, not_null));
  }
}

pub(super) fn parse_condition(parser: &mut Parser<'_>) -> IrResult<PsmCondition> {
  if parser.eat_word("NOT") {
    parser.expect_word("FOUND")?;
    return Ok(PsmCondition::NotFound);
  }
  if parser.eat_word("SQLWARNING") {
    return Ok(PsmCondition::SqlWarning);
  }
  if parser.eat_word("SQLEXCEPTION") {
    return Ok(PsmCondition::SqlException);
  }
  if parser.eat_word("SQLSTATE") {
    return Ok(PsmCondition::SqlState(parse_sqlstate_literal(parser)?));
  }
  Ok(PsmCondition::Name(parser.ident()?))
}

pub(super) fn parse_sqlstate_literal(parser: &mut Parser<'_>) -> IrResult<String> {
  if parser.at_word("VALUE") {
    parser.advance();
  }
  let code = parser.string()?;
  if code.len() != 5 {
    return parser.error("SQLSTATE must have exactly five characters");
  }
  Ok(code)
}

pub(super) fn parse_if_exists(parser: &mut Parser<'_>) -> IrResult<bool> {
  if parser.eat_word("IF") {
    parser.expect_word("EXISTS")?;
    return Ok(true);
  }
  Ok(false)
}

/// Parses one statement and appends every node it produces.
pub(super) fn parse_stmt(parser: &mut Parser<'_>, out: &mut Vec<PsmStmt>) -> IrResult<()> {
  if let Some(label) = parse_label(parser)? {
    return parse_labeled(parser, label, out);
  }
  if parser.at_word("BEGIN") {
    out.push(PsmStmt::Block(Box::new(parse_block(parser, None)?)));
    return Ok(());
  }
  if parser.eat_word("IF") {
    return parse_if(parser, out);
  }
  if parser.eat_word("CASE") {
    return parse_case(parser, out);
  }
  if parser.at_word("WHILE") {
    let label = None;
    return parse_while(parser, label, out);
  }
  if parser.at_word("REPEAT") {
    return parse_repeat(parser, None, out);
  }
  if parser.at_word("LOOP") {
    return parse_loop(parser, None, out);
  }
  if parser.eat_word("LEAVE") {
    let label = parse_optional_label(parser)?;
    parser.expect_symbol(";")?;
    out.push(PsmStmt::Leave(label));
    return Ok(());
  }
  if parser.eat_word("ITERATE") {
    let label = parse_optional_label(parser)?;
    parser.expect_symbol(";")?;
    out.push(PsmStmt::Iterate(label));
    return Ok(());
  }
  if parser.eat_word("RETURN") {
    let value = if parser.at_symbol(";") || parser.at_eof() {
      None
    } else {
      Some(parse_expr(parser)?)
    };
    if !parser.at_eof() {
      parser.expect_symbol(";")?;
    }
    out.push(PsmStmt::Return(value));
    return Ok(());
  }
  if parser.eat_word("SELECT") {
    return parse_select(parser, out);
  }
  if parser.eat_word("CALL") {
    let name = parser.object_name()?;
    let arg_li = if parser.eat_symbol("(") {
      let arg_li = if parser.at_symbol(")") {
        Vec::new()
      } else {
        parse_expr_li(parser)?
      };
      parser.expect_symbol(")")?;
      arg_li
    } else {
      Vec::new()
    };
    parser.expect_symbol(";")?;
    out.push(PsmStmt::Call { name, arg_li });
    return Ok(());
  }
  if parser.eat_word("OPEN") {
    let name = parser.ident()?;
    parser.expect_symbol(";")?;
    out.push(PsmStmt::Open(name));
    return Ok(());
  }
  if parser.eat_word("FETCH") {
    let name = parser.ident()?;
    parser.expect_word("INTO")?;
    let target_li = parse_ident_li(parser)?;
    parser.expect_symbol(";")?;
    out.push(PsmStmt::Fetch { name, target_li });
    return Ok(());
  }
  if parser.eat_word("CLOSE") {
    let name = parser.ident()?;
    parser.expect_symbol(";")?;
    out.push(PsmStmt::Close(name));
    return Ok(());
  }
  if parser.at_word("SIGNAL") || parser.at_word("RESIGNAL") {
    return parse_signal(parser, out);
  }
  if parser.eat_word("GET") {
    return parse_get_diagnostics(parser, out);
  }
  if parser.eat_word("SET") {
    loop {
      let name = parse_var_name(parser)?;
      parser.expect_symbol("=").or_else(|_| {
        parser.expect_symbol(":=")?;
        Ok(())
      })?;
      let value = parse_expr(parser)?;
      out.push(PsmStmt::Assign { name, value });
      if !parser.eat_symbol(",") {
        break;
      }
    }
    parser.expect_symbol(";")?;
    return Ok(());
  }
  if parser.at_word("INSERT") || parser.at_word("REPLACE") {
    let stmt_li = dml::parse_insert(parser)?;
    parser.expect_symbol(";")?;
    out.extend(stmt_li.into_iter().map(|stmt| PsmStmt::Dml(Box::new(stmt))));
    return Ok(());
  }
  if parser.eat_word("UPDATE") {
    let stmt = dml::parse_update(parser)?;
    parser.expect_symbol(";")?;
    out.push(PsmStmt::Dml(Box::new(IrStmt::Update(Box::new(stmt)))));
    return Ok(());
  }
  if parser.eat_word("DELETE") {
    let stmt = dml::parse_delete(parser)?;
    parser.expect_symbol(";")?;
    out.push(PsmStmt::Dml(Box::new(IrStmt::Delete(Box::new(stmt)))));
    return Ok(());
  }
  if let Some(name) = parse_assignment_head(parser)? {
    let value = parse_expr(parser)?;
    parser.expect_symbol(";")?;
    out.push(PsmStmt::Assign { name, value });
    return Ok(());
  }
  parser.error("unsupported statement in a stored program")
}

pub(super) fn parse_label(parser: &mut Parser<'_>) -> IrResult<Option<Ident>> {
  if parser.peek().kind == TokenKind::Word && parser.symbol_at(1, ":") {
    let label = parser.ident()?;
    parser.expect_symbol(":")?;
    return Ok(Some(label));
  }
  Ok(None)
}

pub(super) fn parse_labeled(
  parser: &mut Parser<'_>,
  label: Ident,
  out: &mut Vec<PsmStmt>,
) -> IrResult<()> {
  if parser.at_word("BEGIN") {
    out.push(PsmStmt::Block(Box::new(parse_block(parser, Some(label))?)));
    return Ok(());
  }
  if parser.at_word("WHILE") {
    return parse_while(parser, Some(label), out);
  }
  if parser.at_word("REPEAT") {
    return parse_repeat(parser, Some(label), out);
  }
  if parser.at_word("LOOP") {
    return parse_loop(parser, Some(label), out);
  }
  parser.error("a label must prefix a loop or block")
}

pub(super) fn parse_optional_label(parser: &mut Parser<'_>) -> IrResult<Option<Ident>> {
  if parser.peek().kind == TokenKind::Word && !parser.at_symbol(";") {
    let word = parser.peek().text;
    if !matches!(
      word.to_ascii_uppercase().as_str(),
      "END" | "ELSE" | "ELSEIF" | "UNTIL" | "WHEN"
    ) {
      return Ok(Some(parser.ident()?));
    }
  }
  Ok(None)
}

pub(super) fn parse_ident_li(parser: &mut Parser<'_>) -> IrResult<Vec<Ident>> {
  let mut name_li = vec![parser.ident()?];
  while parser.eat_symbol(",") {
    name_li.push(parser.ident()?);
  }
  Ok(name_li)
}

pub(super) fn parse_if(parser: &mut Parser<'_>, out: &mut Vec<PsmStmt>) -> IrResult<()> {
  let mut branch_li = Vec::new();
  let condition = parse_expr(parser)?;
  parser.expect_word("THEN")?;
  let mut body = Vec::new();
  while !parser.at_word("ELSEIF") && !parser.at_word("ELSE") && !parser.at_word("END") {
    parse_stmt(parser, &mut body)?;
  }
  branch_li.push(PsmBranch {
    when: condition,
    body,
  });
  while parser.eat_word("ELSEIF") {
    let condition = parse_expr(parser)?;
    parser.expect_word("THEN")?;
    let mut body = Vec::new();
    while !parser.at_word("ELSEIF") && !parser.at_word("ELSE") && !parser.at_word("END") {
      parse_stmt(parser, &mut body)?;
    }
    branch_li.push(PsmBranch {
      when: condition,
      body,
    });
  }
  let mut else_li = Vec::new();
  if parser.eat_word("ELSE") {
    while !parser.at_word("END") {
      parse_stmt(parser, &mut else_li)?;
    }
  }
  parser.expect_word("END")?;
  parser.expect_word("IF")?;
  parser.expect_symbol(";")?;
  out.push(PsmStmt::If { branch_li, else_li });
  Ok(())
}

pub(super) fn parse_case(parser: &mut Parser<'_>, out: &mut Vec<PsmStmt>) -> IrResult<()> {
  let operand = if parser.at_word("WHEN") {
    None
  } else {
    Some(parse_expr(parser)?)
  };
  let mut branch_li = Vec::new();
  while parser.eat_word("WHEN") {
    let when = parse_expr(parser)?;
    parser.expect_word("THEN")?;
    let mut body = Vec::new();
    while !parser.at_word("WHEN") && !parser.at_word("ELSE") && !parser.at_word("END") {
      parse_stmt(parser, &mut body)?;
    }
    branch_li.push(PsmBranch { when, body });
  }
  if branch_li.is_empty() {
    return parser.error("CASE statement requires at least one WHEN arm");
  }
  let mut else_li = Vec::new();
  if parser.eat_word("ELSE") {
    while !parser.at_word("END") {
      parse_stmt(parser, &mut else_li)?;
    }
  }
  parser.expect_word("END")?;
  parser.expect_word("CASE")?;
  parser.expect_symbol(";")?;
  out.push(PsmStmt::Case {
    operand,
    branch_li,
    else_li,
  });
  Ok(())
}

pub(super) fn parse_while(
  parser: &mut Parser<'_>,
  label: Option<Ident>,
  out: &mut Vec<PsmStmt>,
) -> IrResult<()> {
  parser.expect_word("WHILE")?;
  let condition = parse_expr(parser)?;
  parser.expect_word("DO")?;
  let body = parse_block_tail(parser, &["END"])?;
  parser.expect_word("END")?;
  parser.expect_word("WHILE")?;
  if let Some(label) = &label {
    parser.eat_word(label.as_str());
  }
  parser.expect_symbol(";")?;
  out.push(PsmStmt::While {
    label,
    condition,
    body: Box::new(body),
  });
  Ok(())
}

pub(super) fn parse_repeat(
  parser: &mut Parser<'_>,
  label: Option<Ident>,
  out: &mut Vec<PsmStmt>,
) -> IrResult<()> {
  parser.expect_word("REPEAT")?;
  let body = parse_block_tail(parser, &["UNTIL"])?;
  parser.expect_word("UNTIL")?;
  let until = parse_expr(parser)?;
  parser.expect_word("END")?;
  parser.expect_word("REPEAT")?;
  if let Some(label) = &label {
    parser.eat_word(label.as_str());
  }
  parser.expect_symbol(";")?;
  out.push(PsmStmt::Repeat {
    label,
    body: Box::new(body),
    until,
  });
  Ok(())
}

pub(super) fn parse_loop(
  parser: &mut Parser<'_>,
  label: Option<Ident>,
  out: &mut Vec<PsmStmt>,
) -> IrResult<()> {
  parser.expect_word("LOOP")?;
  let body = parse_block_tail(parser, &["END"])?;
  parser.expect_word("END")?;
  parser.expect_word("LOOP")?;
  if let Some(label) = &label {
    parser.eat_word(label.as_str());
  }
  parser.expect_symbol(";")?;
  out.push(PsmStmt::Loop {
    label,
    body: Box::new(body),
  });
  Ok(())
}

pub(super) fn parse_block_tail(parser: &mut Parser<'_>, stop_li: &[&str]) -> IrResult<PsmBlock> {
  let mut stmt_li = Vec::new();
  while !stop_li.iter().any(|word| parser.at_word(word)) && !parser.at_eof() {
    parse_stmt(parser, &mut stmt_li)?;
  }
  Ok(PsmBlock {
    label: None,
    decl_li: Vec::new(),
    stmt_li,
  })
}

pub(super) fn parse_select(parser: &mut Parser<'_>, out: &mut Vec<PsmStmt>) -> IrResult<()> {
  let distinct = parser.eat_word("DISTINCT") || parser.eat_word("DISTINCTROW");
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
  if !parser.eat_word("INTO") {
    let from_li = if parser.eat_word("FROM") {
      parse_from_li(parser)?
    } else {
      Vec::new()
    };
    let query = QueryStmt {
      with: None,
      body: SetExpr::Select(Box::new(SelectCore {
        distinct,
        item_li,
        from_li,
        where_clause: None,
        group_by_li: Vec::new(),
        having: None,
      })),
      hierarchy: None,
      sibling_order: false,
      order_by_li: Vec::new(),
      limit: None,
      offset: None,
      locking_li: Vec::new(),
    };
    parser.expect_symbol(";")?;
    out.push(PsmStmt::Dml(Box::new(IrStmt::Select(Box::new(query)))));
    return Ok(());
  }
  let target_li = parse_ident_li(parser)?;
  let from_li = if parser.eat_word("FROM") {
    parse_from_li(parser)?
  } else {
    Vec::new()
  };
  let where_clause = if parser.eat_word("WHERE") {
    Some(Box::new(parse_expr(parser)?))
  } else {
    None
  };
  parse_select_tail(parser)?;
  parser.expect_symbol(";")?;
  let query = QueryStmt {
    with: None,
    body: SetExpr::Select(Box::new(SelectCore {
      distinct,
      item_li,
      from_li,
      where_clause,
      group_by_li: Vec::new(),
      having: None,
    })),
    hierarchy: None,
    sibling_order: false,
    order_by_li: Vec::new(),
    limit: None,
    offset: None,
    locking_li: Vec::new(),
  };
  out.push(PsmStmt::SelectInto {
    query: Box::new(query),
    target_li,
  });
  Ok(())
}

pub(super) fn parse_select_tail(parser: &mut Parser<'_>) -> IrResult<()> {
  if parser.eat_word("GROUP") {
    parser.expect_word("BY")?;
    let _ = parse_expr_li(parser)?;
  }
  if parser.eat_word("HAVING") {
    let _ = parse_expr(parser)?;
  }
  if parser.eat_word("ORDER") {
    parser.expect_word("BY")?;
    let _ = parse_expr_li(parser)?;
  }
  if parser.eat_word("LIMIT") {
    let _ = parse_expr(parser)?;
    if parser.eat_word("OFFSET") {
      let _ = parse_expr(parser)?;
    }
  }
  Ok(())
}

pub(super) fn parse_signal(parser: &mut Parser<'_>, out: &mut Vec<PsmStmt>) -> IrResult<()> {
  let resignal = parser.eat_word("RESIGNAL");
  if !resignal {
    parser.expect_word("SIGNAL")?;
  }
  let condition = if parser.at_symbol(";") || parser.at_word("SET") {
    None
  } else if parser.eat_word("SQLSTATE") {
    Some(PsmCondition::SqlState(parse_sqlstate_literal(parser)?))
  } else {
    Some(PsmCondition::Name(parser.ident()?))
  };
  let mut message = None;
  if parser.eat_word("SET") {
    loop {
      if parser.eat_word("MESSAGE_TEXT") {
        parser.expect_symbol("=")?;
        message = Some(parser.string()?);
      } else if parser.eat_word("MYSQL_ERRNO") || parser.eat_word("TABLE_NAME") {
        parser.expect_symbol("=")?;
        let _ = parse_expr(parser)?;
      } else {
        return parser.error("unsupported SIGNAL information item");
      }
      if !parser.eat_symbol(",") {
        break;
      }
    }
  }
  parser.expect_symbol(";")?;
  out.push(PsmStmt::Signal {
    resignal,
    condition,
    message,
  });
  Ok(())
}

pub(super) fn parse_get_diagnostics(
  parser: &mut Parser<'_>,
  out: &mut Vec<PsmStmt>,
) -> IrResult<()> {
  let stacked = if parser.eat_word("STACKED") {
    parser.expect_word("DIAGNOSTICS")?;
    true
  } else {
    parser.eat_word("CURRENT");
    parser.expect_word("DIAGNOSTICS")?;
    false
  };
  let mut item_li = Vec::new();
  loop {
    let target = parser.ident()?;
    parser.expect_symbol("=")?;
    let field = if parser.eat_word("ROW_COUNT") {
      PsmDiagField::RowCount
    } else if parser.eat_word("MESSAGE_TEXT") {
      PsmDiagField::MessageText
    } else if parser.eat_word("RETURNED_SQLSTATE") {
      PsmDiagField::SqlState
    } else {
      return parser.error("unsupported GET DIAGNOSTICS field");
    };
    item_li.push((target, field));
    if !parser.eat_symbol(",") {
      break;
    }
  }
  parser.expect_symbol(";")?;
  out.push(PsmStmt::GetDiagnostics { stacked, item_li });
  Ok(())
}

/// Parses a local variable or user variable assignment target.
fn parse_var_name(parser: &mut Parser<'_>) -> IrResult<Ident> {
  let token = parser.peek();
  if token.kind == TokenKind::Variable {
    parser.advance();
    return Ok(Ident::new(token.text));
  }
  parser.ident()
}

/// Parses the `name :=` prefix of an assignment, leaving the cursor at `:=`.
pub(super) fn parse_assignment_head(parser: &mut Parser<'_>) -> IrResult<Option<Ident>> {
  let token = parser.peek();
  if !matches!(token.kind, TokenKind::Word | TokenKind::Variable) || !parser.symbol_at(1, ":=") {
    return Ok(None);
  }
  let name = parse_var_name(parser)?;
  parser.expect_symbol(":=")?;
  Ok(Some(name))
}
