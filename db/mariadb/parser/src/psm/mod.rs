//! Stored-program parsing for MariaDB procedures, functions and triggers.
//!
//! `DELIMITER` is already stripped by the statement splitter, so each chunk
//! holds exactly one routine or trigger definition. The parser keeps the
//! body typed: every procedural statement becomes one [`PsmStmt`] node and
//! executable SQL stays in the shared IR, never in a raw text buffer.

use anydb_sql_ir::{
  CallStmt, IrStmt, ParamMode, PsmBlock, Result as IrResult, RoutineDef, RoutineKind, RoutineParam,
  TriggerDef, TriggerEvent, TriggerTiming,
};

mod body;

use crate::{expr::parse_expr_li, lexer::TokenKind, sql_type::parse_type, stmt::Parser};

/// Parses a top-level `CALL` statement.
pub(crate) fn parse_call(parser: &mut Parser<'_>) -> IrResult<IrStmt> {
  parser.expect_word("CALL")?;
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
  Ok(IrStmt::Call(Box::new(CallStmt { name, arg_li })))
}

/// Parses a `CREATE [DEFINER=...] ...` or `DROP PROCEDURE|FUNCTION|TRIGGER`.
pub(crate) fn parse_stored(parser: &mut Parser<'_>) -> IrResult<Vec<IrStmt>> {
  if parser.eat_word("CREATE") {
    return parse_create(parser);
  }
  parser.expect_word("DROP")?;
  let kind = if parser.eat_word("PROCEDURE") {
    RoutineKind::Procedure
  } else if parser.eat_word("FUNCTION") {
    RoutineKind::Function
  } else if parser.eat_word("TRIGGER") {
    let if_exists = body::parse_if_exists(parser)?;
    let mut name_li = vec![parser.object_name()?];
    while parser.eat_symbol(",") {
      name_li.push(parser.object_name()?);
    }
    return Ok(vec![IrStmt::DropTrigger { name_li, if_exists }]);
  } else {
    return parser.error("expected PROCEDURE, FUNCTION or TRIGGER");
  };
  let if_exists = body::parse_if_exists(parser)?;
  let mut name_li = vec![parser.object_name()?];
  while parser.eat_symbol(",") {
    name_li.push(parser.object_name()?);
  }
  Ok(vec![IrStmt::DropRoutine {
    kind,
    name_li,
    if_exists,
  }])
}

fn parse_create(parser: &mut Parser<'_>) -> IrResult<Vec<IrStmt>> {
  let definer = if parser.eat_word("DEFINER") {
    parser.eat_symbol("=");
    Some(parse_account(parser)?)
  } else {
    None
  };
  if parser.eat_word("PROCEDURE") {
    return Ok(vec![IrStmt::CreateRoutine(Box::new(parse_routine(
      parser,
      RoutineKind::Procedure,
      definer,
    )?))]);
  }
  if parser.eat_word("FUNCTION") {
    return Ok(vec![IrStmt::CreateRoutine(Box::new(parse_routine(
      parser,
      RoutineKind::Function,
      definer,
    )?))]);
  }
  if parser.eat_word("TRIGGER") {
    return Ok(vec![IrStmt::CreateTrigger(Box::new(parse_trigger(
      parser, definer,
    )?))]);
  }
  parser.error("expected PROCEDURE, FUNCTION or TRIGGER after DEFINER")
}

/// Parses `user@host`, `CURRENT_USER` or a quoted account name.
fn parse_account(parser: &mut Parser<'_>) -> IrResult<String> {
  let mut account = if parser.at_word("CURRENT_USER") {
    parser.advance();
    "CURRENT_USER".to_owned()
  } else {
    parser.ident()?.as_str().to_owned()
  };
  if parser.at_symbol("(") {
    parser.expect_symbol("(")?;
    parser.expect_symbol(")")?;
  }
  let token = parser.peek();
  if token.kind == TokenKind::Variable {
    parser.advance();
    if token.text == "@" {
      account.push('@');
      account.push_str(parser.ident()?.as_str());
      return Ok(account);
    }
    account.push_str(token.text);
    return Ok(account);
  }
  if parser.eat_symbol("@") {
    account.push('@');
    account.push_str(parser.ident()?.as_str());
  }
  Ok(account)
}

fn parse_routine(
  parser: &mut Parser<'_>,
  kind: RoutineKind,
  definer: Option<String>,
) -> IrResult<RoutineDef> {
  let name = parser.object_name()?;
  parser.expect_symbol("(")?;
  let param_li = if parser.at_symbol(")") {
    Vec::new()
  } else {
    parse_param_li(parser)?
  };
  parser.expect_symbol(")")?;
  let returns = if kind == RoutineKind::Function {
    parser.expect_word("RETURNS")?;
    Some(parse_type(parser)?)
  } else {
    None
  };
  parse_characteristic_li(parser)?;
  let body = parse_body(parser)?;
  Ok(RoutineDef {
    kind,
    name,
    definer,
    param_li,
    returns,
    body,
  })
}

fn parse_param_li(parser: &mut Parser<'_>) -> IrResult<Vec<RoutineParam>> {
  let mut param_li = Vec::new();
  loop {
    let mode = if parser.eat_word("INOUT") {
      ParamMode::InOut
    } else if parser.eat_word("IN") {
      ParamMode::In
    } else if parser.eat_word("OUT") {
      ParamMode::Out
    } else {
      ParamMode::In
    };
    let name = parser.ident()?;
    let type_name = parse_type(parser)?;
    param_li.push(RoutineParam {
      mode,
      name,
      type_name,
    });
    if !parser.eat_symbol(",") {
      break;
    }
  }
  Ok(param_li)
}

fn parse_characteristic_li(parser: &mut Parser<'_>) -> IrResult<()> {
  loop {
    if parser.eat_word("DETERMINISTIC") || parser.eat_word("IMMUTABLE") {
      continue;
    }
    if parser.eat_word("NOT") {
      parser.expect_word("DETERMINISTIC")?;
      continue;
    }
    if parser.eat_word("CONTAINS") {
      parser.expect_word("SQL")?;
      continue;
    }
    if parser.eat_word("NO") && parser.eat_word("SQL") {
      continue;
    }
    if parser.eat_word("READS") {
      parser.expect_word("SQL")?;
      parser.expect_word("DATA")?;
      continue;
    }
    if parser.eat_word("MODIFIES") {
      parser.expect_word("SQL")?;
      parser.expect_word("DATA")?;
      continue;
    }
    if parser.eat_word("SQL") {
      parser.expect_word("SECURITY")?;
      if !parser.eat_word("DEFINER") {
        parser.expect_word("INVOKER")?;
      }
      continue;
    }
    if parser.eat_word("COMMENT") {
      let _ = parser.string()?;
      continue;
    }
    return Ok(());
  }
}

fn parse_trigger(parser: &mut Parser<'_>, definer: Option<String>) -> IrResult<TriggerDef> {
  let name = parser.object_name()?;
  let timing = if parser.eat_word("BEFORE") {
    TriggerTiming::Before
  } else if parser.eat_word("AFTER") {
    TriggerTiming::After
  } else {
    return parser.error("expected BEFORE or AFTER");
  };
  let event = if parser.eat_word("INSERT") {
    TriggerEvent::Insert
  } else if parser.eat_word("UPDATE") {
    TriggerEvent::Update
  } else if parser.eat_word("DELETE") {
    TriggerEvent::Delete
  } else {
    return parser.error("expected INSERT, UPDATE or DELETE");
  };
  parser.expect_word("ON")?;
  let table = parser.object_name()?;
  parser.expect_word("FOR")?;
  parser.expect_word("EACH")?;
  parser.expect_word("ROW")?;
  if parser.eat_word("FOLLOWS") || parser.eat_word("PRECEDES") {
    let _ = parser.object_name()?;
  }
  let body = parse_body(parser)?;
  Ok(TriggerDef {
    name,
    definer,
    timing,
    event,
    table,
    body,
  })
}

/// Parses a `BEGIN ... END` body or one single-statement body.
fn parse_body(parser: &mut Parser<'_>) -> IrResult<PsmBlock> {
  if parser.at_word("BEGIN") {
    return body::parse_block_top(parser);
  }
  let mut stmt_li = Vec::new();
  body::parse_stmt(parser, &mut stmt_li)?;
  Ok(PsmBlock {
    label: None,
    decl_li: Vec::new(),
    stmt_li,
  })
}
