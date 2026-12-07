//! Cursor statement lowering and cursor-`FOR` loop construction.

use anydb_base::OwnedDatum;
use anydb_sql_vm::{
  ArithOp, CompareOp, DeclareStmt, ExceptionHandler, ExceptionWhen, ExecuteStmt, FetchCursorStmt,
  HandlerKind, IfBranch, IfStmt, LoopStmt, OpenCursorStmt, RoutineBlock, RoutineExpr, RoutinePlace,
  RoutineStmt, SqlSource, SqlState, VarKind,
};

use super::{
  Bind, Compiler, CursorDef, VarInfo, sql_rowcount_name,
  stmt::{assign, block_of, hidden_bool, hidden_int, hidden_null, push_rowcount_get},
};
use crate::{
  Error, Result,
  marker::{COLLECTION_COUNT, bulk_fetch_marker},
};

impl Compiler<'_> {
  /// Parses `FOR rec IN (SELECT ...) LOOP`; the leading `(` is consumed.
  pub(crate) fn render_for_select(&mut self) -> Result<CursorDef> {
    let col_name_li = self.select_col_name_li()?;
    let rendered = self.render_query_paren()?;
    Ok(CursorDef {
      name: format!("{}fc:{}", super::HIDDEN, self.temp_cnt),
      sql: rendered.sql,
      arg_li: rendered.arg_li,
      col_name_li,
    })
  }

  /// Parses `FOR rec IN cursor LOOP`.
  pub(crate) fn compile_for_cursor(
    &mut self,
    body_li: &mut Vec<RoutineStmt>,
    decl_li: &mut Vec<DeclareStmt>,
    rec: &str,
    cursor: CursorDef,
  ) -> Result<()> {
    if cursor.col_name_li.is_empty() {
      return Err(Error::Unsupported(
        "cursor record without a known column list",
      ));
    }
    self.expect_word("LOOP")?;
    self.push_scope();
    let info = VarInfo {
      vm_name: rec.to_owned(),
      record_known: true,
      collection: false,
    };
    self.bind(rec.to_owned(), Bind::Var(info))?;
    let user_body = self.compile_body_until(&["END"])?;
    self.pop_scope();
    self.expect_word("END")?;
    self.expect_word("LOOP")?;
    if self.peek_name().is_some() {
      self.bump();
    }
    self.expect_symbol(";")?;
    let mut wrapper = self.build_cursor_loop(rec, &cursor, cursor.col_name_li.clone(), user_body);
    decl_li.append(&mut wrapper.decl_li);
    body_li.push(RoutineStmt::Block(Box::new(wrapper)));
    Ok(())
  }

  fn build_cursor_loop(
    &mut self,
    rec: &str,
    cursor: &CursorDef,
    field_li: Vec<String>,
    user_body: RoutineBlock,
  ) -> RoutineBlock {
    let open = super::cursor_state_name(&cursor.name, "open");
    let found = super::cursor_state_name(&cursor.name, "found");
    let count = super::cursor_state_name(&cursor.name, "count");
    let record_decl = DeclareStmt {
      name: rec.to_owned().into(),
      kind: VarKind::Record {
        field_li: field_li.iter().map(|name| name.as_str().into()).collect(),
      },
      value: None,
      constant: false,
      not_null: false,
    };
    let mut decl_li = vec![record_decl];
    if self.lookup_cursor(&cursor.name).is_none() {
      decl_li.push(hidden_bool(open.clone(), false));
      decl_li.push(hidden_null(found.clone()));
      decl_li.push(hidden_int(count.clone(), 0));
    }
    let into_li = field_li
      .iter()
      .map(|field| RoutinePlace::Field {
        base: Box::new(RoutinePlace::Variable(rec.to_owned().into())),
        field: field.as_str().into(),
      })
      .collect();
    let mut loop_body = vec![
      RoutineStmt::Block(Box::new(fetch_block(&cursor.name, into_li))),
      assign(&found, RoutineExpr::Found),
      increment_when(found.as_str(), count.as_str()),
      exit_when_not_found(found.as_str()),
    ];
    loop_body.extend(user_body.body_li);
    let loop_decl = user_body.decl_li;
    let body_li = vec![
      RoutineStmt::OpenCursor(Box::new(OpenCursorStmt {
        name: cursor.name.clone().into(),
        source: SqlSource::Static(cursor.sql.clone().into()),
        arg_li: cursor.arg_li.clone(),
      })),
      assign(&open, RoutineExpr::Constant(OwnedDatum::Bool(true))),
      RoutineStmt::Loop(Box::new(LoopStmt {
        label: None,
        body: Box::new(block_of(loop_decl, loop_body)),
      })),
      RoutineStmt::CloseCursor {
        name: cursor.name.clone().into(),
      },
      assign(&open, RoutineExpr::Constant(OwnedDatum::Bool(false))),
    ];
    RoutineBlock {
      label: None,
      decl_li,
      body_li,
      handler_li: Vec::new(),
    }
  }

  /// Parses `OPEN cursor [FOR query]`.
  pub(crate) fn compile_open(
    &mut self,
    body_li: &mut Vec<RoutineStmt>,
    _decl_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    self.expect_word("OPEN")?;
    let name = self.expect_name()?;
    let cursor = self
      .lookup_cursor(&name)
      .cloned()
      .ok_or_else(|| Error::UndefinedCursor(name.clone()))?;
    if self.at_symbol("(") {
      return Err(Error::Unsupported("cursor arguments"));
    }
    let (source, arg_li) = if self.eat_word("FOR") {
      let rendered = self.render_query()?;
      (SqlSource::Static(rendered.sql.into()), rendered.arg_li)
    } else {
      self.expect_symbol(";")?;
      (
        SqlSource::Static(cursor.sql.clone().into()),
        cursor.arg_li.clone(),
      )
    };
    body_li.push(RoutineStmt::OpenCursor(Box::new(OpenCursorStmt {
      name: name.clone().into(),
      source,
      arg_li,
    })));
    body_li.push(assign(
      &super::cursor_state_name(&name, "open"),
      RoutineExpr::Constant(OwnedDatum::Bool(true)),
    ));
    Ok(())
  }

  /// Parses `CLOSE cursor`.
  pub(crate) fn compile_close(&mut self, body_li: &mut Vec<RoutineStmt>) -> Result<()> {
    self.expect_word("CLOSE")?;
    let name = self.expect_name()?;
    if self.lookup_cursor(&name).is_none() {
      return Err(Error::UndefinedCursor(name));
    }
    self.expect_symbol(";")?;
    body_li.push(RoutineStmt::CloseCursor {
      name: name.clone().into(),
    });
    body_li.push(assign(
      &super::cursor_state_name(&name, "open"),
      RoutineExpr::Constant(OwnedDatum::Bool(false)),
    ));
    Ok(())
  }

  /// Parses `FETCH cursor INTO ...` and `FETCH ... BULK COLLECT`.
  pub(crate) fn compile_fetch(
    &mut self,
    body_li: &mut Vec<RoutineStmt>,
    decl_li: &mut Vec<DeclareStmt>,
  ) -> Result<()> {
    self.expect_word("FETCH")?;
    let name = self.expect_name()?;
    let cursor = self
      .lookup_cursor(&name)
      .cloned()
      .ok_or_else(|| Error::UndefinedCursor(name.clone()))?;
    if self.eat_word("BULK") {
      self.expect_word("COLLECT")?;
      return self.compile_bulk_fetch(body_li, decl_li, &cursor);
    }
    self.expect_word("INTO")?;
    let mut into_li = Vec::new();
    loop {
      into_li.push(self.parse_place(body_li, decl_li)?);
      if !self.eat_symbol(",") {
        break;
      }
    }
    self.expect_symbol(";")?;
    body_li.push(RoutineStmt::Block(Box::new(fetch_block(&name, into_li))));
    let found = super::cursor_state_name(&name, "found");
    let count = super::cursor_state_name(&name, "count");
    body_li.push(assign(&found, RoutineExpr::Found));
    body_li.push(increment_when(found.as_str(), &count));
    push_rowcount_get(body_li);
    Ok(())
  }

  fn compile_bulk_fetch(
    &mut self,
    body_li: &mut Vec<RoutineStmt>,
    decl_li: &mut Vec<DeclareStmt>,
    cursor: &CursorDef,
  ) -> Result<()> {
    self.expect_word("INTO")?;
    let coll = self.parse_place(body_li, decl_li)?;
    let limit = if self.eat_word("LIMIT") {
      Some(self.parse_expr(body_li, decl_li)?)
    } else {
      None
    };
    self.expect_symbol(";")?;
    let mut arg_li = Vec::new();
    if let Some(limit) = &limit {
      arg_li.push(limit.clone());
    }
    arg_li.extend(cursor.arg_li.iter().cloned());
    let marker = bulk_fetch_marker(&format!("{}:{}", u8::from(limit.is_some()), cursor.sql));
    body_li.push(RoutineStmt::Execute(Box::new(ExecuteStmt {
      source: SqlSource::Static(marker.into()),
      arg_li,
      into_li: vec![coll.clone()],
      strict: false,
    })));
    self.finish_bulk(body_li, decl_li, &coll, Some(&cursor.name))?;
    Ok(())
  }

  /// Completes one bulk collect by setting `FOUND` and row counts.
  pub(crate) fn finish_bulk(
    &mut self,
    body_li: &mut Vec<RoutineStmt>,
    decl_li: &mut Vec<DeclareStmt>,
    coll: &RoutinePlace,
    cursor_name: Option<&str>,
  ) -> Result<()> {
    if let RoutinePlace::Variable(name) = coll {
      self.mark_collection(name.as_str());
    }
    let coll_expr = place_expr(coll);
    let count = self.host_eval(
      String::from(COLLECTION_COUNT),
      vec![coll_expr],
      body_li,
      decl_li,
    )?;
    if let Some(cursor_name) = cursor_name {
      let found = super::cursor_state_name(cursor_name, "found");
      let row_count = super::cursor_state_name(cursor_name, "count");
      body_li.push(assign(
        &found,
        RoutineExpr::Compare {
          op: CompareOp::Gt,
          left: Box::new(count.clone()),
          right: Box::new(RoutineExpr::Constant(OwnedDatum::Int8(0))),
        },
      ));
      body_li.push(assign(&row_count, count.clone()));
    }
    body_li.push(assign(&sql_rowcount_name(), count));
    Ok(())
  }
}

fn fetch_block(name: &str, into_li: Vec<RoutinePlace>) -> RoutineBlock {
  RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![RoutineStmt::FetchCursor(Box::new(FetchCursorStmt {
      name: name.to_owned().into(),
      into_li,
    }))],
    handler_li: vec![ExceptionHandler {
      kind: HandlerKind::Exit,
      when: ExceptionWhen::SqlState(SqlState::NO_DATA_FOUND),
      body: Box::new(block_of(Vec::new(), Vec::new())),
    }],
  }
}

fn exit_when_not_found(found: &str) -> RoutineStmt {
  RoutineStmt::If(Box::new(IfStmt {
    branch_li: vec![IfBranch {
      condition: RoutineExpr::Not(Box::new(RoutineExpr::Variable(found.to_owned().into()))),
      body: Box::new(block_of(
        Vec::new(),
        vec![RoutineStmt::Exit { label: None }],
      )),
    }],
    else_block: None,
  }))
}

fn increment_when(found: &str, count: &str) -> RoutineStmt {
  RoutineStmt::If(Box::new(IfStmt {
    branch_li: vec![IfBranch {
      condition: RoutineExpr::Variable(found.to_owned().into()),
      body: Box::new(block_of(
        Vec::new(),
        vec![assign(
          count,
          RoutineExpr::Arithmetic {
            op: ArithOp::Add,
            left: Box::new(RoutineExpr::Variable(count.to_owned().into())),
            right: Box::new(RoutineExpr::Constant(OwnedDatum::Int8(1))),
          },
        )],
      )),
    }],
    else_block: None,
  }))
}

fn place_expr(place: &RoutinePlace) -> RoutineExpr {
  match place {
    RoutinePlace::Variable(name) => RoutineExpr::Variable(name.clone()),
    RoutinePlace::Field { base, field } => RoutineExpr::Field {
      base: Box::new(place_expr(base)),
      field: field.clone(),
    },
    RoutinePlace::Index { base, index } => RoutineExpr::Index {
      base: Box::new(place_expr(base)),
      index: index.clone(),
    },
  }
}
