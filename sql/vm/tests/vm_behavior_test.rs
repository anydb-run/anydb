use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::OwnedDatum;
use anydb_sql_dialect::OracleDialect;
use anydb_sql_vm::{
  AssignStmt, CompareOp, DiagField, Diagnostic, Error, ExceptionHandler, ExceptionWhen,
  ExecuteStmt, FetchCursorStmt, GetDiagStmt, HandlerKind, HostExpr, HostOp, IfBranch, IfStmt,
  LogicalOp, OpenCursorStmt, RaiseFormat, RaiseLevel, RaiseStmt, RecordValue, Result,
  ReturnQueryStmt, ReturnRecordStmt, RoutineBlock, RoutineCursorSpi, RoutineExpr, RoutineHostSpi,
  RoutineOutput, RoutinePlace, RoutineStmt, RoutineVm, SqlClass, SqlSource, SqlState, VarKind,
  VarValue,
};
use hio::sync::AbortSource;

fn class(code: &str) -> SqlClass {
  SqlClass::new(code).expect("valid test SQLSTATE class")
}

fn block_on<F: Future>(future: F) -> F::Output {
  let mut future = pin!(future);
  let mut context = Context::from_waker(Waker::noop());
  loop {
    match future.as_mut().poll(&mut context) {
      Poll::Ready(value) => return value,
      Poll::Pending => {}
    }
  }
}

struct TestCursor {
  row_li: Vec<Vec<OwnedDatum>>,
  index: usize,
  sql: String,
}

impl RoutineCursorSpi for TestCursor {
  fn col_name_li(&self) -> &[hipstr::LocalHipStr<'static>] {
    &[]
  }

  async fn next_row(&mut self) -> Result<Option<Vec<OwnedDatum>>> {
    let row = self.row_li.get(self.index).cloned();
    if row.is_some() {
      self.index += 1;
    }
    Ok(row)
  }

  fn row_count(&self) -> u64 {
    self.index as u64
  }
}

#[derive(Default)]
struct TestHost {
  row_li: Vec<Vec<OwnedDatum>>,
  exec_li: Vec<(String, Vec<OwnedDatum>)>,
  closed_li: Vec<String>,
  notice_li: Vec<Diagnostic>,
  savepoint_depth: usize,
  pushed: usize,
  released: usize,
  rolled_back_savepoint: usize,
  committed: usize,
  rolled_back_tx: usize,
  checkpoint_cnt: usize,
  abort_after: Option<usize>,
  abort_source: Option<AbortSource>,
}

impl TestHost {
  fn with_row_li(row_li: Vec<Vec<OwnedDatum>>) -> Self {
    Self {
      row_li,
      ..Self::default()
    }
  }

  fn count(&self, sql: &str) -> usize {
    self
      .exec_li
      .iter()
      .filter(|(value, _)| value == sql)
      .count()
  }
}

impl RoutineHostSpi for TestHost {
  type Cursor = TestCursor;
  type Plan = u32;

  async fn prepare(&mut self, _sql: &str, _arg_li: &[OwnedDatum]) -> Result<Self::Plan> {
    Ok(0)
  }

  async fn exec_plan(&mut self, _plan: &Self::Plan) -> Result<u64> {
    Ok(0)
  }

  async fn open_cursor_plan(&mut self, _plan: Self::Plan) -> Result<Self::Cursor> {
    self.open_cursor("", &[]).await
  }

  async fn eval_host_op(&mut self, _op: &HostOp, _arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    Ok(OwnedDatum::Int8(5))
  }

  async fn emit_notice(&mut self, diagnostic: Diagnostic) -> Result<()> {
    self.notice_li.push(diagnostic);
    Ok(())
  }

  async fn exec_sql(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> Result<u64> {
    self.exec_li.push((sql.to_owned(), arg_li.to_vec()));
    Ok(arg_li.len() as u64)
  }

  async fn open_cursor(&mut self, sql: &str, _arg_li: &[OwnedDatum]) -> Result<Self::Cursor> {
    Ok(TestCursor {
      row_li: self.row_li.clone(),
      index: 0,
      sql: sql.to_owned(),
    })
  }

  async fn close_cursor(&mut self, cursor: Self::Cursor) -> Result<()> {
    self.closed_li.push(cursor.sql);
    Ok(())
  }

  async fn push_savepoint(&mut self) -> Result<()> {
    self.savepoint_depth += 1;
    self.pushed += 1;
    Ok(())
  }

  async fn release_savepoint(&mut self) -> Result<()> {
    self.savepoint_depth = self.savepoint_depth.saturating_sub(1);
    self.released += 1;
    Ok(())
  }

  async fn rollback_savepoint(&mut self) -> Result<()> {
    self.savepoint_depth = self.savepoint_depth.saturating_sub(1);
    self.rolled_back_savepoint += 1;
    Ok(())
  }

  fn savepoint_depth(&self) -> usize {
    self.savepoint_depth
  }

  async fn commit(&mut self) -> Result<()> {
    self.committed += 1;
    Ok(())
  }

  async fn rollback(&mut self) -> Result<()> {
    self.rolled_back_tx += 1;
    Ok(())
  }

  async fn checkpoint(&mut self) -> Result<()> {
    self.checkpoint_cnt += 1;
    if let Some(source) = &self.abort_source
      && self
        .abort_after
        .is_some_and(|limit| self.checkpoint_cnt >= limit)
    {
      source.abort();
    }
    Ok(())
  }
}

fn int(value: i64) -> RoutineExpr {
  RoutineExpr::Constant(OwnedDatum::Int8(value))
}

fn text(value: &str) -> RoutineExpr {
  RoutineExpr::Constant(OwnedDatum::Text(value.into()))
}

fn var(name: &str) -> RoutineExpr {
  RoutineExpr::Variable(name.into())
}

fn equal(left: RoutineExpr, right: RoutineExpr) -> RoutineExpr {
  RoutineExpr::Compare {
    op: CompareOp::Eq,
    left: Box::new(left),
    right: Box::new(right),
  }
}

fn exec(sql: &str) -> RoutineStmt {
  RoutineStmt::Execute(Box::new(ExecuteStmt {
    source: SqlSource::Static(sql.into()),
    arg_li: Vec::new(),
    into_li: Vec::new(),
    strict: false,
  }))
}

fn block(body_li: Vec<RoutineStmt>) -> RoutineBlock {
  RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li,
    handler_li: Vec::new(),
  }
}

fn handler(kind: HandlerKind, when: ExceptionWhen, body: RoutineBlock) -> ExceptionHandler {
  ExceptionHandler {
    kind,
    when,
    body: Box::new(body),
  }
}

fn raise(sqlstate: &str, message: &str) -> RoutineStmt {
  RoutineStmt::Raise(Box::new(RaiseStmt::exception(
    Diagnostic::from_code(sqlstate, message).expect("valid test SQLSTATE"),
  )))
}

fn open_cursor(name: &str, sql: &str) -> RoutineStmt {
  RoutineStmt::OpenCursor(Box::new(OpenCursorStmt {
    name: name.into(),
    source: SqlSource::Static(sql.into()),
    arg_li: Vec::new(),
  }))
}

fn fetch_into(name: &str, target: &str) -> RoutineStmt {
  RoutineStmt::FetchCursor(Box::new(FetchCursorStmt {
    name: name.into(),
    into_li: vec![RoutinePlace::Variable(target.into())],
  }))
}

#[test]
fn declaration_failure_bypasses_the_own_handler_and_leaks_no_scope() {
  let inner = RoutineBlock {
    label: None,
    decl_li: vec![anydb_sql_vm::DeclareStmt {
      name: "x".into(),
      kind: VarKind::Scalar,
      value: Some(var("missing")),
      constant: false,
      not_null: false,
    }],
    body_li: vec![exec("inner-body")],
    handler_li: vec![handler(
      HandlerKind::Exit,
      ExceptionWhen::CatchAll,
      block(vec![exec("inner-handler")]),
    )],
  };
  let body = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![RoutineStmt::Block(Box::new(inner))],
    handler_li: vec![handler(
      HandlerKind::Exit,
      ExceptionWhen::CatchAll,
      block(vec![exec("outer-handler")]),
    )],
  };
  let mut vm = RoutineVm::new(TestHost::default());
  block_on(vm.run(&body)).expect("outer handler catches the declaration failure");
  assert_eq!(vm.host().count("inner-body"), 0);
  assert_eq!(vm.host().count("inner-handler"), 0);
  assert_eq!(vm.host().count("outer-handler"), 1);
  assert_eq!(vm.host().pushed, 1);
  assert_eq!(vm.host().rolled_back_savepoint, 1);
  assert_eq!(vm.host().savepoint_depth(), 0);
  assert!(!vm.scope().contains("x"));
  assert_eq!(vm.scope().depth(), 1);
}

#[test]
fn continue_handler_keeps_the_savepoint_and_resumes_the_block() {
  let body = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![
      exec("before"),
      raise("22012", "division by zero"),
      exec("after"),
    ],
    handler_li: vec![handler(
      HandlerKind::Continue,
      ExceptionWhen::CatchAll,
      block(vec![exec("handler")]),
    )],
  };
  let mut vm = RoutineVm::new(TestHost::default());
  block_on(vm.run(&body)).expect("continue handler swallows the condition");
  assert_eq!(vm.host().count("before"), 1);
  assert_eq!(vm.host().count("handler"), 1);
  assert_eq!(vm.host().count("after"), 1);
  assert_eq!(vm.host().rolled_back_savepoint, 0);
  assert_eq!(vm.host().released, 1);
  assert_eq!(vm.host().savepoint_depth(), 0);
}

#[test]
fn fatal_condition_escapes_an_explicit_sqlstate_and_class_handler() {
  let make_body = |when: ExceptionWhen| RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![raise("57014", "canceling statement due to user request")],
    handler_li: vec![handler(
      HandlerKind::Exit,
      when,
      block(vec![exec("swallowed")]),
    )],
  };
  for when in [
    ExceptionWhen::SqlState(SqlState::QUERY_CANCELED),
    ExceptionWhen::Class(class("57")),
    ExceptionWhen::CatchAll,
  ] {
    let mut vm = RoutineVm::new(TestHost::default());
    assert!(matches!(
      block_on(vm.run(&make_body(when))),
      Err(Error::Raised(_))
    ));
    assert_eq!(vm.host().count("swallowed"), 0);
  }
}

#[test]
fn not_found_dispatch_walks_to_an_outer_block_and_closes_its_cursor() {
  let inner = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![open_cursor("c", "SELECT missing"), fetch_into("c", "v")],
    handler_li: Vec::new(),
  };
  let body = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![RoutineStmt::Block(Box::new(inner))],
    handler_li: vec![handler(
      HandlerKind::Exit,
      ExceptionWhen::SqlState(SqlState::NO_DATA_FOUND),
      block(vec![exec("outer-catch")]),
    )],
  };
  let mut vm = RoutineVm::new(TestHost::default());
  vm.scope_mut()
    .declare("v", VarValue::Scalar(OwnedDatum::Null), false, false)
    .expect("target declaration succeeds");
  block_on(vm.run(&body)).expect("outer handler catches NOT FOUND");
  assert_eq!(vm.host().count("outer-catch"), 1);
  assert!(!vm.found());
  assert!(vm.host().closed_li.contains(&"SELECT missing".to_owned()));
  assert!(!vm.cursor_is_open("c"));
}

#[test]
fn cursor_ownership_survives_an_explicit_close_in_an_inner_block() {
  let inner = block(vec![
    RoutineStmt::CloseCursor { name: "a".into() },
    open_cursor("b", "SELECT b"),
  ]);
  let body = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![
      open_cursor("a", "SELECT a"),
      RoutineStmt::Block(Box::new(inner)),
      raise("22012", "division by zero"),
    ],
    handler_li: vec![handler(
      HandlerKind::Exit,
      ExceptionWhen::CatchAll,
      block(vec![open_cursor("b", "SELECT b"), exec("handler")]),
    )],
  };
  let mut vm = RoutineVm::new(TestHost::default());
  block_on(vm.run(&body)).expect("handler reopens a cursor owned by the inner block");
  assert_eq!(vm.host().count("handler"), 1);
  assert!(!vm.cursor_is_open("a"));
  assert!(!vm.cursor_is_open("b"));
  assert_eq!(
    vm.host()
      .closed_li
      .iter()
      .filter(|sql| sql.as_str() == "SELECT b")
      .count(),
    2
  );
}

#[test]
fn stack_depth_and_instruction_budget_report_distinct_sqlstate() {
  let mut nested = block(vec![exec("bottom")]);
  for _ in 0..300 {
    nested = block(vec![RoutineStmt::Block(Box::new(nested))]);
  }
  let mut vm = RoutineVm::new(TestHost::default());
  let depth_err = block_on(vm.run(&nested)).expect_err("nesting exceeds the stack budget");
  assert_eq!(depth_err, Error::DepthLimit);
  assert_eq!(depth_err.sqlstate(), Some(SqlState::STACK_DEPTH_EXCEEDED));
  assert_eq!(vm.scope().depth(), 1);

  let mut vm = RoutineVm::new(TestHost::default());
  vm.set_instruction_budget(1);
  let budget_err =
    block_on(vm.run(&block(vec![exec("budget")]))).expect_err("one step exhausts the budget");
  assert_eq!(budget_err, Error::InstructionLimit);
  assert_eq!(
    budget_err.sqlstate(),
    Some(SqlState::PROGRAM_LIMIT_EXCEEDED)
  );

  let mut vm = RoutineVm::new(TestHost::default());
  vm.set_instruction_budget(5);
  let body = block(vec![exec("repeat")]);
  block_on(vm.run(&body)).expect("first run fits the budget");
  block_on(vm.run(&body)).expect("the budget resets on every run");
  assert_eq!(vm.host().count("repeat"), 2);
}

#[test]
fn cancellation_unwinds_cursor_and_cleanup_is_idempotent() {
  let source = AbortSource::new();
  let token = source.token();
  let host = TestHost {
    abort_after: Some(3),
    abort_source: Some(source),
    ..TestHost::default()
  };
  let body = block(vec![
    open_cursor("c", "SELECT c"),
    RoutineStmt::While(Box::new(anydb_sql_vm::WhileStmt {
      label: None,
      condition: RoutineExpr::Constant(OwnedDatum::Bool(true)),
      body: Box::new(block(Vec::new())),
    })),
  ]);
  let mut vm = RoutineVm::new(host).with_abort(token);
  let err = block_on(vm.run(&body)).expect_err("abort token cancels the routine");
  assert_eq!(err, Error::Canceled);
  assert_eq!(err.sqlstate(), Some(SqlState::QUERY_CANCELED));
  assert!(!vm.cursor_is_open("c"));
  assert_eq!(vm.scope().depth(), 1);
  assert_eq!(vm.host().savepoint_depth(), 0);
  block_on(vm.cleanup()).expect("cleanup succeeds after cancellation");
}

#[test]
fn record_array_field_and_index_read_and_write() {
  let body = block(vec![
    RoutineStmt::Assign(Box::new(AssignStmt {
      place: RoutinePlace::Field {
        base: Box::new(RoutinePlace::Variable("rec".into())),
        field: "name".into(),
      },
      value: text("y"),
    })),
    RoutineStmt::Assign(Box::new(AssignStmt {
      place: RoutinePlace::Index {
        base: Box::new(RoutinePlace::Variable("arr".into())),
        index: Box::new(int(2)),
      },
      value: int(99),
    })),
    RoutineStmt::Assign(Box::new(AssignStmt {
      place: RoutinePlace::Variable("out".into()),
      value: RoutineExpr::Index {
        base: Box::new(var("arr")),
        index: Box::new(int(1)),
      },
    })),
    RoutineStmt::Execute(Box::new(ExecuteStmt {
      source: SqlSource::Static("probe".into()),
      arg_li: vec![
        RoutineExpr::Field {
          base: Box::new(var("rec")),
          field: "name".into(),
        },
        RoutineExpr::Index {
          base: Box::new(var("arr")),
          index: Box::new(int(1)),
        },
        RoutineExpr::Index {
          base: Box::new(var("arr")),
          index: Box::new(int(2)),
        },
      ],
      into_li: Vec::new(),
      strict: false,
    })),
  ]);
  let mut vm = RoutineVm::new(TestHost::default());
  vm.scope_mut()
    .declare(
      "rec",
      VarValue::Record(
        RecordValue::new(
          vec!["id".into(), "name".into()],
          vec![OwnedDatum::Int8(1), text_value("x")],
        )
        .expect("record width matches"),
      ),
      false,
      false,
    )
    .expect("record declaration succeeds");
  vm.scope_mut()
    .declare(
      "arr",
      VarValue::Array(vec![OwnedDatum::Int8(10), OwnedDatum::Int8(20)]),
      false,
      false,
    )
    .expect("array declaration succeeds");
  vm.scope_mut()
    .declare("out", VarValue::Scalar(OwnedDatum::Null), false, false)
    .expect("output declaration succeeds");
  block_on(vm.run(&body)).expect("composite places update in order");
  assert_eq!(
    vm.scope().lookup("rec"),
    Some(&VarValue::Record(
      RecordValue::new(
        vec!["id".into(), "name".into()],
        vec![OwnedDatum::Int8(1), text_value("y")]
      )
      .expect("record width matches")
    ))
  );
  assert_eq!(
    vm.scope().lookup("arr"),
    Some(&VarValue::Array(vec![
      OwnedDatum::Int8(10),
      OwnedDatum::Int8(99)
    ]))
  );
  assert_eq!(
    vm.scope().lookup("out"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(10)))
  );
  assert_eq!(
    vm.host().exec_li[0].1,
    vec![text_value("y"), OwnedDatum::Int8(10), OwnedDatum::Int8(99)]
  );
}

fn text_value(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

#[test]
fn dynamic_sql_cursor_and_strict_into_are_supported() {
  let body = block(vec![
    RoutineStmt::Execute(Box::new(ExecuteStmt {
      source: SqlSource::Dynamic(Box::new(text("SELECT 7"))),
      arg_li: Vec::new(),
      into_li: vec![RoutinePlace::Variable("v".into())],
      strict: true,
    })),
    RoutineStmt::OpenCursor(Box::new(OpenCursorStmt {
      name: "d".into(),
      source: SqlSource::Dynamic(Box::new(text("SELECT 7"))),
      arg_li: Vec::new(),
    })),
    fetch_into("d", "w"),
  ]);
  let mut vm = RoutineVm::new(TestHost::with_row_li(vec![vec![OwnedDatum::Int8(7)]]));
  vm.scope_mut()
    .declare("v", VarValue::Scalar(OwnedDatum::Null), false, false)
    .expect("target declaration succeeds");
  vm.scope_mut()
    .declare("w", VarValue::Scalar(OwnedDatum::Null), false, false)
    .expect("target declaration succeeds");
  block_on(vm.run(&body)).expect("dynamic SQL paths execute");
  assert_eq!(
    vm.scope().lookup("v"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(7)))
  );
  assert_eq!(
    vm.scope().lookup("w"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(7)))
  );
  assert_eq!(
    vm.host().closed_li,
    vec!["SELECT 7".to_owned(), "SELECT 7".to_owned()]
  );

  let strict = block(vec![RoutineStmt::Execute(Box::new(ExecuteStmt {
    source: SqlSource::Static("noop".into()),
    arg_li: Vec::new(),
    into_li: Vec::new(),
    strict: true,
  }))]);
  let mut vm = RoutineVm::new(TestHost::default());
  assert_eq!(
    block_on(vm.run(&strict)).expect_err("strict DML without rows fails"),
    Error::NoDataFound
  );
}

#[test]
fn return_next_query_and_record_form_collect_output() {
  let set_body = block(vec![
    RoutineStmt::ReturnNext(Box::new(anydb_sql_vm::ReturnNextStmt {
      field_li: vec![int(1)],
    })),
    RoutineStmt::ReturnNext(Box::new(anydb_sql_vm::ReturnNextStmt {
      field_li: vec![int(2)],
    })),
  ]);
  let mut vm = RoutineVm::new(TestHost::default());
  assert_eq!(
    block_on(vm.run(&set_body)).expect("RETURN NEXT succeeds"),
    RoutineOutput::Set(vec![vec![OwnedDatum::Int8(1)], vec![OwnedDatum::Int8(2)]])
  );

  let record_body = block(vec![RoutineStmt::ReturnRecord(Box::new(
    ReturnRecordStmt {
      field_li: vec![int(3), text("r")],
    },
  ))]);
  let mut vm = RoutineVm::new(TestHost::default());
  assert_eq!(
    block_on(vm.run(&record_body)).expect("RETURN RECORD succeeds"),
    RoutineOutput::Record(vec![OwnedDatum::Int8(3), text_value("r")])
  );

  let query_body = block(vec![RoutineStmt::ReturnQuery(Box::new(ReturnQueryStmt {
    source: SqlSource::Static("SELECT rows".into()),
    arg_li: Vec::new(),
  }))]);
  let mut vm = RoutineVm::new(TestHost::with_row_li(vec![
    vec![OwnedDatum::Int8(1)],
    vec![OwnedDatum::Int8(2)],
  ]));
  assert_eq!(
    block_on(vm.run(&query_body)).expect("RETURN QUERY succeeds"),
    RoutineOutput::Set(vec![vec![OwnedDatum::Int8(1)], vec![OwnedDatum::Int8(2)]])
  );
  assert_eq!(vm.host().closed_li, vec!["SELECT rows".to_owned()]);
}

#[test]
fn transaction_control_reaches_the_host() {
  let body = block(vec![RoutineStmt::Commit, RoutineStmt::Rollback]);
  let mut vm = RoutineVm::new(TestHost::default());
  block_on(vm.run(&body)).expect("transaction control succeeds");
  assert_eq!(vm.host().committed, 1);
  assert_eq!(vm.host().rolled_back_tx, 1);
}

#[test]
fn get_diag_reads_the_caught_condition() {
  let handler_body = RoutineBlock {
    label: None,
    decl_li: vec![
      anydb_sql_vm::DeclareStmt {
        name: "msg".into(),
        kind: VarKind::Scalar,
        value: None,
        constant: false,
        not_null: false,
      },
      anydb_sql_vm::DeclareStmt {
        name: "state".into(),
        kind: VarKind::Scalar,
        value: None,
        constant: false,
        not_null: false,
      },
    ],
    body_li: vec![
      RoutineStmt::GetDiag(Box::new(GetDiagStmt {
        stacked: true,
        item_li: vec![
          (DiagField::MessageText, RoutinePlace::Variable("msg".into())),
          (DiagField::SqlState, RoutinePlace::Variable("state".into())),
        ],
      })),
      RoutineStmt::Execute(Box::new(ExecuteStmt {
        source: SqlSource::Static("diag".into()),
        arg_li: vec![var("msg"), var("state")],
        into_li: Vec::new(),
        strict: false,
      })),
    ],
    handler_li: Vec::new(),
  };
  let body = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![raise("22012", "division by zero")],
    handler_li: vec![handler(
      HandlerKind::Exit,
      ExceptionWhen::CatchAll,
      handler_body,
    )],
  };
  let mut vm = RoutineVm::new(TestHost::default());
  block_on(vm.run(&body)).expect("handler reads the diagnostics area");
  assert_eq!(
    vm.host().exec_li[0].1,
    vec![text_value("division by zero"), text_value("22012")]
  );
}

#[test]
fn notice_level_raise_reaches_the_host() {
  let body = block(vec![RoutineStmt::Raise(Box::new(RaiseStmt {
    level: RaiseLevel::Warning,
    format: RaiseFormat::Message,
    condition: None,
    message: Some(text("value % is %")),
    arg_li: vec![int(1), text("bad")],
    using_li: Vec::new(),
  }))]);
  let mut vm = RoutineVm::new(TestHost::default());
  block_on(vm.run(&body)).expect("warning is delivered");
  assert_eq!(vm.host().notice_li.len(), 1);
  assert_eq!(vm.host().notice_li[0].message.as_str(), "value 1 is bad");
}

#[test]
fn oracle_empty_string_rule_reaches_the_interpreter() {
  let condition = RoutineExpr::IsNull {
    expr: Box::new(text("")),
    negated: false,
  };
  let body = block(vec![RoutineStmt::If(Box::new(IfStmt {
    branch_li: vec![IfBranch {
      condition,
      body: Box::new(block(vec![exec("oracle-null")])),
    }],
    else_block: Some(Box::new(block(vec![exec("not-null")]))),
  }))]);
  let mut vm: RoutineVm<TestHost, OracleDialect> = RoutineVm::with_dialect(TestHost::default());
  block_on(vm.run(&body)).expect("Oracle branch succeeds");
  assert_eq!(vm.host().count("oracle-null"), 1);
  assert_eq!(vm.host().count("not-null"), 0);
}

#[test]
fn nested_found_and_host_expression_is_evaluated() {
  let condition = RoutineExpr::Logical {
    op: LogicalOp::And,
    left: Box::new(RoutineExpr::Found),
    right: Box::new(equal(
      RoutineExpr::HostExpr(Box::new(HostExpr {
        op: HostOp::Sql("host scalar".into()),
        arg_li: Vec::new(),
      })),
      int(5),
    )),
  };
  let body = block(vec![
    RoutineStmt::Execute(Box::new(ExecuteStmt {
      source: SqlSource::Static("dml".into()),
      arg_li: vec![int(1)],
      into_li: Vec::new(),
      strict: false,
    })),
    RoutineStmt::If(Box::new(IfStmt {
      branch_li: vec![IfBranch {
        condition,
        body: Box::new(block(vec![RoutineStmt::Assign(Box::new(AssignStmt {
          place: RoutinePlace::Variable("hit".into()),
          value: int(1),
        }))])),
      }],
      else_block: None,
    })),
  ]);
  let mut vm = RoutineVm::new(TestHost::default());
  vm.scope_mut()
    .declare("hit", VarValue::Scalar(OwnedDatum::Null), false, false)
    .expect("hit declaration succeeds");
  block_on(vm.run(&body)).expect("nested FOUND and host expression succeed");
  assert!(vm.found());
  assert_eq!(
    vm.scope().lookup("hit"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(1)))
  );
}
