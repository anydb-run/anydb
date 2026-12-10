use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::OwnedDatum;
use anydb_sql_vm::{
  ArithOp, AssignStmt, CompareOp, Diagnostic, Error, ExceptionHandler, ExceptionWhen, ExecuteStmt,
  FetchCursorStmt, ForStmt, HandlerKind, HostOp, IfBranch, IfStmt, LogicalOp, OpenCursorStmt,
  RaiseStmt, Result, ReturnRecordStmt, RoutineBlock, RoutineCursorSpi, RoutineExpr, RoutineHostSpi,
  RoutineOutput, RoutinePlace, RoutineStmt, RoutineVm, SqlClass, SqlSource, SqlState, VarKind,
  VarValue, WhileStmt,
};

fn class(code: &str) -> SqlClass {
  SqlClass::new(code).expect("valid test SQLSTATE class")
}

fn state(code: &str) -> SqlState {
  SqlState::new(code).expect("valid test SQLSTATE")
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

struct DemoCursor {
  row_li: Vec<Vec<OwnedDatum>>,
  index: usize,
  sql: String,
}

impl RoutineCursorSpi for DemoCursor {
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
struct DemoHost {
  executed_li: Vec<(String, Vec<OwnedDatum>)>,
  closed_li: Vec<String>,
  row_li: Vec<Vec<OwnedDatum>>,
  savepoint_depth: usize,
  released: usize,
  rolled_back: usize,
}

impl DemoHost {
  fn with_row_li(row_li: Vec<Vec<OwnedDatum>>) -> Self {
    Self {
      row_li,
      ..Self::default()
    }
  }

  fn count(&self, sql: &str) -> usize {
    self
      .executed_li
      .iter()
      .filter(|(text, _)| text == sql)
      .count()
  }
}

impl RoutineHostSpi for DemoHost {
  type Cursor = DemoCursor;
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
    Ok(OwnedDatum::Null)
  }

  async fn emit_notice(&mut self, _diagnostic: Diagnostic) -> Result<()> {
    Ok(())
  }

  async fn exec_sql(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> Result<u64> {
    self.executed_li.push((sql.to_owned(), arg_li.to_vec()));
    Ok(arg_li.len() as u64)
  }

  async fn open_cursor(&mut self, sql: &str, _arg_li: &[OwnedDatum]) -> Result<Self::Cursor> {
    Ok(DemoCursor {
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
    Ok(())
  }

  async fn release_savepoint(&mut self) -> Result<()> {
    self.savepoint_depth = self.savepoint_depth.saturating_sub(1);
    self.released += 1;
    Ok(())
  }

  async fn rollback_savepoint(&mut self) -> Result<()> {
    self.savepoint_depth = self.savepoint_depth.saturating_sub(1);
    self.rolled_back += 1;
    Ok(())
  }

  fn savepoint_depth(&self) -> usize {
    self.savepoint_depth
  }

  async fn commit(&mut self) -> Result<()> {
    Ok(())
  }

  async fn rollback(&mut self) -> Result<()> {
    Ok(())
  }

  async fn checkpoint(&mut self) -> Result<()> {
    Ok(())
  }
}

fn int(value: i64) -> RoutineExpr {
  RoutineExpr::Constant(OwnedDatum::Int8(value))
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

fn add(left: RoutineExpr, right: RoutineExpr) -> RoutineExpr {
  RoutineExpr::Arithmetic {
    op: ArithOp::Add,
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

fn for_loop(label: Option<&str>, var: &str, from: i64, to: i64, body: RoutineBlock) -> RoutineStmt {
  RoutineStmt::For(Box::new(ForStmt {
    label: label.map(Into::into),
    var: var.into(),
    from: int(from),
    to: int(to),
    step: None,
    reverse: false,
    body: Box::new(body),
  }))
}

#[test]
fn labelled_loop_honours_continue_and_exit() {
  let inner = block(vec![
    RoutineStmt::If(Box::new(IfStmt {
      branch_li: vec![IfBranch {
        condition: equal(var("i"), int(3)),
        body: Box::new(block(vec![RoutineStmt::Continue {
          label: Some("outer".into()),
        }])),
      }],
      else_block: None,
    })),
    RoutineStmt::If(Box::new(IfStmt {
      branch_li: vec![IfBranch {
        condition: equal(var("i"), int(6)),
        body: Box::new(block(vec![RoutineStmt::Exit {
          label: Some("outer".into()),
        }])),
      }],
      else_block: None,
    })),
    RoutineStmt::Assign(Box::new(AssignStmt {
      place: RoutinePlace::Variable("n".into()),
      value: add(var("n"), int(1)),
    })),
    exec("tick"),
  ]);
  let body = block(vec![for_loop(Some("outer"), "i", 1, 10, inner)]);

  let mut vm = RoutineVm::new(DemoHost::default());
  vm.scope_mut()
    .declare("n", VarValue::Scalar(OwnedDatum::Int8(0)), false, false)
    .expect("counter declaration succeeds");
  assert_eq!(
    block_on(vm.run(&body)).expect("loop terminates"),
    RoutineOutput::Void
  );
  assert_eq!(
    vm.scope().lookup("n"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(4)))
  );
  assert_eq!(vm.host().count("tick"), 4);
  assert!(!vm.scope().contains("i"));
}

#[test]
fn unlabelled_exit_leaves_only_the_innermost_loop() {
  let inner = block(vec![
    RoutineStmt::If(Box::new(IfStmt {
      branch_li: vec![IfBranch {
        condition: equal(var("j"), int(2)),
        body: Box::new(block(vec![RoutineStmt::Exit { label: None }])),
      }],
      else_block: None,
    })),
    exec("inner"),
  ]);
  let outer = block(vec![for_loop(
    None,
    "i",
    1,
    3,
    block(vec![for_loop(None, "j", 1, 3, inner), exec("outer")]),
  )]);

  let mut vm = RoutineVm::new(DemoHost::default());
  block_on(vm.run(&outer)).expect("nested loops terminate");
  assert_eq!(vm.host().count("inner"), 3);
  assert_eq!(vm.host().count("outer"), 3);
}

#[test]
fn while_loop_observes_three_valued_condition() {
  let body = block(vec![RoutineStmt::While(Box::new(WhileStmt {
    label: None,
    condition: RoutineExpr::Logical {
      op: LogicalOp::Or,
      left: Box::new(RoutineExpr::Compare {
        op: CompareOp::Lt,
        left: Box::new(var("i")),
        right: Box::new(int(3)),
      }),
      right: Box::new(RoutineExpr::Not(Box::new(RoutineExpr::Constant(
        OwnedDatum::Null,
      )))),
    },
    body: Box::new(block(vec![
      RoutineStmt::Assign(Box::new(AssignStmt {
        place: RoutinePlace::Variable("i".into()),
        value: add(var("i"), int(1)),
      })),
      exec("step"),
    ])),
  }))]);

  let mut vm = RoutineVm::new(DemoHost::default());
  vm.scope_mut()
    .declare("i", VarValue::Scalar(OwnedDatum::Int8(0)), false, false)
    .expect("counter declaration succeeds");
  block_on(vm.run(&body)).expect("while loop terminates");
  assert_eq!(
    vm.scope().lookup("i"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(3)))
  );
  assert_eq!(vm.host().count("step"), 3);
}

#[test]
fn return_stops_the_routine() {
  let body = block(vec![
    exec("before"),
    RoutineStmt::Return(Some(Box::new(int(5)))),
    exec("after"),
  ]);
  let mut vm = RoutineVm::new(DemoHost::default());
  assert_eq!(
    block_on(vm.run(&body)),
    Ok(RoutineOutput::Scalar(OwnedDatum::Int8(5)))
  );
  assert_eq!(vm.host().count("before"), 1);
  assert_eq!(vm.host().count("after"), 0);
}

#[test]
fn loop_control_outside_a_loop_is_rejected() {
  let mut vm = RoutineVm::new(DemoHost::default());
  assert_eq!(
    block_on(vm.run(&block(vec![RoutineStmt::Exit { label: None }]))),
    Err(Error::ControlOutsideLoop)
  );
  assert_eq!(
    block_on(vm.run(&block(vec![RoutineStmt::Continue {
      label: Some("missing".into()),
    }]))),
    Err(Error::UndefinedLabel("missing".into()))
  );
}

#[test]
fn exception_handler_sees_block_variable_and_rolls_back() {
  let body = RoutineBlock {
    label: None,
    decl_li: vec![anydb_sql_vm::DeclareStmt {
      name: "v".into(),
      kind: VarKind::Scalar,
      value: Some(int(7)),
      constant: false,
      not_null: false,
    }],
    body_li: vec![RoutineStmt::Raise(Box::new(RaiseStmt::exception(
      Diagnostic::new(state("22012"), "division by zero"),
    )))],
    handler_li: vec![ExceptionHandler {
      kind: HandlerKind::Exit,
      when: ExceptionWhen::Class(class("22")),
      body: Box::new(block(vec![RoutineStmt::Execute(Box::new(ExecuteStmt {
        source: SqlSource::Static("handled".into()),
        arg_li: vec![var("v")],
        into_li: Vec::new(),
        strict: false,
      }))])),
    }],
  };

  let mut vm = RoutineVm::new(DemoHost::default());
  assert_eq!(
    block_on(vm.run(&body)).expect("handler catches the condition"),
    RoutineOutput::Void
  );
  assert_eq!(vm.host().executed_li.len(), 1);
  assert_eq!(vm.host().executed_li[0].1, vec![OwnedDatum::Int8(7)]);
  assert_eq!(vm.host().rolled_back, 1);
  assert_eq!(vm.host().savepoint_depth(), 0);
}

#[test]
fn normal_block_with_handler_releases_its_savepoint() {
  let body = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![exec("ok")],
    handler_li: vec![ExceptionHandler {
      kind: HandlerKind::Exit,
      when: ExceptionWhen::CatchAll,
      body: Box::new(block(vec![exec("never")])),
    }],
  };
  let mut vm = RoutineVm::new(DemoHost::default());
  block_on(vm.run(&body)).expect("block completes");
  assert_eq!(vm.host().released, 1);
  assert_eq!(vm.host().savepoint_depth(), 0);
}

#[test]
fn unhandled_and_other_condition_dispatch_by_sqlstate() {
  let raise = RoutineStmt::Raise(Box::new(RaiseStmt::exception(Diagnostic::new(
    state("22012"),
    "division by zero",
  ))));
  let unhandled = block(vec![raise.clone()]);
  let mut vm = RoutineVm::new(DemoHost::default());
  assert!(matches!(
    block_on(vm.run(&unhandled)),
    Err(Error::Raised(_))
  ));

  let others = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![raise],
    handler_li: vec![ExceptionHandler {
      kind: HandlerKind::Exit,
      when: ExceptionWhen::CatchAll,
      body: Box::new(block(vec![exec("caught")])),
    }],
  };
  let mut vm = RoutineVm::new(DemoHost::default());
  block_on(vm.run(&others)).expect("OTHERS catches the condition");
  assert_eq!(vm.host().count("caught"), 1);

  let wrong_code = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![RoutineStmt::Raise(Box::new(RaiseStmt::exception(
      Diagnostic::new(state("23505"), "duplicate key"),
    )))],
    handler_li: vec![ExceptionHandler {
      kind: HandlerKind::Exit,
      when: ExceptionWhen::SqlState(state("22012")),
      body: Box::new(block(vec![exec("caught")])),
    }],
  };
  let mut vm = RoutineVm::new(DemoHost::default());
  assert!(matches!(
    block_on(vm.run(&wrong_code)),
    Err(Error::Raised(_))
  ));
}

#[test]
fn catch_all_refuses_fatal_cancellation_and_empty_class_is_not_a_wildcard() {
  let cancelled = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![RoutineStmt::Raise(Box::new(RaiseStmt::exception(
      Diagnostic::new(state("57014"), "canceling statement due to user request"),
    )))],
    handler_li: vec![ExceptionHandler {
      kind: HandlerKind::Exit,
      when: ExceptionWhen::CatchAll,
      body: Box::new(block(vec![exec("swallowed")])),
    }],
  };
  let mut vm = RoutineVm::new(DemoHost::default());
  assert!(matches!(
    block_on(vm.run(&cancelled)),
    Err(Error::Raised(_))
  ));
  assert!(SqlClass::new("").is_none());
}

#[test]
fn cursor_fetch_updates_found_and_target() {
  let host = DemoHost::with_row_li(vec![vec![
    OwnedDatum::Int8(1),
    OwnedDatum::Text("x".into()),
  ]]);
  let body = block(vec![
    RoutineStmt::OpenCursor(Box::new(OpenCursorStmt {
      name: "c".into(),
      source: SqlSource::Static("SELECT 1, 'x'".into()),
      arg_li: Vec::new(),
    })),
    RoutineStmt::FetchCursor(Box::new(FetchCursorStmt {
      name: "c".into(),
      into_li: vec![
        RoutinePlace::Variable("a".into()),
        RoutinePlace::Variable("b".into()),
      ],
    })),
    RoutineStmt::Execute(Box::new(ExecuteStmt {
      source: SqlSource::Static("first".into()),
      arg_li: vec![var("a"), var("b")],
      into_li: Vec::new(),
      strict: false,
    })),
    RoutineStmt::FetchCursor(Box::new(FetchCursorStmt {
      name: "c".into(),
      into_li: vec![
        RoutinePlace::Variable("a".into()),
        RoutinePlace::Variable("b".into()),
      ],
    })),
    RoutineStmt::Execute(Box::new(ExecuteStmt {
      source: SqlSource::Static("second".into()),
      arg_li: vec![var("a"), var("b")],
      into_li: Vec::new(),
      strict: false,
    })),
    RoutineStmt::CloseCursor { name: "c".into() },
  ]);

  let mut vm = RoutineVm::new(host);
  vm.scope_mut()
    .declare("a", VarValue::Scalar(OwnedDatum::Null), false, false)
    .expect("target declaration succeeds");
  vm.scope_mut()
    .declare("b", VarValue::Scalar(OwnedDatum::Null), false, false)
    .expect("target declaration succeeds");
  block_on(vm.run(&body)).expect("cursor lifecycle succeeds");
  // `Execute` updates FOUND from the affected row count (the two bound args).
  assert!(vm.found());
  assert!(!vm.cursor_is_open("c"));
  assert_eq!(
    vm.scope().lookup("a"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(1)))
  );
  assert_eq!(vm.host().closed_li, vec!["SELECT 1, 'x'".to_owned()]);
  assert_eq!(
    vm.host().executed_li[0].1,
    vec![OwnedDatum::Int8(1), OwnedDatum::Text("x".into())]
  );
  assert_eq!(vm.host().executed_li[1].1, vm.host().executed_li[0].1);
}

#[test]
fn cursor_error_is_reported_and_open_cursor_is_released_on_error() {
  let body = block(vec![
    RoutineStmt::OpenCursor(Box::new(OpenCursorStmt {
      name: "c".into(),
      source: SqlSource::Static("SELECT 1, 2".into()),
      arg_li: Vec::new(),
    })),
    RoutineStmt::FetchCursor(Box::new(FetchCursorStmt {
      name: "c".into(),
      into_li: vec![RoutinePlace::Variable("only".into())],
    })),
  ]);
  let host = DemoHost::with_row_li(vec![vec![OwnedDatum::Int8(1), OwnedDatum::Int8(2)]]);
  let mut vm = RoutineVm::new(host);
  vm.scope_mut()
    .declare("only", VarValue::Scalar(OwnedDatum::Null), false, false)
    .expect("target declaration succeeds");
  assert_eq!(
    block_on(vm.run(&body)),
    Err(Error::RowWidth { got: 2, want: 1 })
  );
  assert!(vm.host().closed_li.contains(&"SELECT 1, 2".to_owned()));

  let mut vm = RoutineVm::new(DemoHost::default());
  assert_eq!(
    block_on(vm.run(&block(vec![RoutineStmt::FetchCursor(Box::new(
      FetchCursorStmt {
        name: "missing".into(),
        into_li: Vec::new()
      }
    ))]))),
    Err(Error::UndefinedCursor("missing".into()))
  );
}

#[test]
fn for_loop_handles_i64_max_without_false_overflow() {
  let body = block(vec![for_loop(
    None,
    "i",
    i64::MAX,
    i64::MAX,
    block(vec![RoutineStmt::Assign(Box::new(AssignStmt {
      place: RoutinePlace::Variable("n".into()),
      value: add(var("n"), int(1)),
    }))]),
  )]);
  let mut vm = RoutineVm::new(DemoHost::default());
  vm.scope_mut()
    .declare("n", VarValue::Scalar(OwnedDatum::Int8(0)), false, false)
    .expect("counter declaration succeeds");
  block_on(vm.run(&body)).expect("boundary loop terminates");
  assert_eq!(
    vm.scope().lookup("n"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(1)))
  );
}

#[test]
fn null_propagation_and_short_circuit_avoid_division_by_zero() {
  let condition = RoutineExpr::Logical {
    op: LogicalOp::And,
    left: Box::new(RoutineExpr::Compare {
      op: CompareOp::Ne,
      left: Box::new(var("x")),
      right: Box::new(int(0)),
    }),
    right: Box::new(RoutineExpr::Compare {
      op: CompareOp::Gt,
      left: Box::new(RoutineExpr::Arithmetic {
        op: ArithOp::Div,
        left: Box::new(int(10)),
        right: Box::new(var("x")),
      }),
      right: Box::new(int(2)),
    }),
  };
  let body = block(vec![
    RoutineStmt::If(Box::new(IfStmt {
      branch_li: vec![IfBranch {
        condition,
        body: Box::new(block(vec![exec("guarded")])),
      }],
      else_block: None,
    })),
    RoutineStmt::Assign(Box::new(AssignStmt {
      place: RoutinePlace::Variable("n".into()),
      value: add(RoutineExpr::Constant(OwnedDatum::Null), int(1)),
    })),
  ]);
  let mut vm = RoutineVm::new(DemoHost::default());
  vm.scope_mut()
    .declare("x", VarValue::Scalar(OwnedDatum::Int8(0)), false, false)
    .expect("x declaration succeeds");
  vm.scope_mut()
    .declare("n", VarValue::Scalar(OwnedDatum::Int8(0)), false, false)
    .expect("n declaration succeeds");
  block_on(vm.run(&body)).expect("guard prevents division by zero");
  assert_eq!(vm.host().count("guarded"), 0);
  assert_eq!(
    vm.scope().lookup("n"),
    Some(&VarValue::Scalar(OwnedDatum::Null))
  );
}

#[test]
fn mixed_width_integer_arithmetic_promotes_the_narrow_operand() {
  let body = block(vec![for_loop(
    None,
    "i",
    1,
    10,
    block(vec![RoutineStmt::Assign(Box::new(AssignStmt {
      place: RoutinePlace::Variable("s".into()),
      value: add(var("s"), var("i")),
    }))]),
  )]);
  let mut vm = RoutineVm::new(DemoHost::default());
  vm.scope_mut()
    .declare("s", VarValue::Scalar(OwnedDatum::Int4(0)), false, false)
    .expect("s declaration succeeds");
  block_on(vm.run(&body)).expect("mixed width arithmetic succeeds");
  assert_eq!(
    vm.scope().lookup("s"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(55)))
  );
}

#[test]
fn rethrow_escapes_the_own_handler_to_the_outer_block() {
  let inner = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![RoutineStmt::Raise(Box::new(RaiseStmt::exception(
      Diagnostic::new(state("22012"), "division by zero"),
    )))],
    handler_li: vec![ExceptionHandler {
      kind: HandlerKind::Exit,
      when: ExceptionWhen::CatchAll,
      body: Box::new(block(vec![RoutineStmt::Rethrow])),
    }],
  };
  let outer = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![RoutineStmt::Block(Box::new(inner))],
    handler_li: vec![ExceptionHandler {
      kind: HandlerKind::Exit,
      when: ExceptionWhen::CatchAll,
      body: Box::new(block(vec![exec("outer")])),
    }],
  };
  let mut vm = RoutineVm::new(DemoHost::default());
  block_on(vm.run(&outer)).expect("outer handler catches the re-raised condition");
  assert_eq!(vm.host().count("outer"), 1);
  assert_eq!(vm.host().savepoint_depth(), 0);
}

#[test]
fn return_record_stops_the_routine() {
  let body = block(vec![
    RoutineStmt::ReturnRecord(Box::new(ReturnRecordStmt {
      field_li: vec![int(3)],
    })),
    exec("after"),
  ]);
  let mut vm = RoutineVm::new(DemoHost::default());
  assert_eq!(
    block_on(vm.run(&body)).expect("RETURN RECORD succeeds"),
    RoutineOutput::Record(vec![OwnedDatum::Int8(3)])
  );
  assert_eq!(vm.host().count("after"), 0);
}

#[test]
fn execute_into_without_a_row_assigns_null() {
  let body = block(vec![RoutineStmt::Execute(Box::new(ExecuteStmt {
    source: SqlSource::Static("SELECT missing".into()),
    arg_li: Vec::new(),
    into_li: vec![RoutinePlace::Variable("v".into())],
    strict: false,
  }))]);
  let mut vm = RoutineVm::new(DemoHost::default());
  vm.scope_mut()
    .declare("v", VarValue::Scalar(OwnedDatum::Int8(5)), false, false)
    .expect("target declaration succeeds");
  block_on(vm.run(&body)).expect("empty SELECT INTO succeeds");
  assert_eq!(
    vm.scope().lookup("v"),
    Some(&VarValue::Scalar(OwnedDatum::Null))
  );
  assert!(!vm.found());
  assert!(vm.host().closed_li.contains(&"SELECT missing".to_owned()));
}

#[test]
fn five_character_class_code_matches_its_class() {
  let body = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![RoutineStmt::Raise(Box::new(RaiseStmt::exception(
      Diagnostic::new(state("22P02"), "invalid text representation"),
    )))],
    handler_li: vec![ExceptionHandler {
      kind: HandlerKind::Exit,
      when: ExceptionWhen::SqlState(state("22000")),
      body: Box::new(block(vec![exec("caught")])),
    }],
  };
  let mut vm = RoutineVm::new(DemoHost::default());
  block_on(vm.run(&body)).expect("class code catches its own class");
  assert_eq!(vm.host().count("caught"), 1);
  assert!(ExceptionWhen::Class(class("22000")).matches(state("22P02")));
  assert!(!ExceptionWhen::Class(class("22000")).matches(state("23505")));
}

#[test]
fn successful_completion_is_not_a_wildcard() {
  let raised = state("22012");
  assert!(SqlClass::new("00000").is_none());
  assert!(!ExceptionWhen::SqlState(state("00000")).matches(raised));
  assert!(ExceptionWhen::SqlState(state("00000")).matches(state("00000")));
}

#[test]
fn fatal_condition_stays_uncatchable_through_class_code() {
  let cancelled = state("57014");
  assert!(!ExceptionWhen::SqlState(state("57000")).matches(cancelled));
  assert!(!ExceptionWhen::Class(class("57000")).matches(cancelled));
  let body = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![RoutineStmt::Raise(Box::new(RaiseStmt::exception(
      Diagnostic::new(state("57014"), "canceling statement due to user request"),
    )))],
    handler_li: vec![ExceptionHandler {
      kind: HandlerKind::Exit,
      when: ExceptionWhen::SqlState(state("57000")),
      body: Box::new(block(vec![exec("swallowed")])),
    }],
  };
  let mut vm = RoutineVm::new(DemoHost::default());
  assert!(matches!(block_on(vm.run(&body)), Err(Error::Raised(_))));
  assert_eq!(vm.host().count("swallowed"), 0);
}
