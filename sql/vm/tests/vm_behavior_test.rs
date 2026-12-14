//! Routine VM behavior: handlers, cursors, budgets and composite places.

pub mod support;

use anydb_base::OwnedDatum;
use anydb_sql_vm::{
  AssignStmt, Error, ExceptionWhen, ExecuteStmt, HandlerKind, OpenCursorStmt, RecordValue,
  RoutineBlock, RoutineExpr, RoutineHostSpi, RoutinePlace, RoutineStmt, RoutineVm, SqlSource,
  SqlState, VarKind, VarValue,
};
use hio::sync::AbortSource;
use support::{
  TestHost, block, block_on, class, exec, fetch_into, handler, int, open_cursor, raise, text,
  text_value, var,
};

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
