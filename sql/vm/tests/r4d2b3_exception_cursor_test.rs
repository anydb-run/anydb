//! `EXCEPTION` handler dispatch, cursor lifecycle and SQLSTATE matching
//! (split from `control_flow_test.rs`).

pub mod support;

use anydb_base::OwnedDatum;
use anydb_sql_vm::{
  DeclareStmt, Error, ExceptionWhen, ExecuteStmt, FetchCursorStmt, HandlerKind, OpenCursorStmt,
  RoutineBlock, RoutineHostSpi, RoutineOutput, RoutinePlace, RoutineStmt, RoutineVm, SqlClass,
  SqlSource, SqlState, VarKind, VarValue,
};
use support::{TestHost, block, block_on, class, exec, handler, int, raise, var};

fn state(code: &str) -> SqlState {
  SqlState::new(code).expect("valid test SQLSTATE")
}

#[test]
fn exception_handler_sees_block_variable_and_rolls_back() {
  let body = RoutineBlock {
    label: None,
    decl_li: vec![DeclareStmt {
      name: "v".into(),
      kind: VarKind::Scalar,
      value: Some(int(7)),
      constant: false,
      not_null: false,
    }],
    body_li: vec![raise("22012", "division by zero")],
    handler_li: vec![handler(
      HandlerKind::Exit,
      ExceptionWhen::Class(class("22")),
      body_block_sees_variable(),
    )],
  };

  let mut vm = RoutineVm::new(TestHost::default());
  assert_eq!(
    block_on(vm.run(&body)).expect("handler catches the condition"),
    RoutineOutput::Void
  );
  assert_eq!(vm.host().exec_li.len(), 1);
  assert_eq!(vm.host().exec_li[0].1, vec![OwnedDatum::Int8(7)]);
  assert_eq!(vm.host().rolled_back_savepoint, 1);
  assert_eq!(vm.host().savepoint_depth(), 0);
}

fn body_block_sees_variable() -> RoutineBlock {
  block(vec![RoutineStmt::Execute(Box::new(ExecuteStmt {
    source: SqlSource::Static("handled".into()),
    arg_li: vec![var("v")],
    into_li: Vec::new(),
    strict: false,
  }))])
}

#[test]
fn normal_block_with_handler_releases_its_savepoint() {
  let body = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![exec("ok")],
    handler_li: vec![handler(
      HandlerKind::Exit,
      ExceptionWhen::CatchAll,
      block(vec![exec("never")]),
    )],
  };
  let mut vm = RoutineVm::new(TestHost::default());
  block_on(vm.run(&body)).expect("block completes");
  assert_eq!(vm.host().released, 1);
  assert_eq!(vm.host().savepoint_depth(), 0);
}

#[test]
fn unhandled_and_other_condition_dispatch_by_sqlstate() {
  let unhandled = block(vec![raise("22012", "division by zero")]);
  let mut vm = RoutineVm::new(TestHost::default());
  assert!(matches!(
    block_on(vm.run(&unhandled)),
    Err(Error::Raised(_))
  ));

  let others = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![raise("22012", "division by zero")],
    handler_li: vec![handler(
      HandlerKind::Exit,
      ExceptionWhen::CatchAll,
      block(vec![exec("caught")]),
    )],
  };
  let mut vm = RoutineVm::new(TestHost::default());
  block_on(vm.run(&others)).expect("OTHERS catches the condition");
  assert_eq!(vm.host().count("caught"), 1);

  let wrong_code = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![raise("23505", "duplicate key")],
    handler_li: vec![handler(
      HandlerKind::Exit,
      ExceptionWhen::SqlState(state("22012")),
      block(vec![exec("caught")]),
    )],
  };
  let mut vm = RoutineVm::new(TestHost::default());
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
    body_li: vec![raise("57014", "canceling statement due to user request")],
    handler_li: vec![handler(
      HandlerKind::Exit,
      ExceptionWhen::CatchAll,
      block(vec![exec("swallowed")]),
    )],
  };
  let mut vm = RoutineVm::new(TestHost::default());
  assert!(matches!(
    block_on(vm.run(&cancelled)),
    Err(Error::Raised(_))
  ));
  assert!(SqlClass::new("").is_none());
}

#[test]
fn rethrow_escapes_the_own_handler_to_the_outer_block() {
  let inner = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![raise("22012", "division by zero")],
    handler_li: vec![handler(
      HandlerKind::Exit,
      ExceptionWhen::CatchAll,
      block(vec![RoutineStmt::Rethrow]),
    )],
  };
  let outer = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![RoutineStmt::Block(Box::new(inner))],
    handler_li: vec![handler(
      HandlerKind::Exit,
      ExceptionWhen::CatchAll,
      block(vec![exec("outer")]),
    )],
  };
  let mut vm = RoutineVm::new(TestHost::default());
  block_on(vm.run(&outer)).expect("outer handler catches the re-raised condition");
  assert_eq!(vm.host().count("outer"), 1);
  assert_eq!(vm.host().savepoint_depth(), 0);
}

#[test]
fn cursor_fetch_updates_found_and_target() {
  let host = TestHost::with_row_li(vec![vec![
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
    vm.host().exec_li[0].1,
    vec![OwnedDatum::Int8(1), OwnedDatum::Text("x".into())]
  );
  assert_eq!(vm.host().exec_li[1].1, vm.host().exec_li[0].1);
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
  let host = TestHost::with_row_li(vec![vec![OwnedDatum::Int8(1), OwnedDatum::Int8(2)]]);
  let mut vm = RoutineVm::new(host);
  vm.scope_mut()
    .declare("only", VarValue::Scalar(OwnedDatum::Null), false, false)
    .expect("target declaration succeeds");
  assert_eq!(
    block_on(vm.run(&body)),
    Err(Error::RowWidth { got: 2, want: 1 })
  );
  assert!(vm.host().closed_li.contains(&"SELECT 1, 2".to_owned()));

  let mut vm = RoutineVm::new(TestHost::default());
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
fn execute_into_without_a_row_assigns_null() {
  let body = block(vec![RoutineStmt::Execute(Box::new(ExecuteStmt {
    source: SqlSource::Static("SELECT missing".into()),
    arg_li: Vec::new(),
    into_li: vec![RoutinePlace::Variable("v".into())],
    strict: false,
  }))]);
  let mut vm = RoutineVm::new(TestHost::default());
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
    body_li: vec![raise("22P02", "invalid text representation")],
    handler_li: vec![handler(
      HandlerKind::Exit,
      ExceptionWhen::SqlState(state("22000")),
      block(vec![exec("caught")]),
    )],
  };
  let mut vm = RoutineVm::new(TestHost::default());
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
    body_li: vec![raise("57014", "canceling statement due to user request")],
    handler_li: vec![handler(
      HandlerKind::Exit,
      ExceptionWhen::SqlState(state("57000")),
      block(vec![exec("swallowed")]),
    )],
  };
  let mut vm = RoutineVm::new(TestHost::default());
  assert!(matches!(block_on(vm.run(&body)), Err(Error::Raised(_))));
  assert_eq!(vm.host().count("swallowed"), 0);
}
