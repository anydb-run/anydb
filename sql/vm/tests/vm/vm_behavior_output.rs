//! Routine VM behavior: dynamic SQL, transactions, diagnostics and output.

use anydb_base::OwnedDatum;
use anydb_sql_dialect::OracleDialect;
use anydb_sql_vm::{
  AssignStmt, CallCfg, DEFAULT_MAX_CALL_DEPTH, DiagField, Error, ExceptionWhen, ExecuteStmt,
  GetDiagStmt, HandlerKind, HostExpr, HostOp, IfBranch, IfStmt, LogicalOp, RaiseFormat, RaiseLevel,
  RaiseStmt, ReturnQueryStmt, ReturnRecordStmt, RoutineBlock, RoutineExpr, RoutineOutput,
  RoutinePlace, RoutineStmt, RoutineVm, SqlSource, SqlState, VarKind, VarValue,
};
use hio_sync::AbortSource;

use crate::support::{
  TestHost, bind, block, block_on, equal, exec, handler, int, raise, text, text_value, var,
};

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
    block_on(Box::pin(vm.run(&set_body))).expect("RETURN NEXT succeeds"),
    RoutineOutput::Set(vec![vec![OwnedDatum::Int8(1)], vec![OwnedDatum::Int8(2)]])
  );

  let record_body = block(vec![RoutineStmt::ReturnRecord(Box::new(
    ReturnRecordStmt {
      field_li: vec![int(3), text("r")],
    },
  ))]);
  let mut vm = RoutineVm::new(TestHost::default());
  assert_eq!(
    block_on(Box::pin(vm.run(&record_body))).expect("RETURN RECORD succeeds"),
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
    block_on(Box::pin(vm.run(&query_body))).expect("RETURN QUERY succeeds"),
    RoutineOutput::Set(vec![vec![OwnedDatum::Int8(1)], vec![OwnedDatum::Int8(2)]])
  );
  assert_eq!(vm.host().closed_li, vec!["SELECT rows".to_owned()]);
}

#[test]
fn transaction_control_reaches_the_host() {
  let body = block(vec![RoutineStmt::Commit, RoutineStmt::Rollback]);
  let mut vm = RoutineVm::new(TestHost::default());
  block_on(Box::pin(vm.run(&body))).expect("transaction control succeeds");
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
      anydb_sql_vm::DeclareStmt {
        name: "oid".into(),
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
          (DiagField::RoutineOid, RoutinePlace::Variable("oid".into())),
        ],
      })),
      RoutineStmt::Execute(Box::new(ExecuteStmt {
        source: SqlSource::Static("diag".into()),
        arg_li: vec![var("msg"), var("state"), var("oid")],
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
  let mut vm = RoutineVm::new(TestHost::default()).with_call_cfg(CallCfg {
    routine_oid: 4242,
    ..CallCfg::default()
  });
  block_on(Box::pin(vm.run(&body))).expect("handler reads the diagnostics area");
  assert_eq!(
    vm.host().exec_li[0].1,
    vec![
      text_value("division by zero"),
      text_value("22012"),
      OwnedDatum::Oid(4242)
    ]
  );
}

#[test]
fn return_query_enforces_the_output_row_budget_and_closes_the_cursor() {
  let body = block(vec![RoutineStmt::ReturnQuery(Box::new(ReturnQueryStmt {
    source: SqlSource::Static("SELECT rows".into()),
    arg_li: Vec::new(),
  }))]);
  let mut vm = RoutineVm::new(TestHost::with_row_li(vec![
    vec![OwnedDatum::Int8(1)],
    vec![OwnedDatum::Int8(2)],
  ]));
  vm.set_max_output_row(1);
  let err = block_on(Box::pin(vm.run(&body))).expect_err("second row exceeds the budget");
  assert_eq!(err, Error::OutputLimit);
  assert_eq!(err.sqlstate(), Some(SqlState::PROGRAM_LIMIT_EXCEEDED));
  assert_eq!(vm.host().closed_li, vec!["SELECT rows".to_owned()]);
}

#[test]
fn return_query_checkpoints_every_row() {
  let source = AbortSource::new();
  let token = source.token();
  let host = TestHost {
    abort_after: Some(2),
    abort_source: Some(source),
    ..TestHost::with_row_li(vec![vec![OwnedDatum::Int8(1)]])
  };
  let body = block(vec![RoutineStmt::ReturnQuery(Box::new(ReturnQueryStmt {
    source: SqlSource::Static("SELECT rows".into()),
    arg_li: Vec::new(),
  }))]);
  let mut vm = RoutineVm::new(host).with_abort(token);
  let err = block_on(Box::pin(vm.run(&body))).expect_err("row loop observes the cancellation");
  assert_eq!(err, Error::Canceled);
  assert_eq!(vm.host().closed_li, vec!["SELECT rows".to_owned()]);
}

#[test]
fn call_depth_is_bounded_before_execution() {
  let body = block(vec![exec("too-deep")]);
  let mut vm = RoutineVm::new(TestHost::default()).with_call_cfg(CallCfg {
    depth: DEFAULT_MAX_CALL_DEPTH + 1,
    ..CallCfg::default()
  });
  let err = block_on(Box::pin(vm.run(&body))).expect_err("depth beyond the limit is rejected");
  assert_eq!(err, Error::DepthLimit);
  assert_eq!(vm.host().count("too-deep"), 0);

  let mut vm = RoutineVm::new(TestHost::default()).with_call_cfg(CallCfg {
    depth: DEFAULT_MAX_CALL_DEPTH,
    ..CallCfg::default()
  });
  block_on(Box::pin(vm.run(&body))).expect("depth at the limit is accepted");
}

#[test]
fn fatal_unwind_error_supersedes_the_original_failure() {
  let body = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![raise("22012", "original failure")],
    handler_li: vec![handler(
      HandlerKind::Exit,
      ExceptionWhen::CatchAll,
      block(Vec::new()),
    )],
  };
  let host = TestHost {
    fail_rollback: true,
    ..TestHost::default()
  };
  let mut vm = RoutineVm::new(host);
  let err = block_on(Box::pin(vm.run(&body))).expect_err("rollback failure is fatal");
  assert!(matches!(err, Error::Host(_)));
  assert_eq!(err.to_string(), "host error XX000: rollback failed");
  assert_eq!(vm.scope().depth(), 1);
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
  block_on(Box::pin(vm.run(&body))).expect("warning is delivered");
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
  block_on(Box::pin(vm.run(&body))).expect("Oracle branch succeeds");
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
  bind(&mut vm, "hit");
  block_on(Box::pin(vm.run(&body))).expect("nested FOUND and host expression succeed");
  assert!(vm.found());
  assert_eq!(
    vm.scope().lookup("hit"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(1)))
  );
}
