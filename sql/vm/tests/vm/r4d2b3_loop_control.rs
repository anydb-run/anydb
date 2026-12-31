//! Loop, `EXIT` / `CONTINUE` / `RETURN` control flow and expression
//! propagation inside loops (split from `control_flow_test.rs`).

use anydb_base::OwnedDatum;
use anydb_sql_vm::{
  ArithOp, AssignStmt, CompareOp, Error, ForStmt, IfBranch, IfStmt, LogicalOp, RepeatStmt,
  ReturnRecordStmt, RoutineBlock, RoutineExpr, RoutineOutput, RoutinePlace, RoutineStmt, RoutineVm,
  VarValue, WhileStmt,
};

use crate::support::{TestHost, block, block_on, equal, exec, int, var};

fn add(left: RoutineExpr, right: RoutineExpr) -> RoutineExpr {
  RoutineExpr::Arithmetic {
    op: ArithOp::Add,
    left: Box::new(left),
    right: Box::new(right),
  }
}

fn for_loop(
  label: Option<&str>,
  name: &str,
  from: i64,
  to: i64,
  body: RoutineBlock,
) -> RoutineStmt {
  RoutineStmt::For(Box::new(ForStmt {
    label: label.map(Into::into),
    var: name.into(),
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

  let mut vm = RoutineVm::new(TestHost::default());
  vm.scope_mut()
    .declare("n", VarValue::Scalar(OwnedDatum::Int8(0)), false, false)
    .expect("counter declaration succeeds");
  assert_eq!(
    block_on(Box::pin(vm.run(&body))).expect("loop terminates"),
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

  let mut vm = RoutineVm::new(TestHost::default());
  block_on(Box::pin(vm.run(&outer))).expect("nested loops terminate");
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

  let mut vm = RoutineVm::new(TestHost::default());
  vm.scope_mut()
    .declare("i", VarValue::Scalar(OwnedDatum::Int8(0)), false, false)
    .expect("counter declaration succeeds");
  block_on(Box::pin(vm.run(&body))).expect("while loop terminates");
  assert_eq!(
    vm.scope().lookup("i"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(3)))
  );
  assert_eq!(vm.host().count("step"), 3);
}

#[test]
fn repeat_tests_the_condition_after_each_iteration() {
  let body = block(vec![RoutineStmt::Repeat(Box::new(RepeatStmt {
    label: None,
    body: Box::new(block(vec![
      RoutineStmt::Assign(Box::new(AssignStmt {
        place: RoutinePlace::Variable("i".into()),
        value: add(var("i"), int(1)),
      })),
      RoutineStmt::If(Box::new(IfStmt {
        branch_li: vec![IfBranch {
          condition: equal(var("i"), int(2)),
          body: Box::new(block(vec![RoutineStmt::Continue { label: None }])),
        }],
        else_block: None,
      })),
      RoutineStmt::Assign(Box::new(AssignStmt {
        place: RoutinePlace::Variable("n".into()),
        value: add(var("n"), int(1)),
      })),
    ])),
    until: RoutineExpr::Compare {
      op: CompareOp::Gt,
      left: Box::new(var("i")),
      right: Box::new(int(2)),
    },
  }))]);
  let mut vm = RoutineVm::new(TestHost::default());
  vm.scope_mut()
    .declare("i", VarValue::Scalar(OwnedDatum::Int8(0)), false, false)
    .expect("counter declaration succeeds");
  vm.scope_mut()
    .declare("n", VarValue::Scalar(OwnedDatum::Int8(0)), false, false)
    .expect("counter declaration succeeds");
  block_on(Box::pin(vm.run(&body))).expect("repeat loop terminates");
  assert_eq!(
    vm.scope().lookup("i"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(3)))
  );
  assert_eq!(
    vm.scope().lookup("n"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(2)))
  );
}

#[test]
fn return_stops_the_routine() {
  let body = block(vec![
    exec("before"),
    RoutineStmt::Return(Some(Box::new(int(5)))),
    exec("after"),
  ]);
  let mut vm = RoutineVm::new(TestHost::default());
  assert_eq!(
    block_on(Box::pin(vm.run(&body))),
    Ok(RoutineOutput::Scalar(OwnedDatum::Int8(5)))
  );
  assert_eq!(vm.host().count("before"), 1);
  assert_eq!(vm.host().count("after"), 0);
}

#[test]
fn loop_control_outside_a_loop_is_rejected() {
  let mut vm = RoutineVm::new(TestHost::default());
  assert_eq!(
    block_on(Box::pin(
      vm.run(&block(vec![RoutineStmt::Exit { label: None }]))
    )),
    Err(Error::ControlOutsideLoop)
  );
  assert_eq!(
    block_on(Box::pin(vm.run(&block(vec![RoutineStmt::Continue {
      label: Some("missing".into()),
    }])))),
    Err(Error::UndefinedLabel("missing".into()))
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
  let mut vm = RoutineVm::new(TestHost::default());
  vm.scope_mut()
    .declare("n", VarValue::Scalar(OwnedDatum::Int8(0)), false, false)
    .expect("counter declaration succeeds");
  block_on(Box::pin(vm.run(&body))).expect("boundary loop terminates");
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
  let mut vm = RoutineVm::new(TestHost::default());
  vm.scope_mut()
    .declare("x", VarValue::Scalar(OwnedDatum::Int8(0)), false, false)
    .expect("x declaration succeeds");
  vm.scope_mut()
    .declare("n", VarValue::Scalar(OwnedDatum::Int8(0)), false, false)
    .expect("n declaration succeeds");
  block_on(Box::pin(vm.run(&body))).expect("guard prevents division by zero");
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
  let mut vm = RoutineVm::new(TestHost::default());
  vm.scope_mut()
    .declare("s", VarValue::Scalar(OwnedDatum::Int4(0)), false, false)
    .expect("s declaration succeeds");
  block_on(Box::pin(vm.run(&body))).expect("mixed width arithmetic succeeds");
  assert_eq!(
    vm.scope().lookup("s"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(55)))
  );
}

#[test]
fn return_record_stops_the_routine() {
  let body = block(vec![
    RoutineStmt::ReturnRecord(Box::new(ReturnRecordStmt {
      field_li: vec![int(3)],
    })),
    exec("after"),
  ]);
  let mut vm = RoutineVm::new(TestHost::default());
  assert_eq!(
    block_on(Box::pin(vm.run(&body))).expect("RETURN RECORD succeeds"),
    RoutineOutput::Record(vec![OwnedDatum::Int8(3)])
  );
  assert_eq!(vm.host().count("after"), 0);
}
