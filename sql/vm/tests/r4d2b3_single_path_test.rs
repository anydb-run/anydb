//! r4d2b3 regression: the crate has one expression evaluation path and the
//! one-based subscript guard holds on it, both pure and host-driven.

pub mod support;

use anydb_base::OwnedDatum;
use anydb_sql_vm::{
  ArithOp, AssignStmt, CaseWhen, CompareOp, Diagnostic, Error, EvalPolicy, HostExpr, HostOp,
  LogicalOp, RecordValue, Result, RoutineExpr, RoutineHostSpi, RoutineOutput, RoutinePlace,
  RoutineStmt, RoutineVm, TruthValue, VarScope, VarValue,
};
use support::{TestCursor, TestHost, block, block_on, int, text, var};

fn indexed(name: &str, position: i64) -> RoutineExpr {
  RoutineExpr::Index {
    base: Box::new(var(name)),
    index: Box::new(RoutineExpr::Constant(OwnedDatum::Int8(position))),
  }
}

fn array_scope() -> VarScope {
  let mut scope = VarScope::new();
  scope
    .declare(
      "a",
      VarValue::Array(vec![OwnedDatum::Int8(10), OwnedDatum::Int8(20)]),
      false,
      false,
    )
    .expect("array declaration succeeds");
  scope
}

#[test]
fn one_based_subscript_reads_the_first_element_at_one() {
  let scope = array_scope();
  assert_eq!(indexed("a", 1).eval(&scope), Ok(OwnedDatum::Int8(10)));
  assert_eq!(indexed("a", 2).eval(&scope), Ok(OwnedDatum::Int8(20)));
}

#[test]
fn one_based_subscript_rejects_zero_negative_and_far_position() {
  let scope = array_scope();
  assert_eq!(indexed("a", 0).eval(&scope), Err(Error::BadPlace));
  assert_eq!(indexed("a", -1).eval(&scope), Err(Error::BadPlace));
  assert_eq!(indexed("a", i64::MIN).eval(&scope), Err(Error::BadPlace));
  assert_eq!(indexed("a", i64::MAX).eval(&scope), Err(Error::BadPlace));
}

#[test]
fn one_based_subscript_reaches_record_element_by_position() {
  let mut scope = VarScope::new();
  scope
    .declare("r", VarValue::Record(record_with_pair()), false, false)
    .expect("record declaration succeeds");
  assert_eq!(indexed("r", 1).eval(&scope), Ok(OwnedDatum::Int8(10)));
  assert_eq!(indexed("r", 3).eval(&scope), Err(Error::BadPlace));
}

fn record_with_pair() -> RecordValue {
  let mut record = RecordValue::all_null(vec!["id".into(), "name".into()]);
  record.item_li[0] = OwnedDatum::Int8(10);
  record
}

#[test]
fn vm_path_applies_the_same_one_based_guard() {
  let good = block(vec![RoutineStmt::Return(Some(Box::new(indexed("a", 1))))]);
  let mut vm = RoutineVm::new(TestHost::default());
  vm.scope_mut()
    .declare(
      "a",
      VarValue::Array(vec![OwnedDatum::Int8(10), OwnedDatum::Int8(20)]),
      false,
      false,
    )
    .expect("array declaration succeeds");
  assert_eq!(
    block_on(vm.run(&good)).expect("one-based read succeeds"),
    RoutineOutput::Scalar(OwnedDatum::Int8(10))
  );

  let zero = block(vec![RoutineStmt::Return(Some(Box::new(indexed("a", 0))))]);
  let mut vm = RoutineVm::new(TestHost::default());
  vm.scope_mut()
    .declare(
      "a",
      VarValue::Array(vec![OwnedDatum::Int8(10), OwnedDatum::Int8(20)]),
      false,
      false,
    )
    .expect("array declaration succeeds");
  assert_eq!(block_on(vm.run(&zero)), Err(Error::BadPlace));
}

fn parity_expr() -> RoutineExpr {
  RoutineExpr::Case {
    operand: None,
    when_li: vec![CaseWhen {
      when: RoutineExpr::Logical {
        op: LogicalOp::And,
        left: Box::new(RoutineExpr::Compare {
          op: CompareOp::Eq,
          left: Box::new(var("x")),
          right: Box::new(int(1)),
        }),
        right: Box::new(RoutineExpr::IsTruth {
          expr: Box::new(var("flag")),
          expected: TruthValue::True,
          negated: false,
        }),
      },
      then: RoutineExpr::Concat {
        left: Box::new(text("a")),
        right: Box::new(text("b")),
      },
    }],
    else_expr: Some(Box::new(RoutineExpr::Arithmetic {
      op: ArithOp::Add,
      left: Box::new(int(40)),
      right: Box::new(int(2)),
    })),
  }
}

#[test]
fn pure_path_agrees_with_the_vm_path() {
  let mut scope = VarScope::new();
  scope
    .declare("x", VarValue::Scalar(OwnedDatum::Int8(1)), false, false)
    .expect("x declaration succeeds");
  scope
    .declare(
      "flag",
      VarValue::Scalar(OwnedDatum::Bool(true)),
      false,
      false,
    )
    .expect("flag declaration succeeds");
  assert_eq!(
    parity_expr().eval_with(&scope, EvalPolicy::PG, 0),
    Ok(OwnedDatum::Text("ab".into()))
  );

  let body = block(vec![RoutineStmt::Assign(Box::new(AssignStmt {
    place: RoutinePlace::Variable("out".into()),
    value: parity_expr(),
  }))]);
  let mut vm = RoutineVm::new(TestHost::default());
  vm.scope_mut()
    .declare("x", VarValue::Scalar(OwnedDatum::Int8(1)), false, false)
    .expect("x declaration succeeds");
  vm.scope_mut()
    .declare(
      "flag",
      VarValue::Scalar(OwnedDatum::Bool(true)),
      false,
      false,
    )
    .expect("flag declaration succeeds");
  vm.scope_mut()
    .declare("out", VarValue::Scalar(OwnedDatum::Null), false, false)
    .expect("out declaration succeeds");
  block_on(vm.run(&body)).expect("vm path succeeds");
  assert_eq!(
    vm.scope().lookup("out"),
    Some(&VarValue::Scalar(OwnedDatum::Text("ab".into())))
  );

  // The false arm takes `ELSE` on both paths too.
  scope
    .assign_value("x", VarValue::Scalar(OwnedDatum::Int8(2)))
    .expect("reassign succeeds");
  assert_eq!(
    parity_expr().eval_with(&scope, EvalPolicy::PG, 0),
    Ok(OwnedDatum::Int8(42))
  );
}

#[test]
fn pure_path_rejects_host_expression_before_its_argument_list() {
  let scope = VarScope::new();
  let expr = RoutineExpr::HostExpr(Box::new(HostExpr {
    op: HostOp::Sql("select 1".into()),
    // An undefined variable inside the argument list must never surface:
    // the pure driver refuses the host expression itself.
    arg_li: vec![var("missing")],
  }));
  assert_eq!(expr.eval(&scope), Err(Error::HostExprNeedsHost));
  assert_eq!(
    RoutineExpr::Found.eval(&scope),
    Err(Error::HostExprNeedsHost)
  );
}

#[test]
fn vm_path_feeds_host_expression_argument_before_the_operation() {
  // The inner host operation has no argument; the outer one receives the
  // inner result, so the engine must suspend once per operation and resume
  // with each supplied value.
  let expr = RoutineExpr::HostExpr(Box::new(HostExpr {
    op: HostOp::Sql("outer".into()),
    arg_li: vec![RoutineExpr::HostExpr(Box::new(HostExpr {
      op: HostOp::Sql("inner".into()),
      arg_li: Vec::new(),
    }))],
  }));
  let body = block(vec![RoutineStmt::Assign(Box::new(AssignStmt {
    place: RoutinePlace::Variable("out".into()),
    value: expr,
  }))]);
  let mut vm = RoutineVm::new(ProbeHost::default());
  vm.scope_mut()
    .declare("out", VarValue::Scalar(OwnedDatum::Null), false, false)
    .expect("out declaration succeeds");
  block_on(vm.run(&body)).expect("nested host expression succeeds");
  assert_eq!(
    vm.scope().lookup("out"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(5)))
  );
  assert_eq!(vm.host().call_li.len(), 2);
  assert_eq!(
    vm.host().call_li[0].0,
    format!("{:?}", HostOp::Sql("inner".into()))
  );
  assert!(vm.host().call_li[0].1.is_empty());
  assert_eq!(
    vm.host().call_li[1].0,
    format!("{:?}", HostOp::Sql("outer".into()))
  );
  assert_eq!(vm.host().call_li[1].1, vec![OwnedDatum::Int8(5)]);
}

#[test]
fn vm_path_evaluates_host_argument_in_source_order() {
  let expr = RoutineExpr::HostExpr(Box::new(HostExpr {
    op: HostOp::Sql("format".into()),
    arg_li: vec![int(1), var("v")],
  }));
  let body = block(vec![RoutineStmt::Assign(Box::new(AssignStmt {
    place: RoutinePlace::Variable("out".into()),
    value: expr,
  }))]);
  let mut vm = RoutineVm::new(ProbeHost::default());
  vm.scope_mut()
    .declare("v", VarValue::Scalar(OwnedDatum::Int8(7)), false, false)
    .expect("v declaration succeeds");
  vm.scope_mut()
    .declare("out", VarValue::Scalar(OwnedDatum::Null), false, false)
    .expect("out declaration succeeds");
  block_on(vm.run(&body)).expect("host expression succeeds");
  assert_eq!(vm.host().call_li.len(), 1);
  assert_eq!(
    vm.host().call_li[0].1,
    vec![OwnedDatum::Int8(1), OwnedDatum::Int8(7)]
  );
}

fn nested_negate(depth: u16) -> RoutineExpr {
  let mut expr = int(1);
  for _ in 0..depth {
    expr = RoutineExpr::Negate(Box::new(expr));
  }
  expr
}

#[test]
fn deep_expression_hits_the_depth_limit_on_each_path() {
  let scope = VarScope::new();
  let expr = nested_negate(80);
  assert_eq!(expr.eval(&scope), Err(Error::DepthLimit));

  let body = block(vec![RoutineStmt::Return(Some(Box::new(expr)))]);
  let mut vm = RoutineVm::new(TestHost::default());
  assert_eq!(block_on(vm.run(&body)), Err(Error::DepthLimit));
}

/// Host that records every delegated operation for assertion.
#[derive(Default)]
struct ProbeHost {
  call_li: Vec<(String, Vec<OwnedDatum>)>,
}

impl RoutineHostSpi for ProbeHost {
  type Cursor = TestCursor;
  type Plan = u32;

  async fn prepare(&mut self, _sql: &str, _arg_li: &[OwnedDatum]) -> Result<Self::Plan> {
    Ok(0)
  }

  async fn exec_plan(&mut self, _plan: &Self::Plan) -> Result<u64> {
    Ok(0)
  }

  async fn open_cursor_plan(&mut self, _plan: Self::Plan) -> Result<Self::Cursor> {
    Err(Error::TypeMismatch)
  }

  async fn eval_host_op(&mut self, op: &HostOp, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    self.call_li.push((format!("{op:?}"), arg_li.to_vec()));
    Ok(OwnedDatum::Int8(5))
  }

  async fn emit_notice(&mut self, _diagnostic: Diagnostic) -> Result<()> {
    Ok(())
  }

  async fn exec_sql(&mut self, _sql: &str, _arg_li: &[OwnedDatum]) -> Result<u64> {
    Ok(0)
  }

  async fn open_cursor(&mut self, _sql: &str, _arg_li: &[OwnedDatum]) -> Result<Self::Cursor> {
    Err(Error::TypeMismatch)
  }

  async fn close_cursor(&mut self, _cursor: Self::Cursor) -> Result<()> {
    Ok(())
  }

  async fn push_savepoint(&mut self) -> Result<()> {
    Ok(())
  }

  async fn release_savepoint(&mut self) -> Result<()> {
    Ok(())
  }

  async fn rollback_savepoint(&mut self) -> Result<()> {
    Ok(())
  }

  fn savepoint_depth(&self) -> usize {
    0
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
