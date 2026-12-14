//! Typed host operations, iterative argument evaluation and trigger returns.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::OwnedDatum;
use anydb_sql_dialect::PgDialect;
use anydb_sql_vm::{
  ArithOp, AssignStmt, Error, HostExpr, HostOp, HostOpStmt, Result, RoutineBlock, RoutineCursorSpi,
  RoutineExpr, RoutineHostSpi, RoutineOutput, RoutinePlace, RoutineStmt, RoutineVm,
  TriggerEventKind, TriggerImage, VarValue,
};
use hipstr::LocalHipStr;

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

struct TestCursor;

impl RoutineCursorSpi for TestCursor {
  fn col_name_li(&self) -> &[LocalHipStr<'static>] {
    &[]
  }

  async fn next_row(&mut self) -> Result<Option<Vec<OwnedDatum>>> {
    Ok(None)
  }

  fn row_count(&self) -> u64 {
    0
  }
}

#[derive(Default)]
struct TestHost {
  eval_li: Vec<(HostOp, Vec<OwnedDatum>)>,
  exec_cnt: usize,
}

impl RoutineHostSpi for TestHost {
  type Cursor = TestCursor;
  type Plan = ();

  async fn prepare(&mut self, _sql: &str, _arg_li: &[OwnedDatum]) -> Result<()> {
    Ok(())
  }

  async fn exec_plan(&mut self, _plan: &()) -> Result<u64> {
    Ok(0)
  }

  async fn open_cursor_plan(&mut self, _plan: ()) -> Result<Self::Cursor> {
    Ok(TestCursor)
  }

  async fn exec_sql(&mut self, _sql: &str, _arg_li: &[OwnedDatum]) -> Result<u64> {
    Ok(0)
  }

  async fn open_cursor(&mut self, _sql: &str, _arg_li: &[OwnedDatum]) -> Result<Self::Cursor> {
    Ok(TestCursor)
  }

  async fn close_cursor(&mut self, _cursor: Self::Cursor) -> Result<()> {
    Ok(())
  }

  async fn eval_host_op(&mut self, op: &HostOp, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    self.eval_li.push((op.clone(), arg_li.to_vec()));
    match op {
      HostOp::TriggerEvent(TriggerEventKind::Inserting) => Ok(OwnedDatum::Bool(true)),
      HostOp::TriggerEvent(TriggerEventKind::Updating | TriggerEventKind::Deleting) => {
        Ok(OwnedDatum::Bool(false))
      }
      HostOp::Sql(sql) if sql.as_str() == "increment" => {
        Ok(OwnedDatum::Int8(sum(arg_li).saturating_add(1)))
      }
      HostOp::Sql(_) => Ok(OwnedDatum::Int8(sum(arg_li))),
      _ => Ok(OwnedDatum::Null),
    }
  }

  async fn exec_host_op(&mut self, op: &HostOp, _arg_li: &[OwnedDatum]) -> Result<Vec<OwnedDatum>> {
    self.exec_cnt += 1;
    match op {
      HostOp::Call { .. } => Ok(vec![OwnedDatum::Int8(1), OwnedDatum::Int8(2)]),
      _ => Ok(Vec::new()),
    }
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

  async fn emit_notice(&mut self, _diagnostic: anydb_sql_vm::Diagnostic) -> Result<()> {
    Ok(())
  }

  async fn checkpoint(&mut self) -> Result<()> {
    Ok(())
  }
}

fn sum(arg_li: &[OwnedDatum]) -> i64 {
  arg_li
    .iter()
    .map(|value| match value {
      OwnedDatum::Int8(value) => *value,
      _ => 0,
    })
    .sum()
}

fn int(value: i64) -> RoutineExpr {
  RoutineExpr::Constant(OwnedDatum::Int8(value))
}

fn host_expr(op: HostOp, arg_li: Vec<RoutineExpr>) -> RoutineExpr {
  RoutineExpr::HostExpr(Box::new(HostExpr { op, arg_li }))
}

fn block(body_li: Vec<RoutineStmt>) -> RoutineBlock {
  RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li,
    handler_li: Vec::new(),
  }
}

fn bind(vm: &mut RoutineVm<TestHost, PgDialect>, name: &str) {
  vm.scope_mut()
    .declare(
      LocalHipStr::from(name.to_owned()),
      VarValue::Scalar(OwnedDatum::Null),
      false,
      false,
    )
    .expect("root binding");
}

fn assign(name: &str, value: RoutineExpr) -> RoutineStmt {
  RoutineStmt::Assign(Box::new(AssignStmt {
    place: RoutinePlace::Variable(LocalHipStr::from(name.to_owned())),
    value,
  }))
}

#[test]
fn host_arguments_are_evaluated_before_the_operation() {
  let value = host_expr(
    HostOp::Sql("sum".into()),
    vec![
      int(1),
      RoutineExpr::Arithmetic {
        op: ArithOp::Add,
        left: Box::new(int(2)),
        right: Box::new(int(3)),
      },
      host_expr(HostOp::Sql("inner".into()), vec![int(4)]),
    ],
  );
  let routine = block(vec![assign("v", value)]);
  let mut vm = RoutineVm::new(TestHost::default());
  bind(&mut vm, "v");
  block_on(vm.run(&routine)).expect("host expression runs");
  assert_eq!(
    vm.scope().lookup("v"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(10)))
  );
  let (op, arg_li) = vm.host().eval_li.last().expect("outer host call");
  assert_eq!(op, &HostOp::Sql("sum".into()));
  assert_eq!(
    arg_li,
    &[
      OwnedDatum::Int8(1),
      OwnedDatum::Int8(5),
      OwnedDatum::Int8(4)
    ]
  );
}

#[test]
fn deeply_nested_host_expressions_stay_on_the_explicit_stack() {
  let mut value = int(1);
  for _ in 0..60 {
    value = host_expr(HostOp::Sql("increment".into()), vec![value]);
  }
  let routine = block(vec![assign("v", value)]);
  let mut vm = RoutineVm::new(TestHost::default());
  bind(&mut vm, "v");
  block_on(vm.run(&routine)).expect("nested host expressions run");
  assert_eq!(
    vm.scope().lookup("v"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(61)))
  );
}

#[test]
fn many_host_arguments_do_not_recurse() {
  let arg_li = (0..4096).map(int).collect();
  let routine = block(vec![assign(
    "v",
    host_expr(HostOp::Sql("sum".into()), arg_li),
  )]);
  let mut vm = RoutineVm::new(TestHost::default());
  bind(&mut vm, "v");
  block_on(vm.run(&routine)).expect("wide argument list runs");
  let expected = (0..4096_i64).sum::<i64>();
  assert_eq!(
    vm.scope().lookup("v"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(expected)))
  );
}

#[test]
fn trigger_event_operations_reach_the_host_typed() {
  let routine = block(vec![RoutineStmt::Return(Some(Box::new(host_expr(
    HostOp::TriggerEvent(TriggerEventKind::Inserting),
    Vec::new(),
  ))))]);
  let mut vm = RoutineVm::new(TestHost::default());
  assert_eq!(
    block_on(vm.run(&routine)).expect("trigger event runs"),
    RoutineOutput::Scalar(OwnedDatum::Bool(true))
  );
  assert_eq!(
    vm.host().eval_li[0].0,
    HostOp::TriggerEvent(TriggerEventKind::Inserting)
  );
}

#[test]
fn trigger_return_images_use_typed_output() {
  let routine = block(vec![RoutineStmt::ReturnTrigger(TriggerImage::New)]);
  let mut vm = RoutineVm::new(TestHost::default());
  assert_eq!(
    block_on(vm.run(&routine)).expect("return new runs"),
    RoutineOutput::TriggerNew
  );

  let routine = block(vec![RoutineStmt::ReturnTrigger(TriggerImage::Old)]);
  let mut vm = RoutineVm::new(TestHost::default());
  assert_eq!(
    block_on(vm.run(&routine)).expect("return old runs"),
    RoutineOutput::TriggerOld
  );
}

#[test]
fn multi_value_host_operation_fills_every_target() {
  let routine = block(vec![
    RoutineStmt::HostOp(Box::new(HostOpStmt {
      op: HostOp::Call {
        name: "package_call".into(),
        has_out: true,
      },
      arg_li: Vec::new(),
      into_li: vec![
        RoutinePlace::Variable("a".into()),
        RoutinePlace::Variable("b".into()),
      ],
    })),
    RoutineStmt::Return(Some(Box::new(RoutineExpr::Variable("a".into())))),
  ]);
  let mut vm = RoutineVm::new(TestHost::default());
  bind(&mut vm, "a");
  bind(&mut vm, "b");
  assert_eq!(
    block_on(vm.run(&routine)).expect("multi-value host op runs"),
    RoutineOutput::Scalar(OwnedDatum::Int8(1))
  );
  assert_eq!(
    vm.scope().lookup("b"),
    Some(&VarValue::Scalar(OwnedDatum::Int8(2)))
  );
  assert_eq!(vm.host().exec_cnt, 1);
}

#[test]
fn multi_value_width_mismatch_is_rejected() {
  let routine = block(vec![RoutineStmt::HostOp(Box::new(HostOpStmt {
    op: HostOp::Call {
      name: "package_call".into(),
      has_out: true,
    },
    arg_li: Vec::new(),
    into_li: vec![RoutinePlace::Variable("a".into())],
  }))]);
  let mut vm = RoutineVm::new(TestHost::default());
  bind(&mut vm, "a");
  assert!(matches!(
    block_on(vm.run(&routine)),
    Err(Error::RowWidth { got: 2, want: 1 })
  ));
}

#[test]
fn mutable_host_reference_delegates_without_an_adapter() {
  let routine = block(vec![RoutineStmt::HostOp(Box::new(HostOpStmt {
    op: HostOp::Call {
      name: "package_call".into(),
      has_out: true,
    },
    arg_li: Vec::new(),
    into_li: Vec::new(),
  }))]);
  let mut host = TestHost::default();
  {
    let mut vm = RoutineVm::new(&mut host);
    assert_eq!(
      block_on(vm.run(&routine)).expect("borrowed host runs the VM"),
      RoutineOutput::Void
    );
  }
  assert_eq!(host.exec_cnt, 1);
}
