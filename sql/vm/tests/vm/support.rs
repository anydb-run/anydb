//! Shared routine VM test harness.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::OwnedDatum;
use anydb_sql_dialect::SqlDialect;
use anydb_sql_vm::{
  CompareOp, Diagnostic, Error, ExceptionHandler, ExceptionWhen, ExecuteStmt, FetchCursorStmt,
  HandlerKind, HostOp, OpenCursorStmt, RaiseStmt, Result, RoutineBlock, RoutineCursorSpi,
  RoutineExpr, RoutineHostSpi, RoutinePlace, RoutineStmt, RoutineVm, SqlClass, SqlSource, SqlState,
  VarValue,
};
use hio_sync::AbortSource;

pub fn bind<H: RoutineHostSpi, D: SqlDialect>(vm: &mut RoutineVm<H, D>, name: &'static str) {
  vm.scope_mut()
    .declare(name, VarValue::Scalar(OwnedDatum::Null), false, false)
    .expect("target declaration succeeds");
}

pub fn state(code: &str) -> SqlState {
  SqlState::new(code).expect("valid test SQLSTATE")
}

pub fn class(code: &str) -> SqlClass {
  SqlClass::new(code).expect("valid test SQLSTATE class")
}

pub fn block_on<F: Future>(future: F) -> F::Output {
  let mut future = pin!(future);
  let mut context = Context::from_waker(Waker::noop());
  loop {
    match future.as_mut().poll(&mut context) {
      Poll::Ready(value) => return value,
      Poll::Pending => {}
    }
  }
}

#[derive(Default)]
pub struct TestCursor {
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
pub struct TestHost {
  pub row_li: Vec<Vec<OwnedDatum>>,
  pub exec_li: Vec<(String, Vec<OwnedDatum>)>,
  pub closed_li: Vec<String>,
  pub notice_li: Vec<Diagnostic>,
  pub savepoint_depth: usize,
  pub pushed: usize,
  pub released: usize,
  pub rolled_back_savepoint: usize,
  pub committed: usize,
  pub rolled_back_tx: usize,
  pub checkpoint_cnt: usize,
  pub abort_after: Option<usize>,
  pub abort_source: Option<AbortSource>,
  pub fail_rollback: bool,
  pub plan_li: Vec<String>,
  pub prepare_cnt: usize,
  pub exec_plan_cnt: usize,
  pub open_cursor_plan_cnt: usize,
  pub valid_plan_min: u32,
  pub invalidate_on_rollback: bool,
}

impl TestHost {
  pub fn with_row_li(row_li: Vec<Vec<OwnedDatum>>) -> Self {
    Self {
      row_li,
      ..Self::default()
    }
  }

  pub fn count(&self, sql: &str) -> usize {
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

  async fn prepare(&mut self, sql: &str, _arg_li: &[OwnedDatum]) -> Result<Self::Plan> {
    let idx = self.plan_li.len() as u32;
    self.plan_li.push(sql.to_owned());
    self.prepare_cnt += 1;
    Ok(idx)
  }

  async fn exec_plan(&mut self, plan: &Self::Plan, arg_li: &[OwnedDatum]) -> Result<u64> {
    self.exec_plan_cnt += 1;
    let sql = self.plan_li[*plan as usize].clone();
    self.exec_sql(&sql, arg_li).await
  }

  async fn open_cursor_plan(
    &mut self,
    plan: Self::Plan,
    arg_li: &[OwnedDatum],
  ) -> Result<Self::Cursor> {
    self.open_cursor_plan_cnt += 1;
    let sql = self.plan_li[plan as usize].clone();
    self.open_cursor(&sql, arg_li).await
  }

  fn plan_valid(&self, plan: &Self::Plan) -> bool {
    *plan >= self.valid_plan_min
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
    if self.invalidate_on_rollback {
      self.valid_plan_min = self.plan_li.len() as u32;
    }
    if self.fail_rollback {
      return Err(Error::host(
        Diagnostic::from_code("XX000", "rollback failed").expect("valid test SQLSTATE"),
      ));
    }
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

pub fn int(value: i64) -> RoutineExpr {
  RoutineExpr::Constant(OwnedDatum::Int8(value))
}

pub fn text(value: &str) -> RoutineExpr {
  RoutineExpr::Constant(OwnedDatum::Text(value.into()))
}

pub fn text_value(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

pub fn var(name: &str) -> RoutineExpr {
  RoutineExpr::Variable(name.into())
}

pub fn equal(left: RoutineExpr, right: RoutineExpr) -> RoutineExpr {
  RoutineExpr::Compare {
    op: CompareOp::Eq,
    left: Box::new(left),
    right: Box::new(right),
  }
}

pub fn exec(sql: &str) -> RoutineStmt {
  RoutineStmt::Execute(Box::new(ExecuteStmt {
    source: SqlSource::Static(sql.into()),
    arg_li: Vec::new(),
    into_li: Vec::new(),
    strict: false,
  }))
}

pub fn block(body_li: Vec<RoutineStmt>) -> RoutineBlock {
  RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li,
    handler_li: Vec::new(),
  }
}

pub fn handler(kind: HandlerKind, when: ExceptionWhen, body: RoutineBlock) -> ExceptionHandler {
  ExceptionHandler {
    kind,
    when,
    body: Box::new(body),
  }
}

pub fn raise(sqlstate: &str, message: &str) -> RoutineStmt {
  RoutineStmt::Raise(Box::new(RaiseStmt::exception(
    Diagnostic::from_code(sqlstate, message).expect("valid test SQLSTATE"),
  )))
}

pub fn open_cursor(name: &str, sql: &str) -> RoutineStmt {
  RoutineStmt::OpenCursor(Box::new(OpenCursorStmt {
    name: name.into(),
    source: SqlSource::Static(sql.into()),
    arg_li: Vec::new(),
  }))
}

pub fn fetch_into(name: &str, target: &str) -> RoutineStmt {
  RoutineStmt::FetchCursor(Box::new(FetchCursorStmt {
    name: name.into(),
    into_li: vec![RoutinePlace::Variable(target.into())],
  }))
}
