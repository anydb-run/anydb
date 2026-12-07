//! Frozen PL/pgSQL entry into the shared procedural VM.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::OwnedDatum;
use anydb_plpgsql::LoweredRoutine;
use anydb_sql_vm::{
  CallCfg, Diagnostic, HostExpr, Result, RoutineBlock, RoutineCursorSpi, RoutineExpr,
  RoutineHostSpi, RoutineOutput, RoutineStmt,
};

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

struct Cursor {
  row_li: Vec<Vec<OwnedDatum>>,
  index: usize,
}

impl RoutineCursorSpi for Cursor {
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
struct Host;

impl RoutineHostSpi for Host {
  type Cursor = Cursor;
  type Plan = ();

  async fn prepare(&mut self, _sql: &str, _arg_li: &[OwnedDatum]) -> Result<()> {
    Ok(())
  }

  async fn exec_plan(&mut self, _plan: &()) -> Result<u64> {
    Ok(0)
  }

  async fn open_cursor_plan(&mut self, _plan: ()) -> Result<Self::Cursor> {
    Ok(Cursor {
      row_li: Vec::new(),
      index: 0,
    })
  }

  async fn exec_sql(&mut self, _sql: &str, _arg_li: &[OwnedDatum]) -> Result<u64> {
    Ok(0)
  }

  async fn open_cursor(&mut self, _sql: &str, _arg_li: &[OwnedDatum]) -> Result<Self::Cursor> {
    Ok(Cursor {
      row_li: Vec::new(),
      index: 0,
    })
  }

  async fn close_cursor(&mut self, _cursor: Self::Cursor) -> Result<()> {
    Ok(())
  }

  async fn eval_expr(&mut self, _expr: &HostExpr) -> Result<OwnedDatum> {
    Ok(OwnedDatum::Int8(5))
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

  async fn emit_notice(&mut self, _diagnostic: Diagnostic) -> Result<()> {
    Ok(())
  }

  async fn checkpoint(&mut self) -> Result<()> {
    Ok(())
  }
}

#[test]
fn lowered_routine_runs_on_the_shared_vm() {
  let block = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![RoutineStmt::Return(Some(Box::new(RoutineExpr::Constant(
      OwnedDatum::Int8(42),
    ))))],
    handler_li: Vec::new(),
  };
  let routine = LoweredRoutine::new("public.answer", block);
  assert_eq!(routine.name.as_str(), "public.answer");
  assert_eq!(
    block_on(routine.run(Host, CallCfg::default())).expect("the shared VM runs the block"),
    RoutineOutput::Scalar(OwnedDatum::Int8(42))
  );
}
