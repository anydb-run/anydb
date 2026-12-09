//! PL/pgSQL lowering runs a routine block on the shared procedural VM.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_base::OwnedDatum;
use anydb_plpgsql::{CallCfg as PlCallCfg, Record, compile_create};
use anydb_sql_dialect::PgDialect;
use anydb_sql_vm::{
  CallCfg, Diagnostic, HostOp, Result, RoutineBlock, RoutineCursorSpi, RoutineExpr, RoutineHostSpi,
  RoutineOutput, RoutineStmt, RoutineVm,
};

use crate::support::{MockHost, invoke_trigger};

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

  async fn eval_host_op(&mut self, _op: &HostOp, _arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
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
fn trigger_returns_new_and_old_as_typed_output() {
  let new = Record {
    col_li: Rc::new(vec![String::from("id")]),
    val_li: vec![OwnedDatum::Int8(7)],
  };
  let old = Record {
    col_li: Rc::new(vec![String::from("id")]),
    val_li: vec![OwnedDatum::Int8(9)],
  };
  let cfg = PlCallCfg {
    trigger: true,
    ..PlCallCfg::default()
  };
  let new_func = compile_create(
    "CREATE FUNCTION trg_new() RETURNS trigger LANGUAGE plpgsql AS $$
     BEGIN
       RETURN NEW;
     END;
     $$",
  )
  .expect("RETURN NEW compiles");
  let mut host = MockHost::new();
  let result =
    invoke_trigger(&new_func, &mut host, None, Some(new.clone()), cfg).expect("RETURN NEW runs");
  assert_eq!(result.record, Some(new));

  let old_func = compile_create(
    "CREATE FUNCTION trg_old() RETURNS trigger LANGUAGE plpgsql AS $$
     BEGIN
       RETURN OLD;
     END;
     $$",
  )
  .expect("RETURN OLD compiles");
  let result =
    invoke_trigger(&old_func, &mut host, Some(old.clone()), None, cfg).expect("RETURN OLD runs");
  assert_eq!(result.record, Some(old));
}

#[test]
fn routine_block_runs_on_the_shared_vm() {
  let block = RoutineBlock {
    label: None,
    decl_li: Vec::new(),
    body_li: vec![RoutineStmt::Return(Some(Box::new(RoutineExpr::Constant(
      OwnedDatum::Int8(42),
    ))))],
    handler_li: Vec::new(),
  };
  let mut vm: RoutineVm<Host, PgDialect> =
    RoutineVm::with_dialect(Host).with_call_cfg(CallCfg::default());
  assert_eq!(
    block_on(vm.run(&block)).expect("the shared VM runs the block"),
    RoutineOutput::Scalar(OwnedDatum::Int8(42))
  );
}
