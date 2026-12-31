//! Materialized CTE single evaluation, memory limit and cancellation.

use core::mem::size_of;
use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_base::{ColId, OwnedDatum, TableId, TierPolicy, TimeoutBudget};
use anydb_exec::{
  ChunkRowsExec, DataRow, Error as ExecError, ExecContext, LeafBuilder, PhysExec,
  Result as ExecResult, RowChunkSource, ScanExec, compile_rc,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  PlanId, PlanIr, PlanNode, PlanRef, ScanNode,
  ir::{CtePlan, OutputCol},
  plan_cache::plan_ir_heap_bytes,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::SetOpKind;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

struct CountingRowSource {
  rows: Vec<DataRow>,
  cursor: usize,
  scan_cnt: Rc<Cell<usize>>,
}

impl CountingRowSource {
  fn new(rows: Vec<DataRow>, scan_cnt: Rc<Cell<usize>>) -> Self {
    Self {
      rows,
      cursor: 0,
      scan_cnt,
    }
  }
}

impl RowChunkSource for CountingRowSource {
  fn next_chunk(&mut self) -> ExecResult<Option<Vec<DataRow>>> {
    if self.cursor == 0 {
      self.scan_cnt.set(self.scan_cnt.get().saturating_add(1));
    }
    let Some(row) = self.rows.get(self.cursor).cloned() else {
      return Ok(None);
    };
    self.cursor = self.cursor.saturating_add(1);
    Ok(Some(vec![row]))
  }

  fn reset(&mut self) {
    self.cursor = 0;
  }
}

struct CountLeaf {
  scan_cnt: Rc<Cell<usize>>,
}

impl LeafBuilder<ScopedMemKvStore> for CountLeaf {
  fn build_leaf(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
  ) -> ExecResult<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    let Some(PlanNode::Scan(_)) = plan.node(id) else {
      return Ok(None);
    };
    let rows = vec![vec![OwnedDatum::Int8(7)]];
    let exec = ChunkRowsExec::new(
      vec![SqlType::Int8],
      Box::new(CountingRowSource::new(rows, Rc::clone(&self.scan_cnt))),
    );
    Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
      exec,
    ))))))
  }
}

struct MultiLeaf {
  scan_cnt: Rc<Cell<usize>>,
  abort: Rc<AbortSource>,
  armed: Rc<Cell<bool>>,
  abort_at: usize,
}

struct MultiRowSource {
  rows: Vec<DataRow>,
  cursor: usize,
  scan_cnt: Rc<Cell<usize>>,
  abort: Rc<AbortSource>,
  armed: Rc<Cell<bool>>,
  abort_at: usize,
}

impl RowChunkSource for MultiRowSource {
  fn next_chunk(&mut self) -> ExecResult<Option<Vec<DataRow>>> {
    if self.cursor == 0 {
      self.scan_cnt.set(self.scan_cnt.get().saturating_add(1));
    }
    let Some(row) = self.rows.get(self.cursor).cloned() else {
      return Ok(None);
    };
    self.cursor = self.cursor.saturating_add(1);
    if self.armed.get() && self.cursor == self.abort_at {
      self.abort.abort();
    }
    Ok(Some(vec![row]))
  }

  fn reset(&mut self) {
    self.cursor = 0;
  }
}

impl LeafBuilder<ScopedMemKvStore> for MultiLeaf {
  fn build_leaf(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
  ) -> ExecResult<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    let Some(PlanNode::Scan(_)) = plan.node(id) else {
      return Ok(None);
    };
    let rows = (1..=3).map(|value| vec![OwnedDatum::Int8(value)]).collect();
    let exec = ChunkRowsExec::new(
      vec![SqlType::Int8],
      Box::new(MultiRowSource {
        rows,
        cursor: 0,
        scan_cnt: Rc::clone(&self.scan_cnt),
        abort: Rc::clone(&self.abort),
        armed: Rc::clone(&self.armed),
        abort_at: self.abort_at,
      }),
    );
    Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
      exec,
    ))))))
  }
}

fn materialized_plan(materialized: bool) -> ExecResult<PlanIr> {
  let mut plan = PlanIr::new();
  plan.col_ref_li.push(ColId::new(1));
  let body = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 0,
    col_li: 0..1,
    key_slot: None,
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  plan.push_cte_plan(CtePlan {
    body,
    out_ty: vec![SqlType::Int8],
    materialized,
  })?;
  let root = plan.push_node(PlanNode::SetOp {
    op: SetOpKind::Union,
    all: true,
    left: body,
    right: body,
  })?;
  plan.root = root;
  plan.output_li.push(OutputCol {
    name_id: 0,
    sql_type: SqlType::Int8,
    type_mod: -1,
    elem_type: None,
    enum_type_oid: None,
    nullable: true,
    hidden: false,
  });
  Ok(plan)
}

fn ctx() -> ExecContext<PgDialect, NoSysView, ScopedMemKvStore> {
  ExecContext::new_in(TimeoutBudget::empty())
}

async fn collect(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut ExecContext<PgDialect, NoSysView, ScopedMemKvStore>,
) -> ExecResult<Vec<DataRow>> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

#[test]
fn materialized_cte_scans_once_and_replays_both_references() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let scan_cnt = Rc::new(Cell::new(0));
    let leaf = Rc::new(RefCell::new(CountLeaf {
      scan_cnt: Rc::clone(&scan_cnt),
    }));
    let plan = materialized_plan(true)?;
    let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
    let rows = collect(&mut exec, &mut ctx()).await?;
    assert_eq!(
      rows,
      vec![vec![OwnedDatum::Int8(7)], vec![OwnedDatum::Int8(7)]]
    );
    assert_eq!(scan_cnt.get(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn inline_cte_scans_each_reference() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let scan_cnt = Rc::new(Cell::new(0));
    let leaf = Rc::new(RefCell::new(CountLeaf {
      scan_cnt: Rc::clone(&scan_cnt),
    }));
    let plan = materialized_plan(false)?;
    let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
    let rows = collect(&mut exec, &mut ctx()).await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(scan_cnt.get(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn materialized_cte_respects_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let leaf = Rc::new(RefCell::new(CountLeaf {
      scan_cnt: Rc::new(Cell::new(0)),
    }));
    let plan = materialized_plan(true)?;
    let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
    let err = exec
      .next_chunk(&mut ctx().with_work_mem(1))
      .await
      .expect_err("materialized CTE must respect work_mem");
    assert!(matches!(err, ExecError::WorkMemExceeded));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cancelled_materialization_keeps_the_buffer_empty() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let leaf = Rc::new(RefCell::new(CountLeaf {
      scan_cnt: Rc::new(Cell::new(0)),
    }));
    let plan = materialized_plan(true)?;
    let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
    let abort = AbortSource::new();
    abort.abort();
    let err = exec
      .next_chunk(&mut ctx().with_abort(abort.token()))
      .await
      .expect_err("pre-cancelled pull must stop");
    assert!(matches!(err, ExecError::Canceled));
    let rows = collect(&mut exec, &mut ctx()).await?;
    assert_eq!(rows.len(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cte_reset_reevaluates_materialized_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let scan_cnt = Rc::new(Cell::new(0));
    let leaf = Rc::new(RefCell::new(CountLeaf {
      scan_cnt: Rc::clone(&scan_cnt),
    }));
    let plan = materialized_plan(true)?;
    let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
    let rows = collect(&mut exec, &mut ctx()).await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(scan_cnt.get(), 1);
    exec.reset()?;
    let rows = collect(&mut exec, &mut ctx()).await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(scan_cnt.get(), 2, "reset must clear the materialized state");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn mid_materialization_cancel_releases_partial_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let scan_cnt = Rc::new(Cell::new(0));
    let abort = Rc::new(AbortSource::new());
    let armed = Rc::new(Cell::new(false));
    let leaf = Rc::new(RefCell::new(MultiLeaf {
      scan_cnt: Rc::clone(&scan_cnt),
      abort: Rc::clone(&abort),
      armed: Rc::clone(&armed),
      abort_at: 2,
    }));
    let plan = materialized_plan(true)?;
    let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
    let expected = vec![
      vec![OwnedDatum::Int8(1)],
      vec![OwnedDatum::Int8(2)],
      vec![OwnedDatum::Int8(3)],
      vec![OwnedDatum::Int8(1)],
      vec![OwnedDatum::Int8(2)],
      vec![OwnedDatum::Int8(3)],
    ];
    let rows = collect(&mut exec, &mut ctx()).await?;
    assert_eq!(rows, expected);
    exec.reset()?;
    armed.set(true);
    let err = exec
      .next_chunk(&mut ctx().with_abort(abort.token()))
      .await
      .expect_err("cancellation during materialization must stop");
    assert!(matches!(err, ExecError::Canceled));
    let rows = collect(&mut exec, &mut ctx()).await?;
    assert_eq!(
      rows, expected,
      "cancelled materialization must drop partial rows and restart cleanly"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn plan_cache_accounts_cte_out_ty_heap() {
  let base_byte = plan_ir_heap_bytes(&PlanIr::new());
  let mut plan = PlanIr::new();
  plan.cte_li.reserve_exact(4);
  plan.cte_li.push(CtePlan {
    body: PlanId(0),
    out_ty: vec![SqlType::Text; 64],
    materialized: true,
  });
  let expected = 4 * size_of::<CtePlan>() + 64 * size_of::<SqlType>();
  let measured = plan_ir_heap_bytes(&plan);
  assert!(
    measured.saturating_sub(base_byte) >= expected,
    "CTE plan and out_ty heap must be charged"
  );
}
