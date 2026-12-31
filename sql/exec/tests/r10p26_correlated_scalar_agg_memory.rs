#![recursion_limit = "256"]

//! r10p26: correlated scalar aggregates retain only outer-requested groups
//! when unrelated inner groups would exceed `work_mem`.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_base::{ColId, OwnedDatum, SqlDecimal, TableId, TierPolicy, TimeoutBudget};
use anydb_exec::{
  ChunkRowsExec, DataRow, Error as ExecError, ExecContext, LeafBuilder, PhysExec,
  Result as ExecResult, RowChunkSource, ScanExec, compile_rc,
};
use anydb_expr::{BinaryOp, ExprNode};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, OuterRef, OutputCol, PlanId, PlanIr, PlanNode, PlanRef,
  ProjectItem, ScanNode, Slot, SubqueryKind, SubqueryRef,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type CompiledExecResult =
  Result<(PhysExec<ScopedMemKvStore>, Rc<Cell<usize>>), Box<dyn error::Error>>;

const OUTER_TABLE_ID: u64 = 701;
const INNER_TABLE_ID: u64 = 702;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn sum_num(value: i64) -> OwnedDatum {
  OwnedDatum::Numeric(SqlDecimal::from(value))
}

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

struct CountingRowSource {
  batches: Vec<Vec<DataRow>>,
  cursor: usize,
  scan_cnt: Rc<Cell<usize>>,
}

impl CountingRowSource {
  fn new(rows: Vec<DataRow>, batch_size: usize, scan_cnt: Rc<Cell<usize>>) -> Self {
    let batches = if rows.is_empty() {
      Vec::new()
    } else {
      rows
        .chunks(batch_size.max(1))
        .map(<[DataRow]>::to_vec)
        .collect()
    };
    Self {
      batches,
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
    let Some(batch) = self.batches.get(self.cursor).cloned() else {
      return Ok(None);
    };
    self.cursor = self.cursor.saturating_add(1);
    Ok(Some(batch))
  }

  fn reset(&mut self) {
    self.cursor = 0;
  }
}

struct TableSpec {
  schema: Vec<SqlType>,
  rows: Vec<DataRow>,
  batch_size: usize,
  scan_cnt: Rc<Cell<usize>>,
}

struct TestLeaf {
  outer: TableSpec,
  inner: TableSpec,
}

impl LeafBuilder<ScopedMemKvStore> for TestLeaf {
  fn build_leaf(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
  ) -> ExecResult<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    let Some(PlanNode::Scan(scan)) = plan.node(id) else {
      return Ok(None);
    };
    let spec = if scan.table_id.get() == OUTER_TABLE_ID {
      &self.outer
    } else if scan.table_id.get() == INNER_TABLE_ID {
      &self.inner
    } else {
      return Ok(None);
    };
    let chunk_exec = ChunkRowsExec::new(
      spec.schema.clone(),
      Box::new(CountingRowSource::new(
        spec.rows.clone(),
        spec.batch_size,
        Rc::clone(&spec.scan_cnt),
      )),
    );
    Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
      chunk_exec,
    ))))))
  }
}

fn push_scan(plan: &mut PlanIr, table_id: u64, col_cnt: usize) -> ExecResult<PlanId> {
  let start = u32::try_from(plan.col_ref_li.len()).map_err(|_| ExecError::Invalid("overflow"))?;
  for idx in 1..=col_cnt {
    plan
      .col_ref_li
      .push(ColId::new(u32::try_from(idx).unwrap_or(1)));
  }
  let end = u32::try_from(plan.col_ref_li.len()).map_err(|_| ExecError::Invalid("overflow"))?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 0,
    col_li: start..end,
    key_slot: None,
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

async fn drain_exec(
  exec: &mut PhysExec<ScopedMemKvStore>,
  work_mem: usize,
) -> ExecResult<Vec<DataRow>> {
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
      .with_work_mem(work_mem);
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

struct AggShape {
  func: AggFunc,
  argc: Option<u32>,
  having_lt: Option<i64>,
  group_by_keys: bool,
  outer_bias_col: Option<u32>,
}

/// Builds one correlated scalar aggregate subquery on inner `(k1, k2, y)`
/// correlated with outer columns `(id, k1, k2)`.
fn push_scalar_agg_sub(
  plan: &mut PlanIr,
  shape: &AggShape,
) -> Result<anydb_expr::ExprId, Box<dyn error::Error>> {
  let i_scan = push_scan(plan, INNER_TABLE_ID, 3)?;
  let ik1 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
  let ok1_slot = plan.push_slot(Slot::OuterRef(OuterRef {
    depth: 1,
    col_slot: 1,
  }))?;
  let ok1 = plan.push_expr(ExprNode::Param(ok1_slot), ty(SqlType::Int8))?;
  let eq1 = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ik1,
      right: ok1,
    },
    ty(SqlType::Bool),
  )?;
  let ik2 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
  let ok2_slot = plan.push_slot(Slot::OuterRef(OuterRef {
    depth: 1,
    col_slot: 2,
  }))?;
  let ok2 = plan.push_expr(ExprNode::Param(ok2_slot), ty(SqlType::Int8))?;
  let eq2 = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ik2,
      right: ok2,
    },
    ty(SqlType::Bool),
  )?;
  let pred = plan.push_expr(ExprNode::And(eq1, eq2), ty(SqlType::Bool))?;
  let flt = plan.push_node(PlanNode::Filter {
    input: i_scan,
    pred,
  })?;
  let arg = match shape.argc {
    Some(col) => Some(plan.push_expr(ExprNode::Column(col), ty(SqlType::Int8))?),
    None => None,
  };
  let agg_idx = plan.push_agg_item(AggItem {
    func: shape.func,
    arg,
    delim: None,
    order_li: 0..0,
    distinct: false,
    filter: None,
    within_group_dir: None,
  })?;
  let ref_start = u32::try_from(plan.agg_ref_li.len())?;
  plan.agg_ref_li.push(agg_idx);
  let ref_end = u32::try_from(plan.agg_ref_li.len())?;
  let g_start = u32::try_from(plan.expr_ref_li.len())?;
  if shape.group_by_keys {
    let g1 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let g2 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
    plan.expr_ref_li.push(g1);
    plan.expr_ref_li.push(g2);
  }
  let g_end = u32::try_from(plan.expr_ref_li.len())?;
  let having = match shape.having_lt {
    Some(limit) => {
      let agg_slot = plan.push_slot(Slot::Aggregate(agg_idx))?;
      let agg_expr = plan.push_expr(ExprNode::Param(agg_slot), ty(SqlType::Int8))?;
      let limit_expr = plan.push_expr(ExprNode::Int8(limit), ty(SqlType::Int8))?;
      Some(plan.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Lt,
          left: agg_expr,
          right: limit_expr,
        },
        ty(SqlType::Bool),
      )?)
    }
    None => None,
  };
  let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: flt,
    group_li: g_start..g_end,
    agg_li: ref_start..ref_end,
    having,
    grouping_set_li: Vec::new(),
  })))?;
  let sub_root = match shape.outer_bias_col {
    Some(col) => {
      let agg_slot = plan.push_slot(Slot::Aggregate(agg_idx))?;
      let agg_expr = plan.push_expr(ExprNode::Param(agg_slot), ty(SqlType::Int8))?;
      let bias_slot = plan.push_slot(Slot::OuterRef(OuterRef {
        depth: 1,
        col_slot: col,
      }))?;
      let bias_expr = plan.push_expr(ExprNode::Param(bias_slot), ty(SqlType::Int8))?;
      let sum_expr = plan.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Add,
          left: agg_expr,
          right: bias_expr,
        },
        ty(SqlType::Int8),
      )?;
      let p_start = u32::try_from(plan.project_item_li.len())?;
      plan.project_item_li.push(ProjectItem {
        expr: sum_expr,
        name_id: 0,
      });
      let p_end = u32::try_from(plan.project_item_li.len())?;
      plan.push_node(PlanNode::Project {
        input: agg_node,
        item_li: p_start..p_end,
      })?
    }
    None => agg_node,
  };
  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: sub_root,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }))?;
  Ok(plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Int8))?)
}

fn finish_plan(
  plan: PlanIr,
  outer_rows: Vec<DataRow>,
  inner_rows: Vec<DataRow>,
  outer_batch: usize,
  inner_batch: usize,
  out_ty: Vec<SqlType>,
) -> CompiledExecResult {
  let inner_cnt = Rc::new(Cell::new(0));
  let leaf = Rc::new(RefCell::new(TestLeaf {
    outer: TableSpec {
      schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      rows: outer_rows,
      batch_size: outer_batch,
      scan_cnt: Rc::new(Cell::new(0)),
    },
    inner: TableSpec {
      schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      rows: inner_rows,
      batch_size: inner_batch,
      scan_cnt: Rc::clone(&inner_cnt),
    },
  }));
  let mut plan = plan;
  plan.output_li = out_ty
    .into_iter()
    .map(|sql_type| OutputCol {
      name_id: 0,
      sql_type,
      type_mod: -1,
      elem_type: None,
      enum_type_oid: None,
      nullable: true,
      hidden: false,
    })
    .collect();
  let exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
  Ok((exec, inner_cnt))
}

fn large_unrelated_inner() -> Vec<DataRow> {
  (1..=5000_i64)
    .map(|idx| vec![int(1000 + idx), int(idx), int(1)])
    .collect()
}

#[test]
fn scalar_agg_filters_large_inner_small_outer_dual_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let outer_rows = vec![
      vec![int(1), int(10), int(1)],
      vec![int(2), int(10), int(1)],
      vec![int(3), int(10), int(2)],
      vec![int(4), int(20), int(1)],
      vec![int(5), OwnedDatum::Null, int(1)],
      vec![int(6), int(30), OwnedDatum::Null],
      // Later outer batch introduces a new key after the filtered mode started.
      vec![int(7), int(40), int(4)],
      vec![int(8), int(10), int(1)],
    ];
    let mut inner_rows = large_unrelated_inner();
    inner_rows.extend([
      vec![int(10), int(1), int(2)],
      vec![int(10), int(1), int(3)],
      vec![int(10), int(1), OwnedDatum::Null],
      vec![int(10), int(2), int(7)],
      vec![int(20), OwnedDatum::Null, int(9)],
      vec![int(40), int(4), int(11)],
    ]);
    let mut plan = PlanIr::default();
    let o_scan = push_scan(&mut plan, OUTER_TABLE_ID, 3)?;
    let sum_sub = push_scalar_agg_sub(
      &mut plan,
      &AggShape {
        func: AggFunc::Sum,
        argc: Some(2),
        having_lt: None,
        group_by_keys: false,
        outer_bias_col: None,
      },
    )?;
    let having_count = push_scalar_agg_sub(
      &mut plan,
      &AggShape {
        func: AggFunc::Count,
        argc: None,
        having_lt: Some(3),
        group_by_keys: false,
        outer_bias_col: None,
      },
    )?;
    let id_col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let p_start = u32::try_from(plan.project_item_li.len())?;
    for expr in [id_col, sum_sub, having_count] {
      plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
    }
    let p_end = u32::try_from(plan.project_item_li.len())?;
    plan.root = plan.push_node(PlanNode::Project {
      input: o_scan,
      item_li: p_start..p_end,
    })?;
    let (mut exec, _) = finish_plan(
      plan,
      outer_rows,
      inner_rows,
      3,
      17,
      vec![SqlType::Int8, SqlType::Numeric, SqlType::Int8],
    )?;
    // Fits the few requested outer keys, not the 5000 unrelated groups.
    let rows = drain_exec(&mut exec, 2048).await?;
    assert_eq!(
      rows,
      vec![
        vec![int(1), sum_num(5), OwnedDatum::Null],
        vec![int(2), sum_num(5), OwnedDatum::Null],
        vec![int(3), sum_num(7), int(1)],
        vec![int(4), OwnedDatum::Null, int(0)],
        vec![int(5), OwnedDatum::Null, int(0)],
        vec![int(6), OwnedDatum::Null, int(0)],
        vec![int(7), sum_num(11), int(1)],
        vec![int(8), sum_num(5), OwnedDatum::Null],
      ]
    );
    Ok(())
  }))
}

#[test]
fn scalar_agg_filters_group_by_having_and_outer_projection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let outer_rows = vec![
      vec![int(1), int(10), int(1)],
      vec![int(2), int(10), int(1)],
      vec![int(3), int(10), int(2)],
      vec![int(4), int(20), int(1)],
      vec![int(5), OwnedDatum::Null, int(1)],
    ];
    let mut inner_rows = large_unrelated_inner();
    inner_rows.extend([
      vec![int(10), int(1), int(2)],
      vec![int(10), int(1), int(3)],
      vec![int(10), int(1), int(5)],
      vec![int(10), int(2), int(7)],
    ]);
    let mut plan = PlanIr::default();
    let o_scan = push_scan(&mut plan, OUTER_TABLE_ID, 3)?;
    let biased = push_scalar_agg_sub(
      &mut plan,
      &AggShape {
        func: AggFunc::Count,
        argc: None,
        having_lt: None,
        group_by_keys: true,
        outer_bias_col: Some(0),
      },
    )?;
    let id_col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let p_start = u32::try_from(plan.project_item_li.len())?;
    for expr in [id_col, biased] {
      plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
    }
    let p_end = u32::try_from(plan.project_item_li.len())?;
    plan.root = plan.push_node(PlanNode::Project {
      input: o_scan,
      item_li: p_start..p_end,
    })?;
    let (mut exec, _) = finish_plan(
      plan,
      outer_rows,
      inner_rows,
      2,
      13,
      vec![SqlType::Int8, SqlType::Int8],
    )?;
    let rows = drain_exec(&mut exec, 2048).await?;
    assert_eq!(
      rows,
      vec![
        // Same key is cached as the group row; outer projection re-evaluates per row.
        vec![int(1), int(4)],
        vec![int(2), int(5)],
        vec![int(3), int(4)],
        // Explicit GROUP BY has no empty row: missing and NULL keys yield NULL.
        vec![int(4), OwnedDatum::Null],
        vec![int(5), OwnedDatum::Null],
      ]
    );
    Ok(())
  }))
}

#[test]
fn scalar_agg_amplified_outer_keys_stay_within_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let outer_cnt = 20_000_i64;
    let outer_rows: Vec<DataRow> = (0..outer_cnt)
      .map(|idx| vec![int(idx), int(idx + 1), int(1)])
      .collect();
    let inner_rows: Vec<DataRow> = (0..500_i64)
      .map(|idx| vec![int(100_000 + idx), int(idx), int(1)])
      .collect();
    let mut plan = PlanIr::default();
    let o_scan = push_scan(&mut plan, OUTER_TABLE_ID, 3)?;
    let sub = push_scalar_agg_sub(
      &mut plan,
      &AggShape {
        func: AggFunc::Count,
        argc: None,
        having_lt: None,
        group_by_keys: false,
        outer_bias_col: None,
      },
    )?;
    let id_col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let p_start = u32::try_from(plan.project_item_li.len())?;
    for expr in [id_col, sub] {
      plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
    }
    let p_end = u32::try_from(plan.project_item_li.len())?;
    plan.root = plan.push_node(PlanNode::Project {
      input: o_scan,
      item_li: p_start..p_end,
    })?;
    let (mut exec, inner_cnt) = finish_plan(
      plan,
      outer_rows,
      inner_rows,
      256,
      17,
      vec![SqlType::Int8, SqlType::Int8],
    )?;
    let rows = drain_exec(&mut exec, 64 * 1024).await?;
    assert_eq!(rows.len(), outer_cnt as usize);
    assert_eq!(rows.first(), Some(&vec![int(0), int(0)]));
    assert_eq!(rows.last(), Some(&vec![int(outer_cnt - 1), int(0)]));
    assert!(
      inner_cnt.get() > 1,
      "amplified outer keys must spill into bounded filtered batches"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn scalar_agg_reset_after_work_mem_error_clears_partial_batches() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let outer_rows = vec![
      vec![int(1), int(10), int(1)],
      vec![int(2), int(10), int(1)],
      vec![int(3), int(20), int(1)],
      vec![int(4), OwnedDatum::Null, int(1)],
    ];
    let inner_rows = vec![
      vec![int(10), int(1), int(2)],
      vec![int(10), int(1), int(3)],
      vec![int(20), int(1), int(5)],
    ];
    let mut plan = PlanIr::default();
    let o_scan = push_scan(&mut plan, OUTER_TABLE_ID, 3)?;
    let sub = push_scalar_agg_sub(
      &mut plan,
      &AggShape {
        func: AggFunc::Sum,
        argc: Some(2),
        having_lt: None,
        group_by_keys: false,
        outer_bias_col: None,
      },
    )?;
    let id_col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let p_start = u32::try_from(plan.project_item_li.len())?;
    for expr in [id_col, sub] {
      plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
    }
    let p_end = u32::try_from(plan.project_item_li.len())?;
    plan.root = plan.push_node(PlanNode::Project {
      input: o_scan,
      item_li: p_start..p_end,
    })?;
    let (mut exec, _) = finish_plan(
      plan,
      outer_rows,
      inner_rows,
      2,
      2,
      vec![SqlType::Int8, SqlType::Numeric],
    )?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_work_mem(32);
    let err = loop {
      match exec.next_chunk(&mut ctx).await {
        Ok(Some(_)) => continue,
        Ok(None) => panic!("expected work_mem error"),
        Err(err) => break err,
      }
    };
    assert!(
      matches!(err, ExecError::WorkMemExceeded),
      "unexpected error: {err:?}"
    );
    exec.reset()?;
    let rows = drain_exec(&mut exec, 1 << 20).await?;
    assert_eq!(
      rows,
      vec![
        vec![int(1), sum_num(5)],
        vec![int(2), sum_num(5)],
        vec![int(3), sum_num(5)],
        vec![int(4), OwnedDatum::Null],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
