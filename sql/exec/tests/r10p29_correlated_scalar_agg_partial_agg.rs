#![recursion_limit = "256"]

//! r10p29: correlated scalar aggregates merge region-side partial aggregate
//! rows by correlation key and preserve NULL, empty and memory fallback
//! semantics.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_base::{ColId, OwnedDatum, SqlDecimal, SqlType, TableId, TierPolicy, TimeoutBudget};
use anydb_exec::{
  ChunkRowsExec, DataRow, Error as ExecError, ExecContext, LeafBuilder, PartialAggLayout,
  PartialStateCol, PhysExec, Result as ExecResult, RowChunkSource, ScanExec, compile_rc,
};
use anydb_expr::{BinaryOp, ExprNode};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, OuterRef, OutputCol, PlanId, PlanIr, PlanNode, PlanRef,
  ProjectItem, ScanNode, Slot, SubqueryKind, SubqueryRef,
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type PlanBuild = Result<(PlanIr, PlanId), Box<dyn error::Error>>;

const OUTER_TABLE_ID: u64 = 811;
const INNER_TABLE_ID: u64 = 812;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn num(value: i64) -> OwnedDatum {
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
  inner_scan_id: PlanId,
  partial: bool,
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

  fn partial_agg_layout(&self, scan_id: PlanId) -> Option<PartialAggLayout> {
    if !self.partial || scan_id != self.inner_scan_id {
      return None;
    }
    Some(PartialAggLayout {
      out_ty: vec![SqlType::Numeric, SqlType::Int8, SqlType::Int8],
      agg_state_li: vec![PartialStateCol {
        count: 0,
        sum: 0,
        variance: None,
      }],
      group_col_li: vec![1, 2],
      group_expr_li: Vec::new(),
      streamed: false,
    })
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

fn build_plan(group_by_keys: bool) -> PlanBuild {
  let mut plan = PlanIr::default();
  let o_scan = push_scan(&mut plan, OUTER_TABLE_ID, 3)?;
  let i_scan = push_scan(&mut plan, INNER_TABLE_ID, 3)?;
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
  let arg = plan.push_expr(ExprNode::Column(2), ty(SqlType::Int8))?;
  let agg_idx = plan.push_agg_item(AggItem {
    func: AggFunc::Sum,
    arg: Some(arg),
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
  if group_by_keys {
    let g1 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let g2 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
    plan.expr_ref_li.push(g1);
    plan.expr_ref_li.push(g2);
  }
  let g_end = u32::try_from(plan.expr_ref_li.len())?;
  let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: flt,
    group_li: g_start..g_end,
    agg_li: ref_start..ref_end,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let agg_slot = plan.push_slot(Slot::Aggregate(agg_idx))?;
  let agg_expr = plan.push_expr(ExprNode::Param(agg_slot), ty(SqlType::Numeric))?;
  let sub_proj_start = u32::try_from(plan.project_item_li.len())?;
  plan.project_item_li.push(ProjectItem {
    expr: agg_expr,
    name_id: 0,
  });
  let sub_proj_end = u32::try_from(plan.project_item_li.len())?;
  let sub_root = plan.push_node(PlanNode::Project {
    input: agg_node,
    item_li: sub_proj_start..sub_proj_end,
  })?;
  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: sub_root,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }))?;
  let sub_expr = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Numeric))?;
  let id_col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
  let p_start = u32::try_from(plan.project_item_li.len())?;
  for expr in [id_col, sub_expr] {
    plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
  }
  let p_end = u32::try_from(plan.project_item_li.len())?;
  plan.root = plan.push_node(PlanNode::Project {
    input: o_scan,
    item_li: p_start..p_end,
  })?;
  plan.output_li = vec![
    OutputCol {
      name_id: 0,
      sql_type: SqlType::Int8,
      type_mod: -1,
      elem_type: None,
      enum_type_oid: None,
      nullable: true,
      hidden: false,
    },
    OutputCol {
      name_id: 0,
      sql_type: SqlType::Numeric,
      type_mod: -1,
      elem_type: None,
      enum_type_oid: None,
      nullable: true,
      hidden: false,
    },
  ];
  Ok((plan, i_scan))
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

fn compile_case(
  plan: PlanIr,
  inner_scan_id: PlanId,
  outer_rows: Vec<DataRow>,
  inner_rows: Vec<DataRow>,
  inner_schema: Vec<SqlType>,
  partial: bool,
) -> Result<PhysExec<ScopedMemKvStore>, Box<dyn error::Error>> {
  let leaf = Rc::new(RefCell::new(TestLeaf {
    outer: TableSpec {
      schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      rows: outer_rows,
      batch_size: 2,
      scan_cnt: Rc::new(Cell::new(0)),
    },
    inner: TableSpec {
      schema: inner_schema,
      rows: inner_rows,
      batch_size: 2,
      scan_cnt: Rc::new(Cell::new(0)),
    },
    inner_scan_id,
    partial,
  }));
  Ok(compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(
    Rc::new(plan),
    leaf,
  )?)
}

fn outer_rows() -> Vec<DataRow> {
  vec![
    vec![int(1), int(10), int(1)],
    vec![int(2), int(10), int(2)],
    vec![int(3), int(20), int(1)],
    vec![int(4), OwnedDatum::Null, int(1)],
    vec![int(5), int(10), OwnedDatum::Null],
  ]
}

fn partial_rows() -> Vec<DataRow> {
  vec![
    // Two regions contributed to the same correlation key.
    vec![num(3), int(10), int(1)],
    vec![num(2), int(10), int(1)],
    vec![num(7), int(10), int(2)],
    // A NULL inner key group never matches an outer equality.
    vec![num(9), OwnedDatum::Null, int(1)],
    // Unrelated group is not requested by any outer row.
    vec![num(11), int(30), int(1)],
  ]
}

fn raw_rows() -> Vec<DataRow> {
  vec![
    vec![int(10), int(1), int(3)],
    vec![int(10), int(1), int(2)],
    vec![int(10), int(2), int(7)],
    vec![OwnedDatum::Null, int(1), int(9)],
    vec![int(30), int(1), int(11)],
  ]
}

fn expected_rows() -> Vec<DataRow> {
  vec![
    vec![int(1), num(5)],
    vec![int(2), num(7)],
    vec![int(3), OwnedDatum::Null],
    vec![int(4), OwnedDatum::Null],
    vec![int(5), OwnedDatum::Null],
  ]
}

#[test]
fn partial_rows_merge_by_correlation_key_and_match_row_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for group_by_keys in [false, true] {
      let (partial_plan, inner_scan_id) = build_plan(group_by_keys)?;
      let partial_exec = compile_case(
        partial_plan,
        inner_scan_id,
        outer_rows(),
        partial_rows(),
        vec![SqlType::Numeric, SqlType::Int8, SqlType::Int8],
        true,
      )?;
      let mut partial_exec = partial_exec;
      let rows = drain_exec(&mut partial_exec, 1 << 20).await?;
      assert_eq!(rows, expected_rows(), "group_by_keys={group_by_keys}");
      let (raw_plan, raw_scan_id) = build_plan(group_by_keys)?;
      let raw_exec = compile_case(
        raw_plan,
        raw_scan_id,
        outer_rows(),
        raw_rows(),
        vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
        false,
      )?;
      let mut raw_exec = raw_exec;
      let raw = drain_exec(&mut raw_exec, 1 << 20).await?;
      assert_eq!(rows, raw, "group_by_keys={group_by_keys}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn partial_rows_fallback_to_filtered_keys_under_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut inner = Vec::with_capacity(2000);
    for index in 0..2000_i64 {
      inner.push(vec![num(1), int(1000 + index), int(index)]);
    }
    inner.extend(partial_rows());
    // Enough outer rows that the ahead-prefetch budget cannot reach EOF: the
    // first full inner scan overflows, resets the partial leaf and reruns the
    // filtered scan against the same partial layout.
    let key_pattern = [(10, 1), (10, 2), (20, 1)];
    let mut outer = Vec::with_capacity(1200);
    let mut expected = Vec::with_capacity(1200);
    for index in 0..1200_i64 {
      let (k1, k2) = key_pattern[index as usize % key_pattern.len()];
      outer.push(vec![int(index), int(k1), int(k2)]);
      let value = match (k1, k2) {
        (10, 1) => num(5),
        (10, 2) => num(7),
        _ => OwnedDatum::Null,
      };
      expected.push(vec![int(index), value]);
    }
    let (plan, inner_scan_id) = build_plan(false)?;
    let mut exec = compile_case(
      plan,
      inner_scan_id,
      outer,
      inner,
      vec![SqlType::Numeric, SqlType::Int8, SqlType::Int8],
      true,
    )?;
    let rows = drain_exec(&mut exec, 4096).await?;
    assert_eq!(rows, expected);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
