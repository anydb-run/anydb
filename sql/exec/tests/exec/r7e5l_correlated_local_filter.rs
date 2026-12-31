//! r7e5l: inner local predicates stay on the decorrelated scan plan.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_base::{ColId, OwnedDatum, SqlDecimal, TableId, TierPolicy, TimeoutBudget};
use anydb_exec::{
  BoundScalar, ChunkRowsExec, DataRow, Error as ExecError, ExecContext, FilterExec, LeafBuilder,
  PhysExec, Predicate, Result as ExecResult, RowChunkSource, ScalarExpr, ScanExec, SlotValue,
  compile_rc,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, OuterRef, OutputCol, PlanId, PlanIr, PlanNode, PlanRef,
  ProjectItem, ScanNode, Slot, SubqueryKind, SubqueryRef,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const OUTER_TABLE_ID: u64 = 301;
const INNER_TABLE_ID: u64 = 302;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

/// Chunked scan source that counts how many full scans were initiated.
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
  scan_cnt: Rc<Cell<usize>>,
}

/// Leaf builder that applies the scan filter locally and records the plan the
/// decorrelated inner scan was compiled with.
struct LocalFilterLeaf {
  outer: TableSpec,
  inner: TableSpec,
  plan: Rc<RefCell<Rc<PlanIr>>>,
  seen_filter: Rc<RefCell<Option<ExprId>>>,
  seen_plan: Rc<RefCell<Option<Rc<PlanIr>>>>,
}

impl LeafBuilder<ScopedMemKvStore> for LocalFilterLeaf {
  fn build_leaf(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
  ) -> ExecResult<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    let Some(PlanNode::Scan(scan)) = plan.node(id) else {
      return Ok(None);
    };
    let (spec, is_inner) = if scan.table_id.get() == OUTER_TABLE_ID {
      (&self.outer, false)
    } else if scan.table_id.get() == INNER_TABLE_ID {
      (&self.inner, true)
    } else {
      return Ok(None);
    };
    let chunk_exec = ChunkRowsExec::new(
      spec.schema.clone(),
      Box::new(CountingRowSource::new(
        spec.rows.clone(),
        2,
        Rc::clone(&spec.scan_cnt),
      )),
    );
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Chunk(chunk_exec)));
    if let Some(expr) = scan.filter {
      let owner = Rc::clone(&self.plan.borrow());
      if is_inner {
        *self.seen_filter.borrow_mut() = Some(expr);
        *self.seen_plan.borrow_mut() = Some(Rc::clone(&owner));
      }
      let pred = Predicate::Bound(ScalarExpr::Bound(Box::new(BoundScalar {
        plan: owner,
        expr,
        slot: Rc::new(SlotValue::default()),
      })));
      exec = PhysExec::Filter(FilterExec::new(Box::new(exec), pred, spec.schema.clone()));
    }
    Ok(Some(Box::new(exec)))
  }

  fn sync_plan(&mut self, plan: &Rc<PlanIr>) {
    *self.plan.borrow_mut() = Rc::clone(plan);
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

fn set_scan_filter(plan: &mut PlanIr, scan_id: PlanId, filter: ExprId) {
  if let Some(PlanNode::Scan(scan)) = plan.node_li.get_mut(scan_id.index()) {
    scan.filter = Some(filter);
  }
}

fn lit_i8(plan: &mut PlanIr, value: i64) -> ExecResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Int8(value), ty(SqlType::Int8))?)
}

fn lit_text(plan: &mut PlanIr, value: &'static str) -> ExecResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Text(value), ty(SqlType::Text))?)
}

fn col(plan: &mut PlanIr, slot: u32, sql_type: SqlType) -> ExecResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Column(slot), ty(sql_type))?)
}

fn binary(plan: &mut PlanIr, op: BinaryOp, left: ExprId, right: ExprId) -> ExecResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Binary { op, left, right }, ty(SqlType::Bool))?)
}

fn and(plan: &mut PlanIr, left: ExprId, right: ExprId) -> ExecResult<ExprId> {
  Ok(plan.push_expr(ExprNode::And(left, right), ty(SqlType::Bool))?)
}

async fn drain_exec(exec: &mut PhysExec<ScopedMemKvStore>) -> ExecResult<Vec<DataRow>> {
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

struct LocalFilterSpec {
  outer_rows: Vec<DataRow>,
  inner_rows: Vec<DataRow>,
  inner_schema: Vec<SqlType>,
  filter_on_scan: bool,
  with_ilike: bool,
}

struct CompiledLocalPlan {
  exec: PhysExec<ScopedMemKvStore>,
  inner_scan_cnt: Rc<Cell<usize>>,
  seen_filter: Rc<RefCell<Option<ExprId>>>,
  seen_plan: Rc<RefCell<Option<Rc<PlanIr>>>>,
  local_ids: Vec<ExprId>,
  corr_id: ExprId,
  corr_plan: Rc<PlanIr>,
}

fn compile_local_plan(spec: LocalFilterSpec) -> Result<CompiledLocalPlan, Box<dyn error::Error>> {
  let mut plan = PlanIr::default();
  let outer_scan = push_scan(&mut plan, OUTER_TABLE_ID, 2)?;
  let inner_scan = push_scan(&mut plan, INNER_TABLE_ID, spec.inner_schema.len())?;

  let inner_k = col(&mut plan, 0, SqlType::Int8)?;
  let outer_slot = plan.push_slot(Slot::OuterRef(OuterRef {
    depth: 1,
    col_slot: 1,
  }))?;
  let outer_k = plan.push_expr(ExprNode::Param(outer_slot), ty(SqlType::Int8))?;
  let corr_eq = binary(&mut plan, BinaryOp::Eq, inner_k, outer_k)?;

  let inner_y = col(&mut plan, 1, SqlType::Int8)?;
  let low = lit_i8(&mut plan, 10)?;
  let low_pred = binary(&mut plan, BinaryOp::Ge, inner_y, low)?;
  let inner_y = col(&mut plan, 1, SqlType::Int8)?;
  let high = lit_i8(&mut plan, 20)?;
  let high_pred = binary(&mut plan, BinaryOp::Lt, inner_y, high)?;

  let inner_local = and(&mut plan, low_pred, high_pred)?;
  let mut local_ids = vec![low_pred, high_pred];
  let inner_local = if spec.with_ilike {
    let tag = col(&mut plan, 2, SqlType::Text)?;
    let pattern = lit_text(&mut plan, "a%")?;
    let ilike = binary(&mut plan, BinaryOp::LikeInsensitive, tag, pattern)?;
    local_ids.push(ilike);
    and(&mut plan, inner_local, ilike)?
  } else {
    inner_local
  };

  let inner_root = if spec.filter_on_scan {
    let filtered = and(&mut plan, corr_eq, inner_local)?;
    set_scan_filter(&mut plan, inner_scan, filtered);
    inner_scan
  } else {
    let filtered = and(&mut plan, corr_eq, inner_local)?;
    plan.push_node(PlanNode::Filter {
      input: inner_scan,
      pred: filtered,
    })?
  };

  let sum_arg = col(&mut plan, 1, SqlType::Int8)?;
  let agg_idx = plan.push_agg_item(AggItem {
    func: AggFunc::Sum,
    arg: Some(sum_arg),
    delim: None,
    order_li: 0..0,
    distinct: false,
    filter: None,
    within_group_dir: None,
  })?;
  let ref_start = u32::try_from(plan.agg_ref_li.len())?;
  plan.agg_ref_li.push(agg_idx);
  let ref_end = u32::try_from(plan.agg_ref_li.len())?;
  let agg_root = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: inner_root,
    group_li: 0..0,
    agg_li: ref_start..ref_end,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;

  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: agg_root,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }))?;
  let sub_expr = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Int8))?;
  let id_col = col(&mut plan, 0, SqlType::Int8)?;
  let p_start = u32::try_from(plan.project_item_li.len())?;
  plan.project_item_li.push(ProjectItem {
    expr: id_col,
    name_id: 0,
  });
  plan.project_item_li.push(ProjectItem {
    expr: sub_expr,
    name_id: 0,
  });
  let p_end = u32::try_from(plan.project_item_li.len())?;
  plan.root = plan.push_node(PlanNode::Project {
    input: outer_scan,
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
      sql_type: SqlType::Int8,
      type_mod: -1,
      elem_type: None,
      enum_type_oid: None,
      nullable: true,
      hidden: false,
    },
  ];

  let outer_scan_cnt = Rc::new(Cell::new(0));
  let inner_scan_cnt = Rc::new(Cell::new(0));
  let seen_filter = Rc::new(RefCell::new(None));
  let seen_plan = Rc::new(RefCell::new(None));
  let plan_rc = Rc::new(plan);
  let leaf = Rc::new(RefCell::new(LocalFilterLeaf {
    outer: TableSpec {
      schema: vec![SqlType::Int8, SqlType::Int8],
      rows: spec.outer_rows,
      scan_cnt: outer_scan_cnt,
    },
    inner: TableSpec {
      schema: spec.inner_schema,
      rows: spec.inner_rows,
      scan_cnt: Rc::clone(&inner_scan_cnt),
    },
    plan: Rc::new(RefCell::new(Rc::clone(&plan_rc))),
    seen_filter: Rc::clone(&seen_filter),
    seen_plan: Rc::clone(&seen_plan),
  }));
  let exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::clone(&plan_rc), leaf)?;
  Ok(CompiledLocalPlan {
    exec,
    inner_scan_cnt,
    seen_filter,
    seen_plan,
    local_ids,
    corr_id: corr_eq,
    corr_plan: plan_rc,
  })
}

fn expr_uses_outer(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.expr.node(id) {
      Some(ExprNode::Param(slot))
        if matches!(plan.slot_li.get(*slot as usize), Some(Slot::OuterRef(_))) =>
      {
        return true;
      }
      Some(ExprNode::And(left, right))
      | Some(ExprNode::Binary { left, right, .. })
      | Some(ExprNode::Or(left, right))
      | Some(ExprNode::IsDistinct { left, right, .. })
      | Some(ExprNode::NullIf(left, right)) => {
        stack.push(*left);
        stack.push(*right);
      }
      Some(ExprNode::Unary { arg, .. })
      | Some(ExprNode::Cast { arg, .. })
      | Some(ExprNode::Not(arg)) => stack.push(*arg),
      _ => {}
    }
  }
  false
}

fn expr_contains(plan: &PlanRef<'_>, root: ExprId, targets: &[ExprId]) -> Vec<ExprId> {
  let mut found = Vec::new();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if targets.contains(&id) {
      found.push(id);
    }
    match plan.expr.node(id) {
      Some(ExprNode::And(left, right))
      | Some(ExprNode::Binary { left, right, .. })
      | Some(ExprNode::Or(left, right))
      | Some(ExprNode::IsDistinct { left, right, .. })
      | Some(ExprNode::NullIf(left, right)) => {
        stack.push(*left);
        stack.push(*right);
      }
      Some(ExprNode::Unary { arg, .. })
      | Some(ExprNode::Cast { arg, .. })
      | Some(ExprNode::Not(arg)) => stack.push(*arg),
      _ => {}
    }
  }
  found
}

fn num(value: i64) -> OwnedDatum {
  OwnedDatum::Numeric(SqlDecimal::from(value))
}

#[test]
fn scan_filter_local_range_is_pushed_as_clean_inner_filter() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let compiled = compile_local_plan(LocalFilterSpec {
      outer_rows: vec![
        vec![int(1), int(1)],
        vec![int(2), int(2)],
        vec![int(3), int(3)],
        vec![int(4), int(4)],
        vec![int(5), OwnedDatum::Null],
      ],
      inner_rows: vec![
        vec![int(1), int(5)],
        vec![int(1), int(10)],
        vec![int(1), int(15)],
        vec![int(1), int(20)],
        vec![int(1), int(25)],
        vec![int(2), int(10)],
        vec![int(2), int(19)],
        vec![int(2), OwnedDatum::Null],
        vec![OwnedDatum::Null, int(12)],
      ],
      inner_schema: vec![SqlType::Int8, SqlType::Int8],
      filter_on_scan: true,
      with_ilike: false,
    })?;
    let CompiledLocalPlan {
      mut exec,
      inner_scan_cnt,
      seen_filter,
      seen_plan,
      local_ids,
      corr_id,
      corr_plan,
    } = compiled;
    let rows = drain_exec(&mut exec).await?;
    assert_eq!(inner_scan_cnt.get(), 1, "inner scan must run once");
    assert_eq!(
      rows,
      vec![
        vec![int(1), num(25)],
        vec![int(2), num(29)],
        vec![int(3), OwnedDatum::Null],
        vec![int(4), OwnedDatum::Null],
        vec![int(5), OwnedDatum::Null],
      ]
    );
    let filter = seen_filter
      .borrow()
      .expect("inner scan must keep local predicates");
    let seen_plan = seen_plan.borrow();
    let seen_ref = PlanIr::as_ref(seen_plan.as_ref().expect("seen plan"));
    assert!(!expr_uses_outer(&seen_ref, filter));
    assert!(expr_contains(&seen_ref, filter, &local_ids).len() == local_ids.len());
    assert!(expr_contains(&seen_ref, filter, &[corr_id]).is_empty());
    assert!(expr_contains(&PlanIr::as_ref(&corr_plan), corr_id, &[corr_id]) == vec![corr_id]);
    Ok(())
  }))
}

#[test]
fn filter_above_scan_keeps_local_range_on_clean_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut exec = {
      let compiled = compile_local_plan(LocalFilterSpec {
        outer_rows: vec![vec![int(1), int(1)], vec![int(2), int(2)]],
        inner_rows: vec![
          vec![int(1), int(9)],
          vec![int(1), int(12)],
          vec![int(1), int(18)],
          vec![int(2), int(20)],
          vec![int(2), int(11)],
        ],
        inner_schema: vec![SqlType::Int8, SqlType::Int8],
        filter_on_scan: false,
        with_ilike: false,
      })?;
      assert_eq!(compiled.inner_scan_cnt.get(), 0);
      let filter = compiled
        .seen_filter
        .borrow()
        .expect("filter above scan must be folded into scan plan");
      let seen_plan = compiled.seen_plan.borrow();
      let seen_ref = PlanIr::as_ref(seen_plan.as_ref().expect("seen plan"));
      assert!(!expr_uses_outer(&seen_ref, filter));
      assert_eq!(
        expr_contains(&seen_ref, filter, &compiled.local_ids).len(),
        compiled.local_ids.len()
      );
      assert!(expr_contains(&seen_ref, filter, &[compiled.corr_id]).is_empty());
      compiled.exec
    };
    let rows = drain_exec(&mut exec).await?;
    assert_eq!(rows, vec![vec![int(1), num(30)], vec![int(2), num(11)]]);
    Ok(())
  }))
}

#[test]
fn local_filter_handles_empty_null_and_unpushable_predicates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Empty inner input still scans once and returns SQL NULL.
    let mut empty = compile_local_plan(LocalFilterSpec {
      outer_rows: vec![vec![int(1), int(1)], vec![int(2), OwnedDatum::Null]],
      inner_rows: Vec::new(),
      inner_schema: vec![SqlType::Int8, SqlType::Int8],
      filter_on_scan: true,
      with_ilike: false,
    })?;
    let rows = drain_exec(&mut empty.exec).await?;
    assert_eq!(empty.inner_scan_cnt.get(), 1);
    assert_eq!(
      rows,
      vec![
        vec![int(1), OwnedDatum::Null],
        vec![int(2), OwnedDatum::Null],
      ]
    );
    assert!(!expr_uses_outer(
      &PlanIr::as_ref(empty.seen_plan.borrow().as_ref().expect("seen plan")),
      empty.seen_filter.borrow().expect("local filter")
    ));

    // All-NULL inner keys and values never match a correlation key.
    let mut nulls = compile_local_plan(LocalFilterSpec {
      outer_rows: vec![vec![int(1), int(1)], vec![int(2), OwnedDatum::Null]],
      inner_rows: vec![
        vec![OwnedDatum::Null, OwnedDatum::Null],
        vec![int(1), OwnedDatum::Null],
      ],
      inner_schema: vec![SqlType::Int8, SqlType::Int8],
      filter_on_scan: true,
      with_ilike: false,
    })?;
    let rows = drain_exec(&mut nulls.exec).await?;
    assert_eq!(nulls.inner_scan_cnt.get(), 1);
    assert_eq!(
      rows,
      vec![
        vec![int(1), OwnedDatum::Null],
        vec![int(2), OwnedDatum::Null],
      ]
    );

    // ILIKE is local-only but must stay in the clean scan filter and evaluate once.
    let mut ilike = compile_local_plan(LocalFilterSpec {
      outer_rows: vec![vec![int(1), int(1)], vec![int(2), int(2)]],
      inner_rows: vec![
        vec![int(1), int(12), text("apple")],
        vec![int(1), int(13), text("banana")],
        vec![int(1), int(18), text("apricot")],
        vec![int(2), int(15), text("avocado")],
        vec![int(2), int(15), text("berry")],
      ],
      inner_schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Text],
      filter_on_scan: true,
      with_ilike: true,
    })?;
    let rows = drain_exec(&mut ilike.exec).await?;
    assert_eq!(ilike.inner_scan_cnt.get(), 1);
    assert_eq!(rows, vec![vec![int(1), num(30)], vec![int(2), num(15)]]);
    let filter = ilike.seen_filter.borrow().expect("local filter");
    let seen_plan = ilike.seen_plan.borrow();
    let seen_ref = PlanIr::as_ref(seen_plan.as_ref().expect("seen plan"));
    assert!(!expr_uses_outer(&seen_ref, filter));
    assert_eq!(
      expr_contains(&seen_ref, filter, &ilike.local_ids).len(),
      ilike.local_ids.len()
    );
    Ok(())
  }))
}
