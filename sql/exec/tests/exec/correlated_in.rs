//! r7d16: single-pass hash decorrelation for correlated and column-LHS `IN` / `ROW IN`.

use std::{
  cell::{Cell, RefCell},
  env, error, fs, process,
  rc::Rc,
};

use anydb_base::{ColId, OwnedDatum, SqlDecimal, SqlType, TableId, TierPolicy, TimeoutBudget};
use anydb_exec::{
  BoundScalar, ChunkRowsExec, CorrelatedExecMode, CorrelatedMode, CorrelatedSubqueryExec,
  CorrelatedSubqueryPlan, CorrelatedSubquerySpec, DataRow, DecorrelatedIn, Error as ExecError,
  ExecContext, HioSpillDevice, LeafBuilder, OuterKeyExpr, OuterRowCell, PhysExec, Predicate,
  Result as ExecResult, RowChunkSource, ScalarExpr, ScanExec, SequenceExec, SequenceMeta,
  SequenceState, SlotValue, SpillBackend, SpillManager, SubqueryCell, ValuesExec, compile_rc,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode, UnaryOp};
use anydb_plan::{
  ExprTy, OuterRef, OutputCol, PlanId, PlanIr, PlanNode, PlanRef, ProjectItem, ScanNode,
  SequenceCall, SequenceCallKind, Slot, SubqueryKind, SubqueryRef,
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use bigdecimal::BigDecimal;
use hio::{MockRuntime, sync::AbortSource};

type TestResult = Result<(), Box<dyn error::Error>>;

const OUTER_TABLE_ID: u64 = 101;
const INNER_TABLE_ID: u64 = 102;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn int4(value: i32) -> OwnedDatum {
  OwnedDatum::Int4(value)
}

fn decimal(text: &str) -> OwnedDatum {
  OwnedDatum::Numeric(SqlDecimal::finite(
    text.parse::<BigDecimal>().expect("valid decimal"),
  ))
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
  batch_size: usize,
  scan_cnt: Rc<Cell<usize>>,
}

struct TestLeaf {
  outer: TableSpec,
  inner: TableSpec,
}

impl LeafBuilder for TestLeaf {
  fn build_leaf(&mut self, plan: &PlanRef<'_>, id: PlanId) -> ExecResult<Option<Box<PhysExec>>> {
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
    scope_id: None,
    col_li: start..end,
    key_slot: None,
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

type CompiledInPlan = (PhysExec, Rc<Cell<usize>>, Rc<Cell<usize>>);

struct InFilterSpec<'a> {
  outer_schema: Vec<SqlType>,
  outer_rows: Vec<DataRow>,
  inner_schema: Vec<SqlType>,
  inner_rows: Vec<DataRow>,
  left_col_li: &'a [usize],
  correlated: bool,
  negated: bool,
  distinct_inner: bool,
  batch_size: usize,
}

/// Builds a compiled `SELECT * FROM outer WHERE <left_cols> [NOT] IN (SELECT <val_cols> FROM inner [WHERE inner.k = outer.k])`.
/// When `correlated` is `true`, inner col 0 is matched against outer col 0 (`inner.k = outer.k`)
/// and inner value cols are `1..=left_cols.len()`.
/// When `correlated` is `false`, inner value cols are `0..left_cols.len()`.
fn compile_in_filter_plan(spec: InFilterSpec<'_>) -> Result<CompiledInPlan, Box<dyn error::Error>> {
  let InFilterSpec {
    outer_schema,
    outer_rows,
    inner_schema,
    inner_rows,
    left_col_li,
    correlated,
    negated,
    distinct_inner,
    batch_size,
  } = spec;
  let mut plan = PlanIr::default();
  let outer_scan = push_scan(&mut plan, OUTER_TABLE_ID, outer_schema.len())?;
  let inner_scan = push_scan(&mut plan, INNER_TABLE_ID, inner_schema.len())?;

  let inner_root = if correlated {
    let inner_k = plan.push_expr(ExprNode::Column(0), ty(inner_schema[0]))?;
    let outer_slot = plan.push_slot(Slot::OuterRef(OuterRef {
      depth: 1,
      col_slot: 0,
    }))?;
    let outer_k = plan.push_expr(ExprNode::Param(outer_slot), ty(outer_schema[0]))?;
    let corr_eq = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: inner_k,
        right: outer_k,
      },
      ty(SqlType::Bool),
    )?;
    let filter_id = plan.push_node(PlanNode::Filter {
      input: inner_scan,
      pred: corr_eq,
    })?;
    let p_start = u32::try_from(plan.project_item_li.len())?;
    for idx in 0..left_col_li.len() {
      let col_slot = idx + 1;
      let expr = plan.push_expr(
        ExprNode::Column(u32::try_from(col_slot)?),
        ty(inner_schema[col_slot]),
      )?;
      plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
    }
    let p_end = u32::try_from(plan.project_item_li.len())?;
    let proj_id = plan.push_node(PlanNode::Project {
      input: filter_id,
      item_li: p_start..p_end,
    })?;
    if distinct_inner {
      plan.push_node(PlanNode::Distinct {
        input: proj_id,
        on_li: 0..0,
      })?
    } else {
      proj_id
    }
  } else {
    let p_start = u32::try_from(plan.project_item_li.len())?;
    for (idx, &col_ty) in inner_schema.iter().enumerate().take(left_col_li.len()) {
      let expr = plan.push_expr(ExprNode::Column(u32::try_from(idx)?), ty(col_ty))?;
      plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
    }
    let p_end = u32::try_from(plan.project_item_li.len())?;
    plan.push_node(PlanNode::Project {
      input: inner_scan,
      item_li: p_start..p_end,
    })?
  };

  let l_start = u32::try_from(plan.expr_arg_li.len())?;
  for &col in left_col_li {
    let expr = plan.push_expr(ExprNode::Column(u32::try_from(col)?), ty(outer_schema[col]))?;
    plan.push_expr_arg(expr)?;
  }
  let l_end = u32::try_from(plan.expr_arg_li.len())?;

  let kind = if left_col_li.len() == 1 {
    SubqueryKind::In
  } else {
    SubqueryKind::RowIn
  };
  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: inner_root,
    kind,
    left_li: l_start..l_end,
    elem_ty: SqlType::Unknown,
  }))?;
  let sub_expr = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Bool))?;
  let pred_expr = if negated {
    plan.push_expr(ExprNode::Not(sub_expr), ty(SqlType::Bool))?
  } else {
    sub_expr
  };
  let root = plan.push_node(PlanNode::Filter {
    input: outer_scan,
    pred: pred_expr,
  })?;
  plan.root = root;
  plan.output_li = outer_schema
    .iter()
    .map(|&sql_type| OutputCol {
      name_id: 0,
      sql_type,
      type_mod: -1,
      elem_type: None,
      enum_type_oid: None,
      nullable: true,
      hidden: false,
    })
    .collect();

  let outer_scan_cnt = Rc::new(Cell::new(0));
  let inner_scan_cnt = Rc::new(Cell::new(0));
  let leaf = Rc::new(RefCell::new(TestLeaf {
    outer: TableSpec {
      schema: outer_schema,
      rows: outer_rows,
      batch_size,
      scan_cnt: Rc::clone(&outer_scan_cnt),
    },
    inner: TableSpec {
      schema: inner_schema,
      rows: inner_rows,
      batch_size,
      scan_cnt: Rc::clone(&inner_scan_cnt),
    },
  }));
  let exec = compile_rc::<PgDialect, NoSysView, _>(Rc::new(plan), leaf)?;
  Ok((exec, outer_scan_cnt, inner_scan_cnt))
}

async fn drain_exec(
  exec: &mut PhysExec,
  ctx: &mut ExecContext<PgDialect, NoSysView>,
) -> ExecResult<Vec<DataRow>> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

#[test]
fn decorrelated_in_scans_inner_once_and_preserves_3vl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // Outer rows: (k, x, row_id)
    // k=1: inner has {10, 20}
    // k=2: inner has {10, NULL}
    // k=3: inner has {NULL}
    // k=4: inner is empty
    // k=NULL: outer correlation key is NULL -> empty candidate set
    let outer_schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let outer_rows = vec![
      vec![int(1), int(10), int(1)],
      vec![int(1), int(99), int(2)],
      vec![int(1), OwnedDatum::Null, int(3)],
      vec![int(2), int(10), int(4)],
      vec![int(2), int(99), int(5)],
      vec![int(2), OwnedDatum::Null, int(6)],
      vec![int(3), int(10), int(7)],
      vec![int(3), OwnedDatum::Null, int(8)],
      vec![int(4), int(10), int(9)],
      vec![int(4), OwnedDatum::Null, int(10)],
      vec![OwnedDatum::Null, int(10), int(11)],
      vec![OwnedDatum::Null, OwnedDatum::Null, int(12)],
    ];
    let inner_schema = vec![SqlType::Int8, SqlType::Int8];
    let inner_rows = vec![
      vec![int(1), int(10)],
      vec![int(1), int(10)], // duplicate key
      vec![int(1), int(20)],
      vec![int(2), int(10)],
      vec![int(2), OwnedDatum::Null],
      vec![int(3), OwnedDatum::Null],
      vec![OwnedDatum::Null, int(10)], // NULL inner correlation key must not match
    ];

    // Correlated IN (WHERE x IN (SELECT v FROM inner WHERE inner.k = outer.k))
    let (mut exec_in, outer_cnt, inner_cnt) = compile_in_filter_plan(InFilterSpec {
      outer_schema: outer_schema.clone(),
      outer_rows: outer_rows.clone(),
      inner_schema: inner_schema.clone(),
      inner_rows: inner_rows.clone(),
      left_col_li: &[1],
      correlated: true,
      negated: false,
      distinct_inner: true,
      batch_size: 3,
    })?;
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
    let in_rows = drain_exec(&mut exec_in, &mut ctx).await?;
    let in_ids: Vec<i64> = in_rows
      .into_iter()
      .map(|r| match r[2] {
        OwnedDatum::Int8(v) => v,
        _ => -1,
      })
      .collect();
    assert_eq!(in_ids, vec![1, 4]);
    assert_eq!(outer_cnt.get(), 1);
    assert_eq!(
      inner_cnt.get(),
      1,
      "correlated IN must scan inner table exactly once"
    );

    // Correlated NOT IN (WHERE x NOT IN (SELECT v FROM inner WHERE inner.k = outer.k))
    // True ONLY when candidate set is empty (rows 9, 10, 11, 12) OR non-null & no NULL in group (row 2).
    let (mut exec_not_in, _, inner_cnt_not) = compile_in_filter_plan(InFilterSpec {
      outer_schema,
      outer_rows,
      inner_schema,
      inner_rows,
      left_col_li: &[1],
      correlated: true,
      negated: true,
      distinct_inner: false,
      batch_size: 3,
    })?;
    let not_in_rows = drain_exec(&mut exec_not_in, &mut ctx).await?;
    let not_in_ids: Vec<i64> = not_in_rows
      .into_iter()
      .map(|r| match r[2] {
        OwnedDatum::Int8(v) => v,
        _ => -1,
      })
      .collect();
    assert_eq!(not_in_ids, vec![2, 9, 10, 11, 12]);
    assert_eq!(
      inner_cnt_not.get(),
      1,
      "correlated NOT IN must scan inner table exactly once"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn decorrelated_row_in_preserves_multi_col_nullability_and_3vl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let outer_schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let outer_rows = vec![
      // Group 1: inner has (1, 2), (1, NULL), (NULL, 5), (3, 4)
      vec![int(1), int(1), int(2), int(1)], // (1, 2) -> TRUE
      vec![int(1), int(1), int(9), int(2)], // (1, 9) vs (1, NULL) -> NULL
      vec![int(1), int(2), int(2), int(3)], // (2, 2) vs (1, NULL) -> FALSE, vs (NULL, 5) -> FALSE
      vec![int(1), int(2), int(5), int(4)], // (2, 5) vs (NULL, 5) -> NULL
      vec![int(1), int(1), OwnedDatum::Null, int(5)], // (1, NULL) vs (1, 2) -> NULL
      vec![int(1), int(9), OwnedDatum::Null, int(6)], // (9, NULL) vs (NULL, 5) -> NULL! (disjoint masks)
      vec![int(1), OwnedDatum::Null, OwnedDatum::Null, int(7)], // (NULL, NULL) -> NULL
      // Group 2: inner has ONLY (10, 20)
      vec![int(2), int(10), OwnedDatum::Null, int(8)], // (10, NULL) vs (10, 20) -> NULL
      vec![int(2), int(99), OwnedDatum::Null, int(9)], // (99, NULL) vs (10, 20) -> FALSE
      vec![int(2), OwnedDatum::Null, int(20), int(10)], // (NULL, 20) vs (10, 20) -> NULL
      vec![int(2), OwnedDatum::Null, int(99), int(11)], // (NULL, 99) vs (10, 20) -> FALSE
      // Group 3: inner has (NULL, NULL)
      vec![int(3), int(7), int(8), int(12)], // (7, 8) vs (NULL, NULL) -> NULL
      // Group 4: empty
      vec![int(4), OwnedDatum::Null, OwnedDatum::Null, int(13)], // empty -> FALSE
    ];
    let inner_schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let inner_rows = vec![
      vec![int(1), int(1), int(2)],
      vec![int(1), int(1), OwnedDatum::Null],
      vec![int(1), OwnedDatum::Null, int(5)],
      vec![int(1), int(3), int(4)],
      vec![int(2), int(10), int(20)],
      vec![int(3), OwnedDatum::Null, OwnedDatum::Null],
    ];

    let (mut exec_in, _, inner_cnt) = compile_in_filter_plan(InFilterSpec {
      outer_schema: outer_schema.clone(),
      outer_rows: outer_rows.clone(),
      inner_schema: inner_schema.clone(),
      inner_rows: inner_rows.clone(),
      left_col_li: &[1, 2],
      correlated: true,
      negated: false,
      distinct_inner: false,
      batch_size: 4,
    })?;
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
    let in_ids: Vec<i64> = drain_exec(&mut exec_in, &mut ctx)
      .await?
      .into_iter()
      .map(|r| match r[3] {
        OwnedDatum::Int8(v) => v,
        _ => -1,
      })
      .collect();
    assert_eq!(in_ids, vec![1]);
    assert_eq!(inner_cnt.get(), 1);

    let (mut exec_not_in, _, inner_cnt_not) = compile_in_filter_plan(InFilterSpec {
      outer_schema,
      outer_rows,
      inner_schema,
      inner_rows,
      left_col_li: &[1, 2],
      correlated: true,
      negated: true,
      distinct_inner: false,
      batch_size: 4,
    })?;
    let not_in_ids: Vec<i64> = drain_exec(&mut exec_not_in, &mut ctx)
      .await?
      .into_iter()
      .map(|r| match r[3] {
        OwnedDatum::Int8(v) => v,
        _ => -1,
      })
      .collect();
    assert_eq!(not_in_ids, vec![3, 9, 11, 13]);
    assert_eq!(inner_cnt_not.get(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn decorrelated_uncorrelated_in_and_empty_sets_scan_once() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // 40 outer rows, 20 inner rows -> uncorrelated column-LHS `IN` must scan inner ONCE.
    let outer_schema = vec![SqlType::Int8];
    let outer_rows: Vec<DataRow> = (0..40).map(|v| vec![int(v)]).collect();
    let inner_schema = vec![SqlType::Int8];
    let inner_rows: Vec<DataRow> = (0..20).map(|v| vec![int(v * 2)]).collect();

    let (mut exec, outer_cnt, inner_cnt) = compile_in_filter_plan(InFilterSpec {
      outer_schema: outer_schema.clone(),
      outer_rows: outer_rows.clone(),
      inner_schema: inner_schema.clone(),
      inner_rows: inner_rows.clone(),
      left_col_li: &[0],
      correlated: false,
      negated: false,
      distinct_inner: false,
      batch_size: 5,
    })?;
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
    let rows = drain_exec(&mut exec, &mut ctx).await?;
    assert_eq!(rows.len(), 20);
    assert_eq!(outer_cnt.get(), 1);
    assert_eq!(
      inner_cnt.get(),
      1,
      "uncorrelated IN with column LHS must scan inner once across all 40 outer rows"
    );

    // Empty inner set with NULL outer values: `NULL IN ()` -> FALSE, `NULL NOT IN ()` -> TRUE.
    let (mut exec_empty_in, ..) = compile_in_filter_plan(InFilterSpec {
      outer_schema: outer_schema.clone(),
      outer_rows: vec![vec![OwnedDatum::Null], vec![int(1)]],
      inner_schema: inner_schema.clone(),
      inner_rows: Vec::new(),
      left_col_li: &[0],
      correlated: false,
      negated: false,
      distinct_inner: false,
      batch_size: 5,
    })?;
    assert!(drain_exec(&mut exec_empty_in, &mut ctx).await?.is_empty());

    let (mut exec_empty_not_in, ..) = compile_in_filter_plan(InFilterSpec {
      outer_schema,
      outer_rows: vec![vec![OwnedDatum::Null], vec![int(1)]],
      inner_schema,
      inner_rows: Vec::new(),
      left_col_li: &[0],
      correlated: false,
      negated: true,
      distinct_inner: false,
      batch_size: 5,
    })?;
    assert_eq!(drain_exec(&mut exec_empty_not_in, &mut ctx).await?.len(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn decorrelated_in_evaluates_lhs_once_per_outer_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // Wrap 3 outer rows with `nextval('lhs_seq')`, appending col 1 (`seq_val`).
    // Inner has 100 rows across batches for k=1 and empty for k=2.
    // Even with spilled / multi-batch inner rows, each outer row must advance `lhs_seq` once.
    let state = Rc::new(RefCell::new(SequenceState::new()));
    let seq_meta = SequenceMeta {
      start: 1,
      increment: 1,
      min_value: 1,
      max_value: 1_000,
      cycle: false,
    };
    let outer_base = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![vec![int(1)], vec![int(1)], vec![int(2)]],
    )));
    let outer_seq = SequenceExec::new(
      outer_base,
      vec![SqlType::Int8, SqlType::Int8],
      vec![SequenceCall {
        kind: SequenceCallKind::NextVal,
        name: String::from("lhs_seq"),
      }],
    )?
    .with_state(Rc::clone(&state))
    .with_meta(seq_meta);

    let mut inner_rows = Vec::new();
    for v in 1..=50 {
      inner_rows.push(vec![int(1), int(v * 10)]);
    }
    inner_rows.push(vec![int(1), int(2)]); // matches 2nd outer row (seq=2)
    let inner_scan_cnt = Rc::new(Cell::new(0));
    let inner_exec = PhysExec::Scan(Box::new(ScanExec::Chunk(ChunkRowsExec::new(
      vec![SqlType::Int8, SqlType::Int8],
      Box::new(CountingRowSource::new(
        inner_rows,
        7,
        Rc::clone(&inner_scan_cnt),
      )),
    ))));

    let shared = SubqueryCell::default();
    let outer_cell = OuterRowCell::default();
    let mut plan = PlanIr::default();
    let sub_plan_id = plan.push_node(PlanNode::SingleRow)?;
    let slot = plan.push_slot(Slot::Subquery(SubqueryRef {
      plan: sub_plan_id,
      kind: SubqueryKind::In,
      left_li: 0..0,
      elem_ty: SqlType::Unknown,
    }))?;
    let sub_expr = plan.push_expr(ExprNode::Param(slot), ty(SqlType::Bool))?;
    let pred = Predicate::Bound(ScalarExpr::Bound(Box::new(BoundScalar {
      plan: Rc::new(plan),
      expr: sub_expr,
      slot: Rc::new(SlotValue {
        subquery_shared: Some(Rc::clone(&shared)),
        ..SlotValue::default()
      }),
    })));

    let mut exec = PhysExec::CorrelatedSubquery(Box::new(CorrelatedSubqueryExec::new(
      CorrelatedSubquerySpec {
        out_ty: vec![SqlType::Int8, SqlType::Int8],
        input: Box::new(PhysExec::Sequence(Box::new(outer_seq))),
        mode: CorrelatedMode::Filter(Box::new(pred)),
        plan_li: vec![CorrelatedSubqueryPlan {
          kind: SubqueryKind::In,
          left_li: vec![ScalarExpr::Col(1)],
          elem_ty: SqlType::Unknown,
          mode: CorrelatedExecMode::HashIn(Box::new(DecorrelatedIn {
            inner: Some(Box::new(inner_exec)),
            inner_corr_key_li: vec![ScalarExpr::Col(0)],
            outer_corr_key_li: vec![OuterKeyExpr::Col(0)],
            inner_val_li: vec![ScalarExpr::Col(1)],
            spill_schema: vec![SqlType::Int8, SqlType::Int8],
            work_mem: 64 * 1024,
            spill: None,
            state: None,
          })),
          index: sub_plan_id.index(),
          cacheable: false,
          cached: None,
        }],
        outer: outer_cell,
        parent_outer: None,
        subquery: shared,
      },
    )));
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
    let rows = drain_exec(&mut exec, &mut ctx).await?;
    assert_eq!(rows, vec![vec![int(1), int(2)]]);
    assert_eq!(inner_scan_cnt.get(), 1);

    // Next sequence call must yield 4 (exactly 3 outer rows consumed 1, 2, 3).
    let mut follow_up = PhysExec::Sequence(Box::new(
      SequenceExec::new(
        Box::new(PhysExec::Values(ValuesExec::new(
          vec![SqlType::Int8],
          vec![vec![int(0)]],
        ))),
        vec![SqlType::Int8, SqlType::Int8],
        vec![SequenceCall {
          kind: SequenceCallKind::NextVal,
          name: String::from("lhs_seq"),
        }],
      )?
      .with_state(state)
      .with_meta(seq_meta),
    ));
    let next_row = drain_exec(&mut follow_up, &mut ctx).await?;
    assert_eq!(next_row[0][1], int(4));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn decorrelated_in_enforces_work_mem_and_spills_preserving_3vl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // 1) Without spill manager and tight `work_mem`, DecorrelatedIn must reject with WorkMemExceeded.
    let mut plan = PlanIr::default();
    let sub_id = plan.push_node(PlanNode::SingleRow)?;
    let slot = plan.push_slot(Slot::Subquery(SubqueryRef {
      plan: sub_id,
      kind: SubqueryKind::In,
      left_li: 0..0,
      elem_ty: SqlType::Unknown,
    }))?;
    let sub_expr = plan.push_expr(ExprNode::Param(slot), ty(SqlType::Bool))?;
    let shared = SubqueryCell::default();
    let pred = Predicate::Bound(ScalarExpr::Bound(Box::new(BoundScalar {
      plan: Rc::new(plan),
      expr: sub_expr,
      slot: Rc::new(SlotValue {
        subquery_shared: Some(Rc::clone(&shared)),
        ..SlotValue::default()
      }),
    })));
    let big_inner: Vec<DataRow> = (0..100).map(|v| vec![int(v % 5), int(v)]).collect();
    let mut unspilled = PhysExec::CorrelatedSubquery(Box::new(CorrelatedSubqueryExec::new(
      CorrelatedSubquerySpec {
        out_ty: vec![SqlType::Int8, SqlType::Int8],
        input: Box::new(PhysExec::Values(ValuesExec::new(
          vec![SqlType::Int8, SqlType::Int8],
          vec![vec![int(1), int(11)]],
        ))),
        mode: CorrelatedMode::Filter(Box::new(pred)),
        plan_li: vec![CorrelatedSubqueryPlan {
          kind: SubqueryKind::In,
          left_li: vec![ScalarExpr::Col(1)],
          elem_ty: SqlType::Unknown,
          mode: CorrelatedExecMode::HashIn(Box::new(DecorrelatedIn {
            inner: Some(Box::new(PhysExec::Values(ValuesExec::new(
              vec![SqlType::Int8, SqlType::Int8],
              big_inner.clone(),
            )))),
            inner_corr_key_li: vec![ScalarExpr::Col(0)],
            outer_corr_key_li: vec![OuterKeyExpr::Col(0)],
            inner_val_li: vec![ScalarExpr::Col(1)],
            spill_schema: vec![SqlType::Int8, SqlType::Int8],
            work_mem: 64,
            spill: None,
            state: None,
          })),
          index: sub_id.index(),
          cacheable: false,
          cached: None,
        }],
        outer: OuterRowCell::default(),
        parent_outer: None,
        subquery: shared,
      },
    )));
    let mut no_spill_ctx =
      ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty()).with_work_mem(64);
    let err = drain_exec(&mut unspilled, &mut no_spill_ctx)
      .await
      .expect_err("resident index over tight work_mem without spill must fail");
    assert!(matches!(err, ExecError::WorkMemExceeded));

    // 2) Compiled correlated ROW IN and IN with tiny work_mem=64 and spill dir:
    //    must spill, keep O(1) partition streaming when a single partition > 64B,
    //    and preserve exact 3VL for IN, NOT IN, ROW IN, NULLs, and reset().
    let spill_root = env::temp_dir().join(format!("anydb-exec-r7d16-spill-{}", process::id()));
    fs::create_dir_all(&spill_root)?;
    let _ = HioSpillDevice::new(spill_root.clone());

    let outer_schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let outer_rows = vec![
      vec![int(1), int(10), int(20), int(1)],          // hit
      vec![int(1), int(10), int(99), int(2)],          // vs (10, NULL) -> NULL
      vec![int(1), int(99), int(99), int(3)],          // miss -> FALSE
      vec![int(2), int(10), OwnedDatum::Null, int(4)], // partial NULL outer vs (10, 20) -> NULL
      vec![int(2), int(77), OwnedDatum::Null, int(5)], // partial NULL outer miss -> FALSE
      vec![int(3), int(1), int(2), int(6)],            // empty group -> FALSE
    ];
    let inner_schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let mut spill_inner_rows: Vec<DataRow> = (0..120)
      .map(|i| vec![int(1), int(1000 + i), int(2000 + i)])
      .collect();
    spill_inner_rows.push(vec![int(1), int(10), int(20)]);
    spill_inner_rows.push(vec![int(1), int(10), OwnedDatum::Null]);
    spill_inner_rows.push(vec![int(2), int(10), int(20)]);

    let (mut exec_spilled_in, _, inner_cnt) = compile_in_filter_plan(InFilterSpec {
      outer_schema: outer_schema.clone(),
      outer_rows: outer_rows.clone(),
      inner_schema: inner_schema.clone(),
      inner_rows: spill_inner_rows.clone(),
      left_col_li: &[1, 2],
      correlated: true,
      negated: false,
      distinct_inner: false,
      batch_size: 13,
    })?;
    let mut spill_ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty())
      .with_work_mem(64)
      .with_spill_dir(spill_root.clone());
    let rows1 = drain_exec(&mut exec_spilled_in, &mut spill_ctx).await?;
    assert_eq!(rows1.len(), 1);
    assert_eq!(rows1[0][3], int(1));
    assert_eq!(inner_cnt.get(), 1);

    // Reset and re-run spilled correlated ROW IN -> identical result, inner scanned once more.
    exec_spilled_in.reset()?;
    let rows2 = drain_exec(&mut exec_spilled_in, &mut spill_ctx).await?;
    assert_eq!(rows2, rows1);
    assert_eq!(inner_cnt.get(), 2);

    // Spilled correlated ROW NOT IN -> rows 3, 5, 6.
    let (mut exec_spilled_not_in, ..) = compile_in_filter_plan(InFilterSpec {
      outer_schema,
      outer_rows,
      inner_schema,
      inner_rows: spill_inner_rows,
      left_col_li: &[1, 2],
      correlated: true,
      negated: true,
      distinct_inner: false,
      batch_size: 13,
    })?;
    let not_rows = drain_exec(&mut exec_spilled_not_in, &mut spill_ctx).await?;
    let not_ids: Vec<i64> = not_rows
      .into_iter()
      .map(|r| match r[3] {
        OwnedDatum::Int8(v) => v,
        _ => -1,
      })
      .collect();
    assert_eq!(not_ids, vec![3, 5, 6]);

    // Uncorrelated spilled ROW IN (with partial NULL inner & partial NULL outer).
    let uncorr_outer = vec![
      vec![int(10), int(20), int(1)],
      vec![int(10), int(99), int(2)],
      vec![int(88), int(99), int(3)],
      vec![int(10), OwnedDatum::Null, int(4)],
      vec![int(88), OwnedDatum::Null, int(5)],
    ];
    let mut uncorr_inner: Vec<DataRow> = (0..120)
      .map(|i| vec![int(1000 + i), int(2000 + i)])
      .collect();
    uncorr_inner.push(vec![int(10), int(20)]);
    uncorr_inner.push(vec![int(10), OwnedDatum::Null]);
    let (mut exec_uncorr_not_in, _, uncorr_cnt) = compile_in_filter_plan(InFilterSpec {
      outer_schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      outer_rows: uncorr_outer,
      inner_schema: vec![SqlType::Int8, SqlType::Int8],
      inner_rows: uncorr_inner,
      left_col_li: &[0, 1],
      correlated: false,
      negated: true,
      distinct_inner: false,
      batch_size: 11,
    })?;
    let uncorr_ids: Vec<i64> = drain_exec(&mut exec_uncorr_not_in, &mut spill_ctx)
      .await?
      .into_iter()
      .map(|r| match r[2] {
        OwnedDatum::Int8(v) => v,
        _ => -1,
      })
      .collect();
    assert_eq!(uncorr_ids, vec![3, 5]);
    assert_eq!(uncorr_cnt.get(), 1);

    let _ = fs::remove_dir_all(&spill_root);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn decorrelated_in_handles_mixed_numeric_types_exact_ints_and_cancellation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // 1) Mixed numeric widths + exact 64-bit ints > 2^53.
    let base = (1_i64 << 56) + 1;
    let outer_schema = vec![SqlType::Int8, SqlType::Numeric, SqlType::Int8];
    let outer_rows = vec![
      vec![int(1), decimal("5.00"), int(base)],
      vec![int(1), decimal("5.00"), int(base + 1)],
      vec![int(2), decimal("7.50"), int(100)],
    ];
    let inner_schema = vec![SqlType::Int4, SqlType::Int8, SqlType::Int8];
    let inner_rows = vec![
      vec![int4(1), int(5), int(base)],
      vec![int4(2), decimal("7.5"), int(100)],
    ];
    let (mut exec, _, inner_cnt) = compile_in_filter_plan(InFilterSpec {
      outer_schema: outer_schema.clone(),
      outer_rows: outer_rows.clone(),
      inner_schema: inner_schema.clone(),
      inner_rows: inner_rows.clone(),
      left_col_li: &[1, 2],
      correlated: true,
      negated: false,
      distinct_inner: false,
      batch_size: 2,
    })?;
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
    let rows = drain_exec(&mut exec, &mut ctx).await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][2], int(base));
    assert_eq!(rows[1][2], int(100));
    assert_eq!(inner_cnt.get(), 1);

    // 2) Cancellation checkpoint stops inner materialization promptly.
    let (mut abort_exec, ..) = compile_in_filter_plan(InFilterSpec {
      outer_schema,
      outer_rows,
      inner_schema,
      inner_rows,
      left_col_li: &[1, 2],
      correlated: true,
      negated: false,
      distinct_inner: false,
      batch_size: 1,
    })?;
    let abort = AbortSource::new();
    abort.abort();
    let mut cancel_ctx =
      ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty()).with_abort(abort.token());
    let err = drain_exec(&mut abort_exec, &mut cancel_ctx)
      .await
      .expect_err("pre-cancelled context must abort correlated IN");
    assert!(matches!(err, ExecError::Canceled));

    // Unused helper sanity check so spill manager import is exercised directly.
    let _ = SpillManager::new(
      SpillBackend::Hio(HioSpillDevice::new(env::temp_dir())),
      1024,
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn decorrelated_exists_with_residual_scans_inner_once() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let outer_schema = vec![SqlType::Int8, SqlType::Int8];
    let inner_schema = vec![SqlType::Int8, SqlType::Int8];
    let outer_rows = vec![
      vec![int(1), int(10)],
      vec![int(1), int(11)],
      vec![int(1), int(99)],
      vec![int(2), int(20)],
      vec![int(3), int(30)],
      vec![OwnedDatum::Null, int(40)],
    ];
    let inner_rows = vec![
      vec![int(1), int(10)],
      vec![int(1), int(11)],
      vec![int(2), int(20)],
      vec![int(3), int(31)],
    ];

    let mut plan = PlanIr::default();
    let outer_scan = push_scan(&mut plan, OUTER_TABLE_ID, outer_schema.len())?;
    let inner_scan = push_scan(&mut plan, INNER_TABLE_ID, inner_schema.len())?;

    let inner_order = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let outer_order_slot = plan.push_slot(Slot::OuterRef(OuterRef {
      depth: 1,
      col_slot: 0,
    }))?;
    let outer_order = plan.push_expr(ExprNode::Param(outer_order_slot), ty(SqlType::Int8))?;
    let order_eq = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: inner_order,
        right: outer_order,
      },
      ty(SqlType::Bool),
    )?;
    let inner_supp = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
    let outer_supp_slot = plan.push_slot(Slot::OuterRef(OuterRef {
      depth: 1,
      col_slot: 1,
    }))?;
    let outer_supp = plan.push_expr(ExprNode::Param(outer_supp_slot), ty(SqlType::Int8))?;
    let supp_ne = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Ne,
        left: inner_supp,
        right: outer_supp,
      },
      ty(SqlType::Bool),
    )?;
    let inner_pred = plan.push_expr(ExprNode::And(order_eq, supp_ne), ty(SqlType::Bool))?;
    let inner_root = plan.push_node(PlanNode::Filter {
      input: inner_scan,
      pred: inner_pred,
    })?;
    let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
      plan: inner_root,
      kind: SubqueryKind::Exists,
      left_li: 0..0,
      elem_ty: SqlType::Unknown,
    }))?;
    let exists_expr = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Bool))?;
    let root = plan.push_node(PlanNode::Filter {
      input: outer_scan,
      pred: exists_expr,
    })?;
    plan.root = root;
    plan.output_li = outer_schema
      .iter()
      .map(|&sql_type| OutputCol {
        name_id: 0,
        sql_type,
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: true,
        hidden: false,
      })
      .collect();

    let outer_scan_cnt = Rc::new(Cell::new(0));
    let inner_scan_cnt = Rc::new(Cell::new(0));
    let leaf = Rc::new(RefCell::new(TestLeaf {
      outer: TableSpec {
        schema: outer_schema,
        rows: outer_rows,
        batch_size: 2,
        scan_cnt: Rc::clone(&outer_scan_cnt),
      },
      inner: TableSpec {
        schema: inner_schema,
        rows: inner_rows,
        batch_size: 2,
        scan_cnt: Rc::clone(&inner_scan_cnt),
      },
    }));
    let mut exec = compile_rc::<PgDialect, NoSysView, _>(Rc::new(plan), leaf)?;
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
    let rows = drain_exec(&mut exec, &mut ctx).await?;
    assert_eq!(
      rows,
      vec![
        vec![int(1), int(10)],
        vec![int(1), int(11)],
        vec![int(1), int(99)],
        vec![int(3), int(30)],
      ]
    );
    assert_eq!(
      inner_scan_cnt.get(),
      1,
      "EXISTS with inequality residual must hash-decorrelate and scan inner once"
    );
    Ok(())
  })
}

enum ExistsResidualSpec {
  SingleCmp {
    inner_col: u32,
    outer_col: u32,
    op: BinaryOp,
  },
  OrNeIsNull {
    inner_col: u32,
    outer_col: u32,
  },
}

type CompiledExistsPlan = (PhysExec, Rc<Cell<usize>>);

fn exists_inner_expr(plan: &mut PlanIr, col: u32, sql_type: SqlType) -> ExecResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Column(col), ty(sql_type))?)
}

fn exists_outer_expr(plan: &mut PlanIr, col_slot: u32, sql_type: SqlType) -> ExecResult<ExprId> {
  let slot = plan.push_slot(Slot::OuterRef(OuterRef { depth: 1, col_slot }))?;
  Ok(plan.push_expr(ExprNode::Param(slot), ty(sql_type))?)
}

/// Compiles `SELECT * FROM outer WHERE EXISTS (SELECT * FROM inner WHERE inner.k = outer.k AND <residual>)`.
fn compile_exists_filter_plan(
  outer_schema: Vec<SqlType>,
  outer_row_li: Vec<DataRow>,
  inner_schema: Vec<SqlType>,
  inner_row_li: Vec<DataRow>,
  batch_size: usize,
  spec: ExistsResidualSpec,
) -> Result<CompiledExistsPlan, Box<dyn error::Error>> {
  let mut plan = PlanIr::default();
  let outer_scan = push_scan(&mut plan, OUTER_TABLE_ID, outer_schema.len())?;
  let inner_scan = push_scan(&mut plan, INNER_TABLE_ID, inner_schema.len())?;
  let inner_k = exists_inner_expr(&mut plan, 0, inner_schema[0])?;
  let outer_k = exists_outer_expr(&mut plan, 0, outer_schema[0])?;
  let corr_eq = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: inner_k,
      right: outer_k,
    },
    ty(SqlType::Bool),
  )?;
  let residual = match spec {
    ExistsResidualSpec::SingleCmp {
      inner_col,
      outer_col,
      op,
    } => {
      let inner_val = exists_inner_expr(&mut plan, inner_col, inner_schema[inner_col as usize])?;
      let outer_val = exists_outer_expr(&mut plan, outer_col, outer_schema[outer_col as usize])?;
      plan.push_expr(
        ExprNode::Binary {
          op,
          left: inner_val,
          right: outer_val,
        },
        ty(SqlType::Bool),
      )?
    }
    ExistsResidualSpec::OrNeIsNull {
      inner_col,
      outer_col,
    } => {
      let inner_val = exists_inner_expr(&mut plan, inner_col, inner_schema[inner_col as usize])?;
      let outer_val = exists_outer_expr(&mut plan, outer_col, outer_schema[outer_col as usize])?;
      let ne = plan.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Ne,
          left: inner_val,
          right: outer_val,
        },
        ty(SqlType::Bool),
      )?;
      let is_null = plan.push_expr(
        ExprNode::Unary {
          op: UnaryOp::IsNull,
          arg: inner_val,
        },
        ty(SqlType::Bool),
      )?;
      plan.push_expr(ExprNode::Or(ne, is_null), ty(SqlType::Bool))?
    }
  };
  let inner_pred = plan.push_expr(ExprNode::And(corr_eq, residual), ty(SqlType::Bool))?;
  let inner_root = plan.push_node(PlanNode::Filter {
    input: inner_scan,
    pred: inner_pred,
  })?;
  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: inner_root,
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }))?;
  let exists_expr = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Bool))?;
  let root = plan.push_node(PlanNode::Filter {
    input: outer_scan,
    pred: exists_expr,
  })?;
  plan.root = root;
  plan.output_li = outer_schema
    .iter()
    .map(|&sql_type| OutputCol {
      name_id: 0,
      sql_type,
      type_mod: -1,
      elem_type: None,
      enum_type_oid: None,
      nullable: true,
      hidden: false,
    })
    .collect();

  let outer_scan_cnt = Rc::new(Cell::new(0));
  let inner_scan_cnt = Rc::new(Cell::new(0));
  let leaf = Rc::new(RefCell::new(TestLeaf {
    outer: TableSpec {
      schema: outer_schema,
      rows: outer_row_li,
      batch_size,
      scan_cnt: Rc::clone(&outer_scan_cnt),
    },
    inner: TableSpec {
      schema: inner_schema,
      rows: inner_row_li,
      batch_size,
      scan_cnt: Rc::clone(&inner_scan_cnt),
    },
  }));
  let exec = compile_rc::<PgDialect, NoSysView, _>(Rc::new(plan), leaf)?;
  Ok((exec, inner_scan_cnt))
}

#[test]
fn decorrelated_exists_residual_summary_handles_nulls_and_duplicates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let outer_schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let inner_schema = vec![SqlType::Int8, SqlType::Int8];
    let outer_row_li = vec![
      vec![int(1), int(10), int(1)],
      vec![int(1), int(11), int(2)],
      vec![int(1), int(99), int(3)],
      vec![int(2), int(20), int(4)],
      vec![int(2), int(21), int(5)],
      vec![int(2), OwnedDatum::Null, int(6)],
      vec![int(3), int(10), int(7)],
      vec![int(4), int(10), int(8)],
      vec![int(5), int(30), int(9)],
      vec![int(5), int(31), int(10)],
      vec![int(5), int(99), int(11)],
      vec![OwnedDatum::Null, int(10), int(12)],
    ];
    let inner_row_li = vec![
      vec![int(1), int(10)],
      vec![int(1), int(10)],
      vec![int(1), int(11)],
      vec![int(2), int(20)],
      vec![int(2), OwnedDatum::Null],
      vec![int(3), OwnedDatum::Null],
      vec![int(5), int(30)],
      vec![int(5), int(30)],
      vec![int(5), int(31)],
    ];
    let (mut exec, inner_scan_cnt) = compile_exists_filter_plan(
      outer_schema,
      outer_row_li.clone(),
      inner_schema,
      inner_row_li,
      2,
      ExistsResidualSpec::SingleCmp {
        inner_col: 1,
        outer_col: 1,
        op: BinaryOp::Ne,
      },
    )?;
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
    let rows = drain_exec(&mut exec, &mut ctx).await?;
    assert_eq!(
      rows,
      vec![
        outer_row_li[0].clone(),
        outer_row_li[1].clone(),
        outer_row_li[2].clone(),
        outer_row_li[4].clone(),
        outer_row_li[8].clone(),
        outer_row_li[9].clone(),
        outer_row_li[10].clone(),
      ]
    );
    assert_eq!(inner_scan_cnt.get(), 1);
    Ok(())
  })
}

#[test]
fn decorrelated_exists_residual_min_max_summaries_keep_3vl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let outer_schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let inner_schema = vec![SqlType::Int8, SqlType::Int8];
    let outer_row_li = vec![
      vec![int(1), int(15), int(1)],
      vec![int(1), int(20), int(2)],
      vec![int(1), int(9), int(3)],
      vec![int(2), int(0), int(4)],
      vec![int(3), int(-1), int(5)],
      vec![OwnedDatum::Null, int(0), int(6)],
      vec![int(1), int(10), int(7)],
    ];
    let inner_row_li = vec![
      vec![int(1), int(10)],
      vec![int(1), int(20)],
      vec![int(1), OwnedDatum::Null],
      vec![int(2), OwnedDatum::Null],
    ];

    let (mut gt_exec, gt_scan_cnt) = compile_exists_filter_plan(
      outer_schema.clone(),
      outer_row_li.clone(),
      inner_schema.clone(),
      inner_row_li.clone(),
      2,
      ExistsResidualSpec::SingleCmp {
        inner_col: 1,
        outer_col: 1,
        op: BinaryOp::Gt,
      },
    )?;
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
    let gt_rows = drain_exec(&mut gt_exec, &mut ctx).await?;
    assert_eq!(
      gt_rows,
      vec![
        outer_row_li[0].clone(),
        outer_row_li[2].clone(),
        outer_row_li[6].clone(),
      ]
    );
    assert_eq!(gt_scan_cnt.get(), 1);

    let (mut lt_exec, lt_scan_cnt) = compile_exists_filter_plan(
      outer_schema,
      outer_row_li.clone(),
      inner_schema,
      inner_row_li,
      2,
      ExistsResidualSpec::SingleCmp {
        inner_col: 1,
        outer_col: 1,
        op: BinaryOp::Lt,
      },
    )?;
    let lt_rows = drain_exec(&mut lt_exec, &mut ctx).await?;
    assert_eq!(
      lt_rows,
      vec![outer_row_li[0].clone(), outer_row_li[1].clone()]
    );
    assert_eq!(lt_scan_cnt.get(), 1);
    Ok(())
  })
}

#[test]
fn decorrelated_exists_residual_generic_path_keeps_or_null_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let outer_schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let inner_schema = vec![SqlType::Int8, SqlType::Int8];
    let outer_row_li = vec![
      vec![int(1), int(10), int(1)],
      vec![int(1), int(20), int(2)],
      vec![int(2), int(10), int(3)],
      vec![int(3), int(10), int(4)],
      vec![int(4), int(10), int(5)],
      vec![OwnedDatum::Null, int(10), int(6)],
    ];
    let inner_row_li = vec![
      vec![int(1), int(10)],
      vec![int(1), OwnedDatum::Null],
      vec![int(2), OwnedDatum::Null],
      vec![int(3), int(10)],
    ];
    let (mut exec, inner_scan_cnt) = compile_exists_filter_plan(
      outer_schema,
      outer_row_li.clone(),
      inner_schema,
      inner_row_li,
      2,
      ExistsResidualSpec::OrNeIsNull {
        inner_col: 1,
        outer_col: 1,
      },
    )?;
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
    let rows = drain_exec(&mut exec, &mut ctx).await?;
    assert_eq!(
      rows,
      vec![
        outer_row_li[0].clone(),
        outer_row_li[1].clone(),
        outer_row_li[2].clone(),
      ]
    );
    assert_eq!(inner_scan_cnt.get(), 1);
    Ok(())
  })
}

#[test]
fn uncorrelated_scalar_subquery_is_evaluated_once() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let scan_cnt = Rc::new(Cell::new(0));
    let inner_exec = PhysExec::Scan(Box::new(ScanExec::Chunk(ChunkRowsExec::new(
      vec![SqlType::Int8],
      Box::new(CountingRowSource::new(
        vec![vec![int(7)]],
        1,
        Rc::clone(&scan_cnt),
      )),
    ))));
    let shared = SubqueryCell::default();
    let mut plan = PlanIr::default();
    let sub_plan_id = plan.push_node(PlanNode::SingleRow)?;
    let slot = plan.push_slot(Slot::Subquery(SubqueryRef {
      plan: sub_plan_id,
      kind: SubqueryKind::Scalar,
      left_li: 0..0,
      elem_ty: SqlType::Int8,
    }))?;
    let sub_expr = plan.push_expr(ExprNode::Param(slot), ty(SqlType::Int8))?;
    let seven = plan.push_expr(ExprNode::Int8(7), ty(SqlType::Int8))?;
    let pred_expr = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: sub_expr,
        right: seven,
      },
      ty(SqlType::Bool),
    )?;
    let pred = Predicate::Bound(ScalarExpr::Bound(Box::new(BoundScalar {
      plan: Rc::new(plan),
      expr: pred_expr,
      slot: Rc::new(SlotValue {
        subquery_shared: Some(Rc::clone(&shared)),
        ..SlotValue::default()
      }),
    })));
    let outer_rows = vec![vec![int(1)], vec![int(2)], vec![int(3)]];
    let mut exec = PhysExec::CorrelatedSubquery(Box::new(CorrelatedSubqueryExec::new(
      CorrelatedSubquerySpec {
        out_ty: vec![SqlType::Int8],
        input: Box::new(PhysExec::Values(ValuesExec::new(
          vec![SqlType::Int8],
          outer_rows.clone(),
        ))),
        mode: CorrelatedMode::Filter(Box::new(pred)),
        plan_li: vec![CorrelatedSubqueryPlan {
          kind: SubqueryKind::Scalar,
          left_li: Vec::new(),
          elem_ty: SqlType::Int8,
          mode: CorrelatedExecMode::PerRow(Box::new(inner_exec)),
          index: sub_plan_id.index(),
          cacheable: true,
          cached: None,
        }],
        outer: OuterRowCell::default(),
        parent_outer: None,
        subquery: shared,
      },
    )));
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
    let rows = drain_exec(&mut exec, &mut ctx).await?;
    assert_eq!(rows, outer_rows);
    assert_eq!(scan_cnt.get(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn decorrelated_exists_enforces_work_mem_for_payload_tables() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let outer_schema = vec![SqlType::Int8, SqlType::Int8];
    let inner_schema = vec![SqlType::Int8, SqlType::Int8];
    let outer_rows = vec![vec![int(1), int(0)]];
    let inner_rows: Vec<DataRow> = (1..=60_i64).map(|key| vec![int(key), int(key)]).collect();
    for spec in [
      ExistsResidualSpec::SingleCmp {
        inner_col: 1,
        outer_col: 1,
        op: BinaryOp::Gt,
      },
      ExistsResidualSpec::OrNeIsNull {
        inner_col: 1,
        outer_col: 1,
      },
    ] {
      let (mut exec, _) = compile_exists_filter_plan(
        outer_schema.clone(),
        outer_rows.clone(),
        inner_schema.clone(),
        inner_rows.clone(),
        4,
        spec,
      )?;
      let mut ctx =
        ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty()).with_work_mem(64);
      let err = drain_exec(&mut exec, &mut ctx)
        .await
        .expect_err("EXISTS payload table must honor work_mem");
      assert!(
        matches!(err, ExecError::WorkMemExceeded),
        "unexpected error: {err:?}"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
