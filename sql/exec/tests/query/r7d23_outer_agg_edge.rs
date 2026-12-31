//! r7d23 regression execution tests for multiplicity preservation with
//! unpushable `SUM`/`COUNT` and short-circuit `may_throw` preservation under outer joins.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{ColId, OwnedDatum, TableId, TierPolicy, TimeoutBudget};
use anydb_exec::{
  BoundScalar, ChunkRowsExec, DataRow, Error as ExecError, ExecContext, FilterExec, LeafBuilder,
  PhysExec, Predicate, Result as ExecResult, RowChunkSource, ScalarExpr, ScanExec, SlotValue,
  compile_rc,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode, UnaryOp};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  NoStatsCatalog, StatsCatalog, StatsCatalogSpi,
  ir::{
    AggFunc, AggItem, AggregateNode, ExprTy, JoinNode, OutputCol, PlanId, PlanIr, PlanNode,
    PlanRef, ScanNode,
  },
  opt::{ColumnStat, OptimizerPipeline, TableStat},
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::JoinKind;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const T1_ID: u64 = 201;
const T2_ID: u64 = 202;
const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};
const INT8_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: true,
};

fn i8v(v: i64) -> OwnedDatum {
  OwnedDatum::Int8(v)
}

fn col_stat(kind: SqlType, ndv: u64) -> ColumnStat {
  ColumnStat {
    kind,
    numeric_prec: None,
    numeric_scale: None,
    ndv,
    null_frac: 0.0,
    histogram: None,
    byte_histogram: None,
    top_n: None,
    correlation: 0.0,
    sketch: None,
  }
}

struct VecChunkSource {
  batches: Vec<Vec<DataRow>>,
  cursor: usize,
}

impl VecChunkSource {
  fn new(rows: Vec<DataRow>, batch_size: usize) -> Self {
    let batches = if rows.is_empty() {
      Vec::new()
    } else {
      rows
        .chunks(batch_size.max(1))
        .map(<[DataRow]>::to_vec)
        .collect()
    };
    Self { batches, cursor: 0 }
  }
}

impl RowChunkSource for VecChunkSource {
  fn next_chunk(&mut self) -> ExecResult<Option<Vec<DataRow>>> {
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

struct TableData {
  table_id: u64,
  schema: Vec<SqlType>,
  rows: Vec<DataRow>,
}

struct MultiLeaf {
  tables: Vec<TableData>,
  plan: Rc<PlanIr>,
}

impl LeafBuilder<ScopedMemKvStore> for MultiLeaf {
  fn build_leaf(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
  ) -> ExecResult<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    let Some(PlanNode::Scan(scan)) = plan.node(id) else {
      return Ok(None);
    };
    let Some(spec) = self
      .tables
      .iter()
      .find(|t| t.table_id == scan.table_id.get())
    else {
      return Ok(None);
    };
    let chunk_exec = ChunkRowsExec::new(
      spec.schema.clone(),
      Box::new(VecChunkSource::new(spec.rows.clone(), 2)),
    );
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Chunk(chunk_exec)));
    if let Some(expr) = scan.filter {
      let pred = Predicate::Bound(ScalarExpr::Bound(Box::new(BoundScalar {
        plan: Rc::clone(&self.plan),
        expr,
        slot: Rc::new(SlotValue::default()),
      })));
      exec = PhysExec::Filter(FilterExec::new(Box::new(exec), pred, spec.schema.clone()));
    }
    Ok(Some(Box::new(exec)))
  }

  fn sync_plan(&mut self, plan: &Rc<PlanIr>) {
    self.plan = Rc::clone(plan);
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

fn eq_cols(plan: &mut PlanIr, left: u32, right: u32) -> Result<ExprId, Box<dyn error::Error>> {
  let l = plan.push_expr(ExprNode::Column(left), INT8_TY)?;
  let r = plan.push_expr(ExprNode::Column(right), INT8_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l,
      right: r,
    },
    BOOL_TY,
  )?)
}

fn set_outputs(plan: &mut PlanIr, types: &[SqlType]) {
  plan.output_li = types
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
}

async fn run_plan(
  plan: PlanIr,
  tables: Vec<TableData>,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let plan_rc = Rc::new(plan);
  let leaf = Rc::new(RefCell::new(MultiLeaf {
    tables,
    plan: Rc::clone(&plan_rc),
  }));
  let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(plan_rc, leaf)?;
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  out.sort_by_key(|row| format!("{row:?}"));
  Ok(out)
}

fn count_aggs(plan: &PlanIr) -> usize {
  let mut cnt = 0usize;
  let mut stack = vec![plan.root];
  while let Some(id) = stack.pop() {
    match plan.node(id) {
      Some(PlanNode::Aggregate(agg)) => {
        cnt += 1;
        stack.push(agg.input);
      }
      Some(PlanNode::Join(j)) => {
        stack.push(j.left);
        stack.push(j.right);
      }
      Some(PlanNode::Filter { input, .. } | PlanNode::Project { input, .. }) => {
        stack.push(*input);
      }
      _ => {}
    }
  }
  cnt
}

fn first_join_kind(plan: &PlanIr) -> Option<JoinKind> {
  let mut stack = vec![plan.root];
  while let Some(id) = stack.pop() {
    match plan.node(id) {
      Some(PlanNode::Join(j)) => return Some(j.kind),
      Some(PlanNode::Filter { input, .. } | PlanNode::Project { input, .. }) => {
        stack.push(*input);
      }
      Some(PlanNode::Aggregate(agg)) => stack.push(agg.input),
      _ => {}
    }
  }
  None
}

async fn assert_opt_equiv(
  plan: PlanIr,
  stats: &dyn StatsCatalogSpi,
  make_tables: impl Fn() -> Vec<TableData>,
  check_opt: impl FnOnce(&PlanIr),
) -> TestResult {
  let mut opt = plan.clone();
  OptimizerPipeline::reorder_join(&mut opt, stats);
  check_opt(&opt);

  let unopt_rows = run_plan(plan, make_tables()).await?;
  let opt_rows = run_plan(opt, make_tables()).await?;
  assert_eq!(opt_rows, unopt_rows);
  Ok(())
}

#[test]
fn unpushable_sum_preserves_multiplicity_across_join_and_left_join() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut stats = StatsCatalog::new();
    stats.insert(
      TableId::new(T1_ID),
      TableStat::new(
        10_000,
        vec![
          col_stat(SqlType::Int8, 4),
          col_stat(SqlType::Int8, 2),
          col_stat(SqlType::Int8, 10),
        ],
      ),
    );
    stats.insert(
      TableId::new(T2_ID),
      TableStat::new(
        10,
        vec![col_stat(SqlType::Int8, 10), col_stat(SqlType::Int8, 10)],
      ),
    );

    // t1: (id, k, v) with 4 identical duplicate rows `(1, 10, 2)` and 2 `(2, 20, 3)`
    let t1_rows = vec![
      vec![i8v(1), i8v(10), i8v(2)],
      vec![i8v(1), i8v(10), i8v(2)],
      vec![i8v(1), i8v(10), i8v(2)],
      vec![i8v(1), i8v(10), i8v(2)],
      vec![i8v(2), i8v(20), i8v(3)],
      vec![i8v(2), i8v(20), i8v(3)],
    ];
    // t2: (id, w)
    let t2_rows = vec![vec![i8v(1), i8v(5)]];
    let tables = || {
      vec![
        TableData {
          table_id: T1_ID,
          schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
          rows: t1_rows.clone(),
        },
        TableData {
          table_id: T2_ID,
          schema: vec![SqlType::Int8, SqlType::Int8],
          rows: t2_rows.clone(),
        },
      ]
    };

    // 1. `COUNT(t1.v), SUM(t1.v + t2.w)` and `MIN(t1.v), SUM(t1.v + t2.w)`:
    // 4 duplicate rows `(2 + 5) * 4 = 28`, MUST NOT fold to 7.
    for first_func in [AggFunc::Count, AggFunc::Min] {
      let mut plan = PlanIr::default();
      let t1 = push_scan(&mut plan, T1_ID, 3)?;
      let t2 = push_scan(&mut plan, T2_ID, 2)?;
      let on = eq_cols(&mut plan, 0, 3)?;
      let j = plan.push_node(PlanNode::Join(JoinNode {
        kind: JoinKind::Inner,
        left: t1,
        right: t2,
        on: Some(on),
      }))?;

      let gs = plan.mark_expr_ref();
      let gk = plan.push_expr(ExprNode::Column(1), INT8_TY)?;
      plan.push_expr_ref(gk)?;
      let group_li = plan.range_tail(gs)?;

      let tv = plan.push_expr(ExprNode::Column(2), INT8_TY)?;
      let tw = plan.push_expr(ExprNode::Column(4), INT8_TY)?;
      let cross = plan.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Add,
          left: tv,
          right: tw,
        },
        INT8_TY,
      )?;
      let am = plan.mark_agg_ref();
      for (func, arg) in [(first_func, Some(tv)), (AggFunc::Sum, Some(cross))] {
        let idx = plan.push_agg_item(AggItem {
          func,
          arg,
          delim: None,
          distinct: false,
          filter: None,
          order_li: 0..0,
          within_group_dir: None,
        })?;
        plan.push_agg_ref(idx)?;
      }
      let agg_li = plan.agg_range_tail(am)?;
      plan.root = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
        input: j,
        group_li,
        agg_li,
        having: None,
        grouping_set_li: Vec::new(),
      })))?;
      set_outputs(&mut plan, &[SqlType::Int8, SqlType::Int8, SqlType::Int8]);
      assert_opt_equiv(plan, &stats, tables, |opt| {
        assert_eq!(count_aggs(opt), 1);
      })
      .await?;
    }

    // 2. `SELECT dim.k, MIN(dim.v), SUM(COALESCE(fact.w, 0)) FROM dim LEFT JOIN fact`
    // where `dim` has duplicate rows `(id=2, k=20, v=3)` with no matching `fact` row.
    let mut left_plan = PlanIr::default();
    let dim = push_scan(&mut left_plan, T1_ID, 3)?;
    let fact = push_scan(&mut left_plan, T2_ID, 2)?;
    let on = eq_cols(&mut left_plan, 0, 3)?;
    let lj = left_plan.push_node(PlanNode::Join(JoinNode {
      kind: JoinKind::Left,
      left: dim,
      right: fact,
      on: Some(on),
    }))?;
    let gs = left_plan.mark_expr_ref();
    let gk = left_plan.push_expr(ExprNode::Column(1), INT8_TY)?;
    left_plan.push_expr_ref(gk)?;
    let group_li = left_plan.range_tail(gs)?;

    let dv = left_plan.push_expr(ExprNode::Column(2), INT8_TY)?;
    let fw = left_plan.push_expr(ExprNode::Column(4), INT8_TY)?;
    let zero = left_plan.push_expr(ExprNode::Int8(0), INT8_TY)?;
    let es = left_plan.mark_expr_arg();
    left_plan.push_expr_arg(fw)?;
    left_plan.push_expr_arg(zero)?;
    let rng = left_plan.expr_arg_range_tail(es)?;
    let coal = left_plan.push_expr(ExprNode::Coalesce(rng), INT8_TY)?;
    let am = left_plan.mark_agg_ref();
    for (func, arg) in [(AggFunc::Min, Some(dv)), (AggFunc::Sum, Some(coal))] {
      let idx = left_plan.push_agg_item(AggItem {
        func,
        arg,
        delim: None,
        distinct: false,
        filter: None,
        order_li: 0..0,
        within_group_dir: None,
      })?;
      left_plan.push_agg_ref(idx)?;
    }
    let agg_li = left_plan.agg_range_tail(am)?;
    left_plan.root = left_plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: lj,
      group_li,
      agg_li,
      having: None,
      grouping_set_li: Vec::new(),
    })))?;
    set_outputs(
      &mut left_plan,
      &[SqlType::Int8, SqlType::Int8, SqlType::Int8],
    );
    assert_opt_equiv(left_plan, &stats, tables, |opt| {
      assert_eq!(count_aggs(opt), 1);
    })
    .await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn false_and_may_throw_preserves_short_circuit_and_returns_empty() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // `l=[(1, 0)]`, `r=[(1, NULL)]`, `WHERE r.col IS NOT NULL AND (1 / l.x = 1)`
    // MUST return 0 rows without triggering division-by-zero from predicate splitting.
    let tables = || {
      vec![
        TableData {
          table_id: T1_ID,
          schema: vec![SqlType::Int8, SqlType::Int8],
          rows: vec![vec![i8v(1), i8v(0)]],
        },
        TableData {
          table_id: T2_ID,
          schema: vec![SqlType::Int8, SqlType::Int8],
          rows: vec![vec![i8v(1), OwnedDatum::Null]],
        },
      ]
    };

    let mut plan = PlanIr::default();
    let l = push_scan(&mut plan, T1_ID, 2)?;
    let r = push_scan(&mut plan, T2_ID, 2)?;
    let on = eq_cols(&mut plan, 0, 2)?;
    let lj = plan.push_node(PlanNode::Join(JoinNode {
      kind: JoinKind::Left,
      left: l,
      right: r,
      on: Some(on),
    }))?;

    let rc = plan.push_expr(ExprNode::Column(3), INT8_TY)?;
    let lhs = plan.push_expr(
      ExprNode::Unary {
        op: UnaryOp::IsNotNull,
        arg: rc,
      },
      BOOL_TY,
    )?;
    let one = plan.push_expr(ExprNode::Int8(1), INT8_TY)?;
    let lx = plan.push_expr(ExprNode::Column(1), INT8_TY)?;
    let div = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Div,
        left: one,
        right: lx,
      },
      INT8_TY,
    )?;
    let rhs = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: div,
        right: one,
      },
      BOOL_TY,
    )?;
    let pred = plan.push_expr(ExprNode::And(lhs, rhs), BOOL_TY)?;
    plan.root = plan.push_node(PlanNode::Filter { input: lj, pred })?;
    set_outputs(&mut plan, &[SqlType::Int8; 4]);

    let mut opt = plan.clone();
    OptimizerPipeline::reorder_join(&mut opt, &NoStatsCatalog);
    assert_eq!(first_join_kind(&opt), Some(JoinKind::Left));

    let unopt_rows = run_plan(plan, tables()).await?;
    let opt_rows = run_plan(opt, tables()).await?;
    assert!(unopt_rows.is_empty());
    assert_eq!(opt_rows, unopt_rows);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
