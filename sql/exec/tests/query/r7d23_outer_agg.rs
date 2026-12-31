//! r7d23: end-to-end execution equivalence tests for outer-to-inner join
//! simplification and eager partial aggregation pushdown.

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

const T1_ID: u64 = 101;
const T2_ID: u64 = 102;
const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};
const INT8_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: true,
};
const INT4_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int4,
  nullable: true,
};

fn i8v(v: i64) -> OwnedDatum {
  OwnedDatum::Int8(v)
}

fn i4v(v: i32) -> OwnedDatum {
  OwnedDatum::Int4(v)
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
fn outer_to_inner_and_conservative_filter_exec_equivalence() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let left_rows = vec![
      vec![i8v(1), i8v(10)],
      vec![i8v(2), i8v(20)],
      vec![i8v(3), OwnedDatum::Null],
      vec![OwnedDatum::Null, i8v(30)],
    ];
    let right_rows = vec![
      vec![i8v(1), i8v(100)],
      vec![i8v(2), OwnedDatum::Null],
      vec![i8v(4), i8v(400)],
      vec![OwnedDatum::Null, i8v(500)],
    ];
    let tables = || {
      vec![
        TableData {
          table_id: T1_ID,
          schema: vec![SqlType::Int8, SqlType::Int8],
          rows: left_rows.clone(),
        },
        TableData {
          table_id: T2_ID,
          schema: vec![SqlType::Int8, SqlType::Int8],
          rows: right_rows.clone(),
        },
      ]
    };

    // 1. FULL JOIN simplified to RIGHT, LEFT, and INNER.
    for &(pred_mode, expected_kind) in &[
      (0, JoinKind::Right),
      (1, JoinKind::Left),
      (2, JoinKind::Inner),
    ] {
      let mut plan = PlanIr::default();
      let l = push_scan(&mut plan, T1_ID, 2)?;
      let r = push_scan(&mut plan, T2_ID, 2)?;
      let on = eq_cols(&mut plan, 0, 2)?;
      let fj = plan.push_node(PlanNode::Join(JoinNode {
        kind: JoinKind::Full,
        left: l,
        right: r,
        on: Some(on),
      }))?;
      let l_gt0 = {
        let c = plan.push_expr(ExprNode::Column(1), INT8_TY)?;
        let z = plan.push_expr(ExprNode::Int8(0), INT8_TY)?;
        plan.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Gt,
            left: c,
            right: z,
          },
          BOOL_TY,
        )?
      };
      let r_gt0 = {
        let c = plan.push_expr(ExprNode::Column(3), INT8_TY)?;
        let z = plan.push_expr(ExprNode::Int8(0), INT8_TY)?;
        plan.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Gt,
            left: c,
            right: z,
          },
          BOOL_TY,
        )?
      };
      let pred = match pred_mode {
        0 => r_gt0,
        1 => l_gt0,
        _ => plan.push_expr(ExprNode::And(l_gt0, r_gt0), BOOL_TY)?,
      };
      plan.root = plan.push_node(PlanNode::Filter { input: fj, pred })?;
      set_outputs(&mut plan, &[SqlType::Int8; 4]);
      assert_opt_equiv(plan, &NoStatsCatalog, tables, |opt| {
        assert_eq!(first_join_kind(opt), Some(expected_kind));
      })
      .await?;
    }

    // 2. Conservative LEFT JOIN cases (IS NULL, COALESCE, OR) keep LeftJoin and match unopt.
    for mode in 0..3 {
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
      let pred = match mode {
        0 => {
          let c = plan.push_expr(ExprNode::Column(3), INT8_TY)?;
          plan.push_expr(
            ExprNode::Unary {
              op: UnaryOp::IsNull,
              arg: c,
            },
            BOOL_TY,
          )?
        }
        1 => {
          let c = plan.push_expr(ExprNode::Column(3), INT8_TY)?;
          let k = plan.push_expr(ExprNode::Int8(100), INT8_TY)?;
          let s = plan.mark_expr_arg();
          plan.push_expr_arg(c)?;
          plan.push_expr_arg(k)?;
          let rng = plan.expr_arg_range_tail(s)?;
          let coal = plan.push_expr(ExprNode::Coalesce(rng), INT8_TY)?;
          plan.push_expr(
            ExprNode::Binary {
              op: BinaryOp::Eq,
              left: coal,
              right: k,
            },
            BOOL_TY,
          )?
        }
        _ => {
          let rc = plan.push_expr(ExprNode::Column(3), INT8_TY)?;
          let rk = plan.push_expr(ExprNode::Int8(100), INT8_TY)?;
          let re = plan.push_expr(
            ExprNode::Binary {
              op: BinaryOp::Eq,
              left: rc,
              right: rk,
            },
            BOOL_TY,
          )?;
          let lc = plan.push_expr(ExprNode::Column(1), INT8_TY)?;
          let lk = plan.push_expr(ExprNode::Int8(20), INT8_TY)?;
          let le = plan.push_expr(
            ExprNode::Binary {
              op: BinaryOp::Eq,
              left: lc,
              right: lk,
            },
            BOOL_TY,
          )?;
          plan.push_expr(ExprNode::Or(re, le), BOOL_TY)?
        }
      };
      plan.root = plan.push_node(PlanNode::Filter { input: lj, pred })?;
      set_outputs(&mut plan, &[SqlType::Int8; 4]);
      assert_opt_equiv(plan, &NoStatsCatalog, tables, |opt| {
        assert_eq!(first_join_kind(opt), Some(JoinKind::Left));
      })
      .await?;
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn partial_agg_pushdown_star_join_types_and_having_equivalence() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut stats = StatsCatalog::new();
    stats.insert(
      TableId::new(T1_ID),
      TableStat::new(
        10_000,
        vec![col_stat(SqlType::Int8, 4), col_stat(SqlType::Int4, 50)],
      ),
    );
    stats.insert(
      TableId::new(T2_ID),
      TableStat::new(
        10,
        vec![col_stat(SqlType::Int8, 10), col_stat(SqlType::Int8, 10)],
      ),
    );

    let fact_rows = vec![
      vec![i8v(1), i4v(10)],
      vec![i8v(1), i4v(20)],
      vec![i8v(1), OwnedDatum::Null],
      vec![i8v(2), i4v(5)],
      vec![i8v(3), OwnedDatum::Null],
      vec![i8v(3), OwnedDatum::Null],
      vec![OwnedDatum::Null, i4v(99)],
    ];
    let dim_rows = vec![
      vec![i8v(1), i8v(100)],
      vec![i8v(2), i8v(200)],
      vec![i8v(3), i8v(300)],
      vec![i8v(4), i8v(400)],
    ];
    let tables = || {
      vec![
        TableData {
          table_id: T1_ID,
          schema: vec![SqlType::Int8, SqlType::Int4],
          rows: fact_rows.clone(),
        },
        TableData {
          table_id: T2_ID,
          schema: vec![SqlType::Int8, SqlType::Int8],
          rows: dim_rows.clone(),
        },
      ]
    };

    let mut plan = PlanIr::default();
    let fact = push_scan(&mut plan, T1_ID, 2)?;
    let dim = push_scan(&mut plan, T2_ID, 2)?;
    let on = eq_cols(&mut plan, 0, 2)?;
    let j = plan.push_node(PlanNode::Join(JoinNode {
      kind: JoinKind::Inner,
      left: fact,
      right: dim,
      on: Some(on),
    }))?;

    let gs = plan.mark_expr_ref();
    let g_col = plan.push_expr(ExprNode::Column(2), INT8_TY)?;
    plan.push_expr_ref(g_col)?;
    let group_li = plan.range_tail(gs)?;

    let fv = plan.push_expr(ExprNode::Column(1), INT4_TY)?;
    let am = plan.mark_agg_ref();
    for (func, arg) in [
      (AggFunc::Count, None),
      (AggFunc::Count, Some(fv)),
      (AggFunc::Sum, Some(fv)),
      (AggFunc::Min, Some(fv)),
      (AggFunc::Max, Some(fv)),
    ] {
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

    // `HAVING COUNT(*) >= 2` exercises post-agg HAVING lifting over Project casts.
    let cnt_col = plan.push_expr(ExprNode::Column(1), INT8_TY)?;
    let two = plan.push_expr(ExprNode::Int8(2), INT8_TY)?;
    let having = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Ge,
        left: cnt_col,
        right: two,
      },
      BOOL_TY,
    )?;

    plan.root = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: j,
      group_li,
      agg_li,
      having: Some(having),
      grouping_set_li: Vec::new(),
    })))?;
    set_outputs(
      &mut plan,
      &[
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int4,
        SqlType::Int4,
      ],
    );

    assert_opt_equiv(plan, &stats, tables, |opt| {
      assert_eq!(count_aggs(opt), 2);
    })
    .await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn partial_agg_pushdown_empty_and_outer_unmatched_equivalence() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut stats = StatsCatalog::new();
    stats.insert(
      TableId::new(T1_ID),
      TableStat::new(
        10_000,
        vec![col_stat(SqlType::Int8, 4), col_stat(SqlType::Int4, 50)],
      ),
    );
    stats.insert(
      TableId::new(T2_ID),
      TableStat::new(
        10,
        vec![col_stat(SqlType::Int8, 10), col_stat(SqlType::Int8, 10)],
      ),
    );

    // 1. Ungrouped global aggregate over empty fact table joined to non-empty dim.
    let dim_rows = vec![vec![i8v(1), i8v(10)], vec![i8v(2), i8v(20)]];
    let empty_tables = || {
      vec![
        TableData {
          table_id: T1_ID,
          schema: vec![SqlType::Int8, SqlType::Int4],
          rows: Vec::new(),
        },
        TableData {
          table_id: T2_ID,
          schema: vec![SqlType::Int8, SqlType::Int8],
          rows: dim_rows.clone(),
        },
      ]
    };
    let mut global_plan = PlanIr::default();
    let fact = push_scan(&mut global_plan, T1_ID, 2)?;
    let dim = push_scan(&mut global_plan, T2_ID, 2)?;
    let on = eq_cols(&mut global_plan, 0, 2)?;
    let j = global_plan.push_node(PlanNode::Join(JoinNode {
      kind: JoinKind::Inner,
      left: fact,
      right: dim,
      on: Some(on),
    }))?;
    let fv = global_plan.push_expr(ExprNode::Column(1), INT4_TY)?;
    let am = global_plan.mark_agg_ref();
    for (func, arg) in [
      (AggFunc::Count, None),
      (AggFunc::Count, Some(fv)),
      (AggFunc::Sum, Some(fv)),
      (AggFunc::Min, Some(fv)),
    ] {
      let idx = global_plan.push_agg_item(AggItem {
        func,
        arg,
        delim: None,
        distinct: false,
        filter: None,
        order_li: 0..0,
        within_group_dir: None,
      })?;
      global_plan.push_agg_ref(idx)?;
    }
    let agg_li = global_plan.agg_range_tail(am)?;
    global_plan.root = global_plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: j,
      group_li: 0..0,
      agg_li,
      having: None,
      grouping_set_li: Vec::new(),
    })))?;
    set_outputs(
      &mut global_plan,
      &[SqlType::Int8, SqlType::Int8, SqlType::Int8, SqlType::Int4],
    );
    assert_opt_equiv(global_plan, &stats, empty_tables, |opt| {
      assert_eq!(count_aggs(opt), 2);
    })
    .await?;

    // 2. dim LEFT JOIN fact with unmatched dim keys and all-NULL fact groups.
    let fact_rows = vec![
      vec![i8v(1), i4v(7)],
      vec![i8v(1), i4v(9)],
      vec![i8v(2), OwnedDatum::Null],
    ];
    let outer_tables = || {
      vec![
        TableData {
          table_id: T1_ID,
          schema: vec![SqlType::Int8, SqlType::Int4],
          rows: fact_rows.clone(),
        },
        TableData {
          table_id: T2_ID,
          schema: vec![SqlType::Int8, SqlType::Int8],
          rows: dim_rows.clone(),
        },
      ]
    };
    let mut left_plan = PlanIr::default();
    let dim = push_scan(&mut left_plan, T2_ID, 2)?;
    let fact = push_scan(&mut left_plan, T1_ID, 2)?;
    let on = eq_cols(&mut left_plan, 0, 2)?;
    let lj = left_plan.push_node(PlanNode::Join(JoinNode {
      kind: JoinKind::Left,
      left: dim,
      right: fact,
      on: Some(on),
    }))?;
    let gs = left_plan.mark_expr_ref();
    let gk = left_plan.push_expr(ExprNode::Column(0), INT8_TY)?;
    left_plan.push_expr_ref(gk)?;
    let group_li = left_plan.range_tail(gs)?;
    let fv = left_plan.push_expr(ExprNode::Column(3), INT4_TY)?;
    let am = left_plan.mark_agg_ref();
    for func in [AggFunc::Count, AggFunc::Sum, AggFunc::Min, AggFunc::Max] {
      let idx = left_plan.push_agg_item(AggItem {
        func,
        arg: Some(fv),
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
      &[
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int4,
        SqlType::Int4,
      ],
    );
    assert_opt_equiv(left_plan, &stats, outer_tables, |opt| {
      assert_eq!(count_aggs(opt), 2);
    })
    .await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
