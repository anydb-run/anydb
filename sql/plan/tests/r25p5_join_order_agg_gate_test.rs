//! r25p5: asymmetric hash-join cost model, high-cardinality partial-agg gate,
//! and Q17 high-NDV decorrelation cost verification tests.

use core::error::Error;

use anydb_base::{ColId, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, JoinNode, PlanId, PlanIr, PlanNode, ScanNode, StmtKind,
  catalog::StatsCatalog,
  opt::{ColumnStat, JoinEdge, JoinPlan, OptimizerPipeline, RelStat, TableStat, reorder},
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::JoinKind;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};
const INT8_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: false,
};

fn plain_col(kind: SqlType, ndv: u64) -> ColumnStat {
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

fn push_scan(plan: &mut PlanIr, table_id: u64, col_cnt: u32) -> TestResult<PlanId> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for idx in 1..=col_cnt {
    plan.push_col_ref(ColId::new(idx))?;
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 1,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

fn eq_cols(plan: &mut PlanIr, left: u32, right: u32) -> TestResult<ExprId> {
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

fn eq_const(plan: &mut PlanIr, slot: u32, val: i64) -> TestResult<ExprId> {
  let l = plan.push_expr(ExprNode::Column(slot), INT8_TY)?;
  let r = plan.push_expr(ExprNode::Int8(val), INT8_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l,
      right: r,
    },
    BOOL_TY,
  )?)
}

fn push_agg(
  plan: &mut PlanIr,
  input: PlanId,
  group_slots: &[u32],
  agg_specs: &[(AggFunc, Option<ExprId>)],
) -> TestResult<PlanId> {
  let gs = plan.mark_expr_ref();
  for &slot in group_slots {
    let col = plan.push_expr(ExprNode::Column(slot), INT8_TY)?;
    plan.push_expr_ref(col)?;
  }
  let group_li = plan.range_tail(gs)?;
  let am = plan.mark_agg_ref();
  for &(func, arg) in agg_specs {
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
  Ok(plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input,
    group_li,
    agg_li,
    having: None,
    grouping_set_li: Vec::new(),
  })))?)
}

fn count_agg_nodes(plan: &PlanIr, root: PlanId) -> usize {
  let mut cnt = 0usize;
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.node(id) {
      Some(PlanNode::Aggregate(agg)) => {
        cnt += 1;
        stack.push(agg.input);
      }
      Some(PlanNode::Join(join)) => {
        stack.push(join.left);
        stack.push(join.right);
      }
      Some(
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. },
      ) => stack.push(*input),
      _ => {}
    }
  }
  cnt
}

fn leaf_set_jp(jp: &JoinPlan, out: &mut Vec<usize>) {
  if let Some(rel) = jp.rel {
    out.push(rel);
  }
  if let Some(left) = jp.left.as_deref() {
    leaf_set_jp(left, out);
  }
  if let Some(right) = jp.right.as_deref() {
    leaf_set_jp(right, out);
  }
}

fn has_jp_pair(jp: &JoinPlan, a: usize, b: usize) -> bool {
  let mut leaves = Vec::new();
  leaf_set_jp(jp, &mut leaves);
  if leaves.len() == 2 && leaves.contains(&a) && leaves.contains(&b) {
    return true;
  }
  jp.left.as_deref().is_some_and(|l| has_jp_pair(l, a, b))
    || jp.right.as_deref().is_some_and(|r| has_jp_pair(r, a, b))
}

fn has_plan_pair(plan: &PlanIr, root: PlanId, a: u64, b: u64) -> bool {
  fn collect_tables(plan: &PlanIr, id: PlanId, out: &mut Vec<u64>) {
    match plan.node(id) {
      Some(PlanNode::Scan(scan)) => out.push(scan.table_id.get()),
      Some(PlanNode::Join(join)) => {
        collect_tables(plan, join.left, out);
        collect_tables(plan, join.right, out);
      }
      Some(PlanNode::Filter { input, .. } | PlanNode::Project { input, .. }) => {
        collect_tables(plan, *input, out);
      }
      _ => {}
    }
  }
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.node(id) {
      Some(PlanNode::Join(join)) => {
        let mut li = Vec::new();
        collect_tables(plan, id, &mut li);
        if li.len() == 2 && li.contains(&a) && li.contains(&b) {
          return true;
        }
        stack.push(join.left);
        stack.push(join.right);
      }
      Some(PlanNode::Filter { input, .. } | PlanNode::Project { input, .. }) => {
        stack.push(*input);
      }
      _ => {}
    }
  }
  false
}

#[test]
fn asymmetric_hash_cost_joins_small_dim_before_large_pair() -> TestResult {
  // Indices: 0 = large_dim (730k), 1 = fact (3.8M), 2 = dim_mid (10k), 3 = dim_tiny (2.5 -> ~1k sn).
  let make_plan = |large_dim_rows: f64| -> TestResult<JoinPlan> {
    let rel_li = [
      RelStat::new(large_dim_rows, 1_500_000, false),
      RelStat::new(3_800_000.0, 1_500_000, false),
      RelStat::new(10_000.0, 10_000, false),
      RelStat::new(2.5, 25, false),
    ];
    let edge_li = [
      JoinEdge::new(0, 1, 1.0 / 1_500_000.0, true),
      JoinEdge::new(1, 2, 1.0 / 10_000.0, true),
      JoinEdge::new(2, 3, 1.0 / 25.0, true),
    ];
    reorder(&rel_li, &edge_li).ok_or_else(|| "expected join plan".into())
  };

  // Large peer (730k) must NOT join 3.8M fact before (dim_mid JOIN dim_tiny = 1k).
  let jp_730k = make_plan(730_000.0)?;
  assert!(
    has_jp_pair(&jp_730k, 2, 3),
    "dim_mid and dim_tiny must join first"
  );
  assert!(
    !has_jp_pair(&jp_730k, 0, 1),
    "fact must not join 730k large_dim below the 1k dimension join"
  );

  // Exact output-row tie (150k/1.5M == 1k/10k) and slight advantage (140k) still
  // favor the L2-resident 1k dimension build over building 140k-150k rows first.
  for rows in [150_000.0, 140_000.0] {
    let jp = make_plan(rows)?;
    assert!(
      has_jp_pair(&jp, 2, 3),
      "dim_mid and dim_tiny must join first for rows={rows}"
    );
    assert!(
      !has_jp_pair(&jp, 0, 1),
      "small 1k build should precede {rows}-row build on near-tie"
    );
  }

  // When the other side is genuinely tiny and far more selective (1k / 1.5M),
  // DP must still join that side with the fact table first.
  let jp_1k = make_plan(1_000.0)?;
  assert!(
    has_jp_pair(&jp_1k, 0, 1),
    "genuinely selective 1k peer on 1.5M-NDV key must join fact first"
  );
  Ok(())
}

#[test]
fn reorder_join_prefers_small_dim_chain_over_two_large_tables() -> TestResult {
  // Generic 4-table snowflake: t1=large_dim, t2=fact, t3=dim_mid, t4=dim_tiny.
  let mut stats = StatsCatalog::new();
  stats.insert_with_col_li(
    TableId::new(1),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      1_500_000,
      vec![
        plain_col(SqlType::Int8, 1_500_000),
        plain_col(SqlType::Int8, 2),
      ],
    ),
  );
  stats.insert_with_col_li(
    TableId::new(2),
    &[ColId::new(1), ColId::new(2), ColId::new(3)],
    TableStat::new(
      6_000_000,
      vec![
        plain_col(SqlType::Int8, 1_500_000),
        plain_col(SqlType::Int8, 10_000),
        plain_col(SqlType::Int8, 100),
      ],
    ),
  );
  stats.insert_with_col_li(
    TableId::new(3),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      10_000,
      vec![
        plain_col(SqlType::Int8, 10_000),
        plain_col(SqlType::Int8, 25),
      ],
    ),
  );
  stats.insert_with_col_li(
    TableId::new(4),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      25,
      vec![plain_col(SqlType::Int8, 25), plain_col(SqlType::Int8, 12)],
    ),
  );

  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let t1 = push_scan(&mut plan, 1, 2)?;
  let t2 = push_scan(&mut plan, 2, 3)?;
  let t3 = push_scan(&mut plan, 3, 2)?;
  let t4 = push_scan(&mut plan, 4, 2)?;
  let on12 = eq_cols(&mut plan, 0, 2)?;
  let j12 = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left: t1,
    right: t2,
    on: Some(on12),
  }))?;
  let on23 = eq_cols(&mut plan, 3, 5)?;
  let j123 = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left: j12,
    right: t3,
    on: Some(on23),
  }))?;
  let on34 = eq_cols(&mut plan, 6, 7)?;
  let j1234 = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left: j123,
    right: t4,
    on: Some(on34),
  }))?;
  let f1 = eq_const(&mut plan, 1, 1)?;
  let f4 = eq_const(&mut plan, 8, 1)?;
  let pred = plan.push_expr(ExprNode::And(f1, f4), BOOL_TY)?;
  let root = plan.push_node(PlanNode::Filter { input: j1234, pred })?;
  plan.root = root;

  let _ = OptimizerPipeline::reorder_join(&mut plan, &stats);
  assert!(
    has_plan_pair(&plan, plan.root, 3, 4),
    "dim_mid (t3) and dim_tiny (t4) must join together first"
  );
  assert!(
    !has_plan_pair(&plan, plan.root, 1, 2),
    "large_dim (t1, ~750k) must not join fact (t2, 6M) below the small dimension join"
  );
  Ok(())
}

#[test]
fn partial_agg_gate_allows_low_card_and_blocks_high_card_selective_join() -> TestResult {
  // 1. Low-cardinality (100 groups / 1M rows, non-selective peer) MUST push down.
  let mut low_stats = StatsCatalog::new();
  low_stats.insert_with_col_li(
    TableId::new(10),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      1_000_000,
      vec![plain_col(SqlType::Int8, 100), plain_col(SqlType::Int8, 500)],
    ),
  );
  low_stats.insert_with_col_li(
    TableId::new(11),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      100,
      vec![plain_col(SqlType::Int8, 100), plain_col(SqlType::Int8, 50)],
    ),
  );
  let mut low_plan = PlanIr::new();
  low_plan.stmt_kind = StmtKind::Select;
  let lf = push_scan(&mut low_plan, 10, 2)?;
  let ld = push_scan(&mut low_plan, 11, 2)?;
  let lon = eq_cols(&mut low_plan, 0, 2)?;
  let lj = low_plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left: lf,
    right: ld,
    on: Some(lon),
  }))?;
  let lv = low_plan.push_expr(ExprNode::Column(1), INT8_TY)?;
  let lagg = push_agg(&mut low_plan, lj, &[3], &[(AggFunc::Sum, Some(lv))])?;
  low_plan.root = lagg;
  OptimizerPipeline::reorder_join(&mut low_plan, &low_stats);
  assert_eq!(
    count_agg_nodes(&low_plan, low_plan.root),
    2,
    "low-cardinality partial agg (100 groups / 1M rows) should push down"
  );

  // 2. High-cardinality (200k groups / 6M rows) paired with a selective peer
  //    filtered to ~1,000 rows out of 200,000 MUST NOT push down.
  let mut high_stats = StatsCatalog::new();
  high_stats.insert_with_col_li(
    TableId::new(20),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      6_000_000,
      vec![
        plain_col(SqlType::Int8, 200_000),
        plain_col(SqlType::Int8, 500),
      ],
    ),
  );
  high_stats.insert_with_col_li(
    TableId::new(21),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      200_000,
      vec![
        plain_col(SqlType::Int8, 200_000),
        plain_col(SqlType::Int8, 200),
      ],
    ),
  );
  let mut high_plan = PlanIr::new();
  high_plan.stmt_kind = StmtKind::Select;
  let hf = push_scan(&mut high_plan, 20, 2)?;
  let hd = push_scan(&mut high_plan, 21, 2)?;
  let hpred = eq_const(&mut high_plan, 1, 7)?;
  let hfilt = high_plan.push_node(PlanNode::Filter {
    input: hd,
    pred: hpred,
  })?;
  let hon = eq_cols(&mut high_plan, 0, 2)?;
  let hj = high_plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left: hf,
    right: hfilt,
    on: Some(hon),
  }))?;
  let hv = high_plan.push_expr(ExprNode::Column(1), INT8_TY)?;
  let hagg = push_agg(&mut high_plan, hj, &[3], &[(AggFunc::Sum, Some(hv))])?;
  high_plan.root = hagg;
  OptimizerPipeline::reorder_join(&mut high_plan, &high_stats);
  assert_eq!(
    count_agg_nodes(&high_plan, high_plan.root),
    1,
    "high-cardinality partial agg (200k groups / 6M rows) must not push below selective 1k peer"
  );

  // 3. Poor compression ratio (3M groups / 6M rows, non-selective peer) MUST NOT push down.
  let mut poor_stats = StatsCatalog::new();
  poor_stats.insert_with_col_li(
    TableId::new(30),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      6_000_000,
      vec![
        plain_col(SqlType::Int8, 3_000_000),
        plain_col(SqlType::Int8, 500),
      ],
    ),
  );
  poor_stats.insert_with_col_li(
    TableId::new(31),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      100,
      vec![plain_col(SqlType::Int8, 100), plain_col(SqlType::Int8, 50)],
    ),
  );
  let mut poor_plan = PlanIr::new();
  poor_plan.stmt_kind = StmtKind::Select;
  let pf = push_scan(&mut poor_plan, 30, 2)?;
  let pd = push_scan(&mut poor_plan, 31, 2)?;
  let pon = eq_cols(&mut poor_plan, 0, 2)?;
  let pj = poor_plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left: pf,
    right: pd,
    on: Some(pon),
  }))?;
  let pv = poor_plan.push_expr(ExprNode::Column(1), INT8_TY)?;
  let pagg = push_agg(&mut poor_plan, pj, &[3], &[(AggFunc::Sum, Some(pv))])?;
  poor_plan.root = pagg;
  OptimizerPipeline::reorder_join(&mut poor_plan, &poor_stats);
  assert_eq!(
    count_agg_nodes(&poor_plan, poor_plan.root),
    1,
    "poor compression partial agg (3M groups / 6M rows) must stay above the join"
  );
  Ok(())
}

#[test]
fn q17_decorrelated_shape_shows_high_ndv_and_double_full_scan_without_rf_push() -> TestResult {
  // With real NDV=200k on the 6M-row fact key, decorrelated Q17 still scans
  // both copies of the fact table in full and builds a 200k-group aggregate
  // because no static key filter exists on the dimension's non-key attributes.
  let mut stats = StatsCatalog::new();
  stats.insert_with_col_li(
    TableId::new(40),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      6_001_215,
      vec![
        plain_col(SqlType::Int8, 200_000),
        plain_col(SqlType::Int8, 50),
      ],
    ),
  );
  stats.insert_with_col_li(
    TableId::new(41),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      200_000,
      vec![
        plain_col(SqlType::Int8, 200_000),
        plain_col(SqlType::Int8, 1_000),
      ],
    ),
  );
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let outer_fact = push_scan(&mut plan, 40, 2)?;
  let dim = push_scan(&mut plan, 41, 2)?;
  let dim_pred = eq_const(&mut plan, 1, 42)?;
  let dim_filt = plan.push_node(PlanNode::Filter {
    input: dim,
    pred: dim_pred,
  })?;
  let outer_on = eq_cols(&mut plan, 0, 2)?;
  let outer_join = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left: outer_fact,
    right: dim_filt,
    on: Some(outer_on),
  }))?;
  let inner_fact = push_scan(&mut plan, 40, 2)?;
  let inner_val = plan.push_expr(ExprNode::Column(1), INT8_TY)?;
  let inner_agg = push_agg(
    &mut plan,
    inner_fact,
    &[0],
    &[(AggFunc::Avg, Some(inner_val))],
  )?;
  let lj_on = eq_cols(&mut plan, 0, 4)?;
  let lj = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Left,
    left: outer_join,
    right: inner_agg,
    on: Some(lj_on),
  }))?;
  plan.root = lj;

  let costs = OptimizerPipeline::estimate_cost(&plan.as_ref(), lj, &stats, None);
  let agg_rows = costs.get(&inner_agg).map_or(0.0, |c| c.row_cnt);
  let outer_scan_rows = costs.get(&outer_fact).map_or(0.0, |c| c.row_cnt);
  let inner_scan_rows = costs.get(&inner_fact).map_or(0.0, |c| c.row_cnt);
  let dim_filt_rows = costs.get(&dim_filt).map_or(0.0, |c| c.row_cnt);

  assert!(
    (dim_filt_rows - 200.0).abs() < 1e-3,
    "dim_filt_rows={dim_filt_rows}"
  );
  assert!((agg_rows - 200_000.0).abs() < 1e-3, "agg_rows={agg_rows}");
  assert!((outer_scan_rows - 6_001_215.0).abs() < 1e-3);
  assert!((inner_scan_rows - 6_001_215.0).abs() < 1e-3);
  Ok(())
}
