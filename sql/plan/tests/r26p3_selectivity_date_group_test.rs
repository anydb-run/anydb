//! r26p3: Bpchar/Cast/Rtrim equality selectivity, Date +/- Interval folding,
//! closed-range histogram estimation, and GROUP BY NDV cardinality tests.

use core::{error::Error, num::NonZeroUsize};

use anydb_base::{ColId, Datum, MICRO_PER_DAY, SqlInterval, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_index::{IndexKeyBuf, encode_key_col_into};
use anydb_plan::{
  AggregateNode, BoundValue, ExprTy, JoinNode, PlanId, PlanIr, PlanNode, ScanNode, Slot, StmtKind,
  catalog::StatsCatalog,
  opt::{ColumnStat, DEFAULT_POINT_SELECTIVITY, OptimizerPipeline, TableStat, TopN},
  stats::frequency_key,
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::JoinKind;
use equi_depth::Histogram;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};

const fn ty(sql_type: SqlType, nullable: bool) -> ExprTy {
  ExprTy { sql_type, nullable }
}

fn push_scan(plan: &mut PlanIr, table_id: u64, col_li: &[u32]) -> TestResult<PlanId> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for &cid in col_li {
    plan.col_ref_li.push(ColId::new(cid));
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

fn wrap_rtrim(plan: &mut PlanIr, arg: ExprId) -> TestResult<ExprId> {
  let start = plan.mark_expr_arg();
  plan.push_expr_arg(arg)?;
  let arg_li = plan.expr_arg_range_tail(start)?;
  Ok(plan.push_expr(
    ExprNode::FuncCall {
      id: FuncId::Rtrim,
      arg_li,
    },
    ty(SqlType::Text, true),
  )?)
}

fn bound_param(plan: &mut PlanIr, val: BoundValue, sql_type: SqlType) -> TestResult<ExprId> {
  let slot = plan.push_slot(Slot::Literal(val))?;
  Ok(plan.push_expr(ExprNode::Param(slot), ty(sql_type, false))?)
}

fn filter_rows(plan: &mut PlanIr, scan: PlanId, pred: ExprId, stats: &StatsCatalog) -> f64 {
  let Ok(filter) = plan.push_node(PlanNode::Filter { input: scan, pred }) else {
    return -1.0;
  };
  plan.root = filter;
  let costs = OptimizerPipeline::estimate_cost(&plan.as_ref(), filter, stats, None);
  costs.get(&filter).map_or(-1.0, |c| c.row_cnt)
}

fn plain_col_stat(kind: SqlType, ndv: u64) -> ColumnStat {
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

fn encode_date_key(day: i32) -> TestResult<Vec<u8>> {
  let mut buf = IndexKeyBuf::new();
  encode_key_col_into(Datum::Date(day), &mut buf)?;
  Ok(buf.into_vec())
}

#[test]
fn bpchar_rtrim_cast_eq_uses_ndv_mcv_and_default_point_sel() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let scan = push_scan(&mut plan, 1, &[1, 2])?;
  let raw_col = plan.push_expr(ExprNode::Column(1), ty(SqlType::Bpchar, false))?;
  let rtrimmed = wrap_rtrim(&mut plan, raw_col)?;
  let casted = plan.push_expr(
    ExprNode::Cast {
      arg: rtrimmed,
      to: SqlType::Text,
      type_mod: -1,
    },
    ty(SqlType::Text, true),
  )?;
  let lit = bound_param(
    &mut plan,
    BoundValue::Text("ALPHA".to_string()),
    SqlType::Text,
  )?;
  let pred = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: casted,
      right: lit,
    },
    BOOL_TY,
  )?;

  // With NDV=25 on 25 rows, equality must estimate 1.0 row (not 25 * 0.33 = 8.25).
  let mut stats = StatsCatalog::new();
  stats.insert_with_col_li(
    TableId::new(1),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      25,
      vec![
        plain_col_stat(SqlType::Int8, 25),
        plain_col_stat(SqlType::Bpchar, 25),
      ],
    ),
  );
  let rows_ndv = filter_rows(&mut plan, scan, pred, &stats);
  assert!((rows_ndv - 1.0).abs() < 1e-6, "rows_ndv={rows_ndv}");

  // Sample and probe use identical padding normalization.
  let mut padded_stat = plain_col_stat(SqlType::Bpchar, 25);
  padded_stat.top_n = Some(TopN::from_count_li(
    vec![(
      frequency_key(Datum::Text("ALPHA     "), SqlType::Bpchar)?.into_vec(),
      5,
    )],
    10,
    25,
  ));
  let mut stats_mcv = StatsCatalog::new();
  stats_mcv.insert_with_col_li(
    TableId::new(1),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(25, vec![plain_col_stat(SqlType::Int8, 25), padded_stat]),
  );
  let rows_mcv = filter_rows(&mut plan, scan, pred, &stats_mcv);
  assert!((rows_mcv - 5.0).abs() < 1e-6, "rows_mcv={rows_mcv}");

  // Without stats, fallback must be DEFAULT_POINT_SELECTIVITY (0.1), not 0.33.
  let empty = StatsCatalog::new();
  let rows_no_stat = filter_rows(&mut plan, scan, pred, &empty);
  let expected_default = 1_000.0 * DEFAULT_POINT_SELECTIVITY;
  assert!(
    (rows_no_stat - expected_default).abs() < 1e-6,
    "rows_no_stat={rows_no_stat} expected={expected_default}"
  );

  // Bpchar Rtrim-wrapped equi-join must use 1/max(ndv_l, ndv_r), not 0.33.
  let mut jplan = PlanIr::new();
  jplan.stmt_kind = StmtKind::Select;
  let lscan = push_scan(&mut jplan, 1, &[1, 2])?;
  let rscan = push_scan(&mut jplan, 2, &[1, 2])?;
  let lc = jplan.push_expr(ExprNode::Column(1), ty(SqlType::Bpchar, false))?;
  let rc = jplan.push_expr(ExprNode::Column(3), ty(SqlType::Bpchar, false))?;
  let lr = wrap_rtrim(&mut jplan, lc)?;
  let rr = wrap_rtrim(&mut jplan, rc)?;
  let on = jplan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: lr,
      right: rr,
    },
    BOOL_TY,
  )?;
  let join = jplan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left: lscan,
    right: rscan,
    on: Some(on),
  }))?;
  jplan.root = join;
  let mut jstats = StatsCatalog::new();
  jstats.insert_with_col_li(
    TableId::new(1),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      100,
      vec![
        plain_col_stat(SqlType::Int8, 100),
        plain_col_stat(SqlType::Bpchar, 25),
      ],
    ),
  );
  jstats.insert_with_col_li(
    TableId::new(2),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      25,
      vec![
        plain_col_stat(SqlType::Int8, 25),
        plain_col_stat(SqlType::Bpchar, 25),
      ],
    ),
  );
  let jcosts = OptimizerPipeline::estimate_cost(&jplan.as_ref(), join, &jstats, None);
  let jrows = jcosts.get(&join).map_or(-1.0, |c| c.row_cnt);
  assert!((jrows - 100.0).abs() < 1e-6, "jrows={jrows}");
  Ok(())
}

#[test]
fn date_interval_fold_and_closed_range_histogram() -> TestResult {
  // 1992-01-01 = 8035 .. 1998-08-01 = 10439 (2405 days)
  let base_day = 8_035_i32;
  let total_days = 2_400_i32;
  // 1993-07-01 = 8582, +3 months = 1993-10-01 = 8674 (92 days ~= 3.83%)
  let lo_day = 8_582_i32;
  let hi_day = 8_674_i32;

  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let scan = push_scan(&mut plan, 10, &[1, 2])?;
  let c_lo = plan.push_expr(ExprNode::Column(1), ty(SqlType::Date, false))?;
  let d_lo = bound_param(&mut plan, BoundValue::Date(lo_day), SqlType::Date)?;
  let ge = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Ge,
      left: c_lo,
      right: d_lo,
    },
    BOOL_TY,
  )?;

  let c_hi = plan.push_expr(ExprNode::Column(1), ty(SqlType::Date, false))?;
  let d_base = bound_param(&mut plan, BoundValue::Date(lo_day), SqlType::Date)?;
  let iv_3m = bound_param(
    &mut plan,
    BoundValue::Interval(SqlInterval {
      month: 3,
      day: 0,
      micro: 0,
    }),
    SqlType::Interval,
  )?;
  let add = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: d_base,
      right: iv_3m,
    },
    ty(SqlType::Timestamp, false),
  )?;
  let lt = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: c_hi,
      right: add,
    },
    BOOL_TY,
  )?;
  let pred = plan.push_expr(ExprNode::And(ge, lt), BOOL_TY)?;

  let mut byte_samples = Vec::with_capacity(240);
  for i in 0..240_i32 {
    byte_samples.push(encode_date_key(base_day + i * 10)?);
  }
  let mut stats_byte = StatsCatalog::new();
  stats_byte.insert_with_col_li(
    TableId::new(10),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      1_500_000,
      vec![
        plain_col_stat(SqlType::Int8, 1_500_000),
        ColumnStat::from_byte_sample(SqlType::Date, byte_samples, 1_500_000, 60),
      ],
    ),
  );

  // Even BEFORE `fold_constants`, selectivity evaluates Date + Interval inline.
  let rows_unfolded = filter_rows(&mut plan, scan, pred, &stats_byte);
  assert!(
    rows_unfolded > 30_000.0 && rows_unfolded < 120_000.0,
    "unfolded closed byte-hist range rows={rows_unfolded}"
  );

  // `fold_constants` folds Date + Interval and simplifies `date_col < midnight_ts` directly.
  assert!(OptimizerPipeline::fold_constants(&mut plan));
  assert!(!OptimizerPipeline::fold_constants(&mut plan));
  let expected_hi_ts = i64::from(hi_day) * MICRO_PER_DAY;
  assert!(
    plan
      .slot_li
      .iter()
      .any(|s| matches!(s, Slot::Literal(BoundValue::Timestamp(m)) if *m == expected_hi_ts)),
    "Date + Interval must fold to midnight timestamp"
  );
  assert!(
    plan
      .slot_li
      .iter()
      .any(|s| matches!(s, Slot::Literal(BoundValue::Date(d)) if *d == hi_day)),
    "direct date_col < midnight_ts must simplify to date literal"
  );

  let rows_byte = filter_rows(&mut plan, scan, pred, &stats_byte);
  assert!(
    (rows_byte - rows_unfolded).abs() < 1e-3,
    "folded ({rows_byte}) and unfolded ({rows_unfolded}) must match"
  );

  // Float histogram (matching PST0 decoded day-number histograms).
  let f64_samples: Vec<f64> = (0..total_days).map(|i| f64::from(base_day + i)).collect();
  let mut stats_hist = StatsCatalog::new();
  stats_hist.insert_with_col_li(
    TableId::new(10),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      1_500_000,
      vec![
        plain_col_stat(SqlType::Int8, 1_500_000),
        ColumnStat::from_sample(SqlType::Date, &f64_samples, 1_500_000, 60),
      ],
    ),
  );
  let rows_hist = filter_rows(&mut plan, scan, pred, &stats_hist);
  let expected_hist = 1_500_000.0 * (f64::from(hi_day - lo_day) / f64::from(total_days));
  assert!(
    (rows_hist - expected_hist).abs() < 5_000.0,
    "rows_hist={rows_hist} expected={expected_hist}"
  );

  // Without histogram, closed range uses calibrated 0.10 (150k), NOT 0.33 * sqrt(0.33) (284k).
  let mut stats_no_hist = StatsCatalog::new();
  stats_no_hist.insert_with_col_li(
    TableId::new(10),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      1_500_000,
      vec![
        plain_col_stat(SqlType::Int8, 1_500_000),
        plain_col_stat(SqlType::Date, 2_400),
      ],
    ),
  );
  let rows_no_hist = filter_rows(&mut plan, scan, pred, &stats_no_hist);
  assert!(
    (rows_no_hist - 150_000.0).abs() < 1e-3,
    "rows_no_hist={rows_no_hist}"
  );

  // Impossible closed range collapses to 1.0 row floor.
  let bad_lo = bound_param(&mut plan, BoundValue::Date(hi_day), SqlType::Date)?;
  let bad_hi = bound_param(&mut plan, BoundValue::Date(lo_day), SqlType::Date)?;
  let bad_ge = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Ge,
      left: c_lo,
      right: bad_lo,
    },
    BOOL_TY,
  )?;
  let bad_lt = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: c_hi,
      right: bad_hi,
    },
    BOOL_TY,
  )?;
  let bad_pred = plan.push_expr(ExprNode::And(bad_ge, bad_lt), BOOL_TY)?;
  let bad_rows = filter_rows(&mut plan, scan, bad_pred, &stats_no_hist);
  assert!((bad_rows - 1.0).abs() < 1e-6, "bad_rows={bad_rows}");

  // Date - Interval folding check.
  let mut sub_plan = PlanIr::new();
  let sub_d = bound_param(&mut sub_plan, BoundValue::Date(hi_day), SqlType::Date)?;
  let sub_iv = bound_param(
    &mut sub_plan,
    BoundValue::Interval(SqlInterval {
      month: 3,
      day: 0,
      micro: 0,
    }),
    SqlType::Interval,
  )?;
  let _ = sub_plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Sub,
      left: sub_d,
      right: sub_iv,
    },
    ty(SqlType::Timestamp, false),
  )?;
  assert!(OptimizerPipeline::fold_constants(&mut sub_plan));
  let expected_lo_ts = i64::from(lo_day) * MICRO_PER_DAY;
  assert!(
    sub_plan
      .slot_li
      .iter()
      .any(|s| matches!(s, Slot::Literal(BoundValue::Timestamp(m)) if *m == expected_lo_ts)),
    "Date - Interval must fold to midnight timestamp: {:?}",
    sub_plan.slot_li
  );

  // Histogram with Date endpoints via `Histogram` directly stays finite and non-zero.
  let mut col_with_hist = plain_col_stat(SqlType::Date, 2_400);
  col_with_hist.histogram = Some(Histogram::build(
    f64_samples,
    NonZeroUsize::new(10).unwrap(),
  ));
  let mut stats_direct = StatsCatalog::new();
  stats_direct.insert_with_col_li(
    TableId::new(10),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      1_500_000,
      vec![plain_col_stat(SqlType::Int8, 1_500_000), col_with_hist],
    ),
  );
  let rows_direct = filter_rows(&mut plan, scan, pred, &stats_direct);
  assert!(
    rows_direct > 30_000.0 && rows_direct < 100_000.0,
    "rows_direct={rows_direct}"
  );
  Ok(())
}

#[test]
fn group_by_ndv_cardinality_estimation() -> TestResult {
  let build_agg_rows =
    |group_exprs: &[(u32, SqlType, bool)], stats: &StatsCatalog| -> TestResult<f64> {
      let mut plan = PlanIr::new();
      plan.stmt_kind = StmtKind::Select;
      let scan = push_scan(&mut plan, 20, &[1, 2, 3, 4])?;
      let start = plan.mark_expr_ref();
      for &(slot, sql_type, rtrim) in group_exprs {
        let col = plan.push_expr(ExprNode::Column(slot), ty(sql_type, false))?;
        let expr = if rtrim {
          wrap_rtrim(&mut plan, col)?
        } else {
          col
        };
        plan.push_expr_ref(expr)?;
      }
      let group_li = plan.range_tail(start)?;
      let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
        input: scan,
        group_li,
        agg_li: 0..0,
        having: None,
        grouping_set_li: Vec::new(),
      })))?;
      plan.root = agg;
      let costs = OptimizerPipeline::estimate_cost(&plan.as_ref(), agg, stats, None);
      Ok(costs.get(&agg).map_or(-1.0, |c| c.row_cnt))
    };

  let mut stats = StatsCatalog::new();
  stats.insert_with_col_li(
    TableId::new(20),
    &[ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)],
    TableStat::new(
      6_000_000,
      vec![
        plain_col_stat(SqlType::Int8, 200_000),
        plain_col_stat(SqlType::Int8, 100),
        plain_col_stat(SqlType::Bpchar, 50),
        plain_col_stat(SqlType::Int8, 0),
      ],
    ),
  );

  // Single high-NDV column follows column NDV exactly.
  assert!((build_agg_rows(&[(0, SqlType::Int8, false)], &stats)? - 200_000.0).abs() < 1e-6);
  // Duplicate group key must not square NDV.
  assert!(
    (build_agg_rows(
      &[(1, SqlType::Int8, false), (1, SqlType::Int8, false)],
      &stats
    )? - 100.0)
      .abs()
      < 1e-6
  );
  // Multi-column product capped at child_rows.
  assert!(
    (build_agg_rows(
      &[(1, SqlType::Int8, false), (2, SqlType::Bpchar, true)],
      &stats
    )? - 5_000.0)
      .abs()
      < 1e-6
  );
  assert!(
    (build_agg_rows(
      &[(0, SqlType::Int8, false), (1, SqlType::Int8, false)],
      &stats
    )? - 6_000_000.0)
      .abs()
      < 1e-6
  );
  // Unknown NDV (`ndv == 0`) stays conservative at child_rows instead of collapsing to 1.
  assert!((build_agg_rows(&[(3, SqlType::Int8, false)], &stats)? - 6_000_000.0).abs() < 1e-6);

  // Constant group key (`GROUP BY 0`) estimates 1.0 row.
  let mut cplan = PlanIr::new();
  cplan.stmt_kind = StmtKind::Select;
  let scan = push_scan(&mut cplan, 20, &[1, 2, 3, 4])?;
  let zero = cplan.push_expr(ExprNode::Int8(0), ty(SqlType::Int8, false))?;
  let gref = cplan.push_expr_ref(zero)?;
  let agg = cplan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: gref..gref + 1,
    agg_li: 0..0,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  cplan.root = agg;
  let costs = OptimizerPipeline::estimate_cost(&cplan.as_ref(), agg, &stats, None);
  assert!((costs.get(&agg).map_or(-1.0, |c| c.row_cnt) - 1.0).abs() < 1e-6);
  Ok(())
}
