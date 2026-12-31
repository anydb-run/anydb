//! Tests for memcomparable TopN alignment, ordinal histogram binary search and
//! range selectivity, exponential backoff, Spearman tie-adjusted rank
//! correlation, DPccp connected-subgraph enumeration, and cost-based partial
//! aggregate pushdown.

use core::{num::NonZeroUsize, ops::Bound::Included, str::FromStr};
use std::error;

use anydb_base::{ColId, Datum, OwnedDatum, SqlDecimal, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ExprId, ExprNode, UnaryOp};
use anydb_index::{IndexKeyBuf, encode_key_col_into};
use anydb_plan::{
  StatsCatalog,
  ir::{
    AggFunc, AggItem, AggregateNode, BoundValue, ExprTy, JoinNode, PlanId, PlanIr, PlanNode,
    ScanNode, Slot, StmtKind,
  },
  opt::{
    ColumnStat, OptimizerPipeline, TableStat, estimate_plan_cost,
    join::{JoinEdge, JoinKindPlan, RelStat, ReorderAlgorithm, reorder_with_stat},
  },
  stats::TableSample,
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::JoinKind;
use ord_histogram::Ranked;

type TestResult = Result<(), Box<dyn error::Error>>;

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};

fn encode_datum(datum: Datum<'_>) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let mut buf = IndexKeyBuf::new();
  encode_key_col_into(datum, &mut buf)?;
  Ok(buf.to_vec())
}

fn push_scan(plan: &mut PlanIr, table_id: u64, col_cnt: u32) -> TestResultPlan {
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

type TestResultPlan = Result<PlanId, Box<dyn error::Error>>;

fn filter_row_cnt(
  plan: &mut PlanIr,
  scan: PlanId,
  pred: ExprId,
  stats: &StatsCatalog,
) -> Result<f64, Box<dyn error::Error>> {
  let filter = plan.push_node(PlanNode::Filter { input: scan, pred })?;
  plan.root = filter;
  let cost_map = estimate_plan_cost(&plan.as_ref(), filter, stats, None);
  let cost = cost_map.get(&filter).ok_or("missing filter cost")?;
  Ok(cost.row_cnt)
}

fn col_cmp_expr(
  plan: &mut PlanIr,
  slot: u32,
  sql_type: SqlType,
  op: BinaryOp,
  rhs: ExprId,
) -> Result<ExprId, Box<dyn error::Error>> {
  let lhs = plan.push_expr(
    ExprNode::Column(slot),
    ExprTy {
      sql_type,
      nullable: false,
    },
  )?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op,
      left: lhs,
      right: rhs,
    },
    BOOL_TY,
  )?)
}

fn bound_param(
  plan: &mut PlanIr,
  value: BoundValue,
  sql_type: SqlType,
) -> Result<ExprId, Box<dyn error::Error>> {
  let slot = u32::try_from(plan.slot_li.len())?;
  plan.slot_li.push(Slot::Literal(value));
  Ok(plan.push_expr(
    ExprNode::Param(slot),
    ExprTy {
      sql_type,
      nullable: false,
    },
  )?)
}

fn skewed_stat(kind: SqlType, hot: Vec<u8>, cold_li: Vec<Vec<u8>>) -> ColumnStat {
  let mut sample = vec![hot; 70];
  sample.extend(cold_li);
  ColumnStat::from_byte_sample(kind, sample, 100, 4)
}

#[test]
fn top_n_exact_hits_align_with_memcomparable_encoding() -> TestResult {
  let hot_int = encode_datum(Datum::Int8(-42))?;
  let int_colds: Vec<Vec<u8>> = (1..=30i64)
    .map(|v| encode_datum(Datum::Int8(v)))
    .collect::<Result<_, _>>()?;

  let hot_flt = encode_datum(Datum::Float8(3.5))?;
  let flt_colds: Vec<Vec<u8>> = (1..=30i32)
    .map(|v| encode_datum(Datum::Float8(f64::from(v) + 10.0)))
    .collect::<Result<_, _>>()?;

  let hot_date = encode_datum(Datum::Date(19_723))?;
  let date_colds: Vec<Vec<u8>> = (1..=30i32)
    .map(|v| encode_datum(Datum::Date(19_723 + v)))
    .collect::<Result<_, _>>()?;

  let hot_ts = OwnedDatum::timestamp_micros(1_700_000_000_000_000).ok_or("bad ts")?;
  let hot_ts_key = encode_datum(hot_ts.as_datum())?;
  let ts_colds: Vec<Vec<u8>> = (1..=30i64)
    .map(|v| {
      let ts =
        OwnedDatum::timestamp_micros(1_700_000_000_000_000 + v * 1_000_000).ok_or("bad ts")?;
      encode_datum(ts.as_datum())
    })
    .collect::<Result<_, Box<dyn error::Error>>>()?;

  let hot_text = encode_datum(Datum::Text("hot_region"))?;
  let text_colds: Vec<Vec<u8>> = (1..=30u32)
    .map(|v| encode_datum(Datum::Text(&format!("cold_{v:02}"))))
    .collect::<Result<_, _>>()?;

  let hot_dec = SqlDecimal::from_str("123.45")?;
  let hot_dec_key = encode_datum(Datum::Numeric(&hot_dec))?;
  let dec_colds: Vec<Vec<u8>> = (1..=30u32)
    .map(|v| {
      let dec = SqlDecimal::from_str(&format!("{v}.00"))?;
      encode_datum(Datum::Numeric(&dec))
    })
    .collect::<Result<_, Box<dyn error::Error>>>()?;

  let mut stats = StatsCatalog::new();
  stats.insert(
    TableId::new(1),
    TableStat::new(
      1_000,
      vec![
        skewed_stat(SqlType::Int8, hot_int, int_colds),
        skewed_stat(SqlType::Float8, hot_flt, flt_colds),
        skewed_stat(SqlType::Date, hot_date, date_colds),
        skewed_stat(SqlType::Timestamp, hot_ts_key, ts_colds),
        skewed_stat(SqlType::Text, hot_text, text_colds),
        skewed_stat(SqlType::Numeric, hot_dec_key, dec_colds),
      ],
    ),
  );

  // Int8 (negative value via Unary::Neg)
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 1, 6)?;
  let pos42 = plan.push_expr(
    ExprNode::Int8(42),
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  )?;
  let neg42 = plan.push_expr(
    ExprNode::Unary {
      op: UnaryOp::Neg,
      arg: pos42,
    },
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  )?;
  let pred = col_cmp_expr(&mut plan, 0, SqlType::Int8, BinaryOp::Eq, neg42)?;
  assert!((filter_row_cnt(&mut plan, scan, pred, &stats)? - 700.0).abs() < 1e-6);

  // Float8
  let f35 = plan.push_expr(
    ExprNode::Float8(3.5),
    ExprTy {
      sql_type: SqlType::Float8,
      nullable: false,
    },
  )?;
  let pred = col_cmp_expr(&mut plan, 1, SqlType::Float8, BinaryOp::Eq, f35)?;
  assert!((filter_row_cnt(&mut plan, scan, pred, &stats)? - 700.0).abs() < 1e-6);

  // Date
  let date_val = bound_param(&mut plan, BoundValue::Date(19_723), SqlType::Date)?;
  let pred = col_cmp_expr(&mut plan, 2, SqlType::Date, BinaryOp::Eq, date_val)?;
  assert!((filter_row_cnt(&mut plan, scan, pred, &stats)? - 700.0).abs() < 1e-6);

  // Timestamp
  let ts_val = bound_param(
    &mut plan,
    BoundValue::Timestamp(1_700_000_000_000_000),
    SqlType::Timestamp,
  )?;
  let pred = col_cmp_expr(&mut plan, 3, SqlType::Timestamp, BinaryOp::Eq, ts_val)?;
  assert!((filter_row_cnt(&mut plan, scan, pred, &stats)? - 700.0).abs() < 1e-6);

  // Text
  let txt = plan.push_expr(
    ExprNode::Text("hot_region"),
    ExprTy {
      sql_type: SqlType::Text,
      nullable: false,
    },
  )?;
  let pred = col_cmp_expr(&mut plan, 4, SqlType::Text, BinaryOp::Eq, txt)?;
  assert!((filter_row_cnt(&mut plan, scan, pred, &stats)? - 700.0).abs() < 1e-6);

  // Numeric
  let dec_val = bound_param(
    &mut plan,
    BoundValue::Numeric("123.45".to_string()),
    SqlType::Numeric,
  )?;
  let pred = col_cmp_expr(&mut plan, 5, SqlType::Numeric, BinaryOp::Eq, dec_val)?;
  assert!((filter_row_cnt(&mut plan, scan, pred, &stats)? - 700.0).abs() < 1e-6);
  Ok(())
}

#[test]
fn byte_histogram_binary_search_and_non_float_ranges() -> TestResult {
  let keys: Vec<Vec<u8>> = (0..100u32)
    .map(|v| encode_datum(Datum::Int8(i64::from(v))))
    .collect::<Result<_, _>>()?;
  let hist = Ranked::new(keys.clone()).histogram(NonZeroUsize::new(10).unwrap());
  assert_eq!(hist.buckets().len(), 10);
  assert_eq!(hist.selectivity_eq(&encode_datum(Datum::Int8(-5))?), 0.0);
  assert_eq!(hist.selectivity_eq(&encode_datum(Datum::Int8(200))?), 0.0);
  assert!((hist.selectivity_eq(&keys[49]) - 0.01).abs() < 1e-9);
  assert!((hist.selectivity_range(Included(&keys[20]), Included(&keys[49])) - 0.30).abs() < 1e-9);
  assert_eq!(
    hist.selectivity_range(Included(&keys[60]), Included(&keys[20])),
    0.0
  );
  assert!(
    (hist.selectivity_range(Included(&keys[25]), Included(&keys[25]))
      - hist.selectivity_eq(&keys[25]))
    .abs()
      < 1e-12
  );

  // Range selectivity via optimizer estimator for DATE, TIMESTAMP, TEXT, NUMERIC.
  let dates: Vec<Vec<u8>> = (0..100i32)
    .map(|d| encode_datum(Datum::Date(19_000 + d)))
    .collect::<Result<_, _>>()?;
  let timestamps: Vec<Vec<u8>> = (0..100i64)
    .map(|s| {
      let ts =
        OwnedDatum::timestamp_micros(1_700_000_000_000_000 + s * 1_000_000).ok_or("bad ts")?;
      encode_datum(ts.as_datum())
    })
    .collect::<Result<_, Box<dyn error::Error>>>()?;
  let texts: Vec<Vec<u8>> = (0..100u32)
    .map(|i| encode_datum(Datum::Text(&format!("k{i:03}"))))
    .collect::<Result<_, _>>()?;
  let numerics: Vec<Vec<u8>> = (0..100u32)
    .map(|i| {
      let dec = SqlDecimal::from_str(&format!("{i:03}.00"))?;
      encode_datum(Datum::Numeric(&dec))
    })
    .collect::<Result<_, Box<dyn error::Error>>>()?;

  let mut stats = StatsCatalog::new();
  stats.insert(
    TableId::new(2),
    TableStat::new(
      1_000,
      vec![
        ColumnStat::from_byte_sample(SqlType::Date, dates, 100, 10),
        ColumnStat::from_byte_sample(SqlType::Timestamp, timestamps, 100, 10),
        ColumnStat::from_byte_sample(SqlType::Text, texts, 100, 10),
        ColumnStat::from_byte_sample(SqlType::Numeric, numerics, 100, 10),
      ],
    ),
  );

  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 2, 4)?;
  let d_bound = bound_param(&mut plan, BoundValue::Date(19_009), SqlType::Date)?;
  let pred = col_cmp_expr(&mut plan, 0, SqlType::Date, BinaryOp::Le, d_bound)?;
  assert!((filter_row_cnt(&mut plan, scan, pred, &stats)? - 100.0).abs() < 1e-6);
  let strict = col_cmp_expr(&mut plan, 0, SqlType::Date, BinaryOp::Lt, d_bound)?;
  assert!((filter_row_cnt(&mut plan, scan, strict, &stats)? - 90.0).abs() < 1e-6);

  let ts_bound = bound_param(
    &mut plan,
    BoundValue::Timestamp(1_700_000_000_000_000 + 89 * 1_000_000),
    SqlType::Timestamp,
  )?;
  let pred = col_cmp_expr(&mut plan, 1, SqlType::Timestamp, BinaryOp::Ge, ts_bound)?;
  let ts_rows = filter_row_cnt(&mut plan, scan, pred, &stats)?;
  assert!(ts_rows > 10.0 && ts_rows < 200.0, "ts_rows={ts_rows}");

  let t_bound = plan.push_expr(
    ExprNode::Text("k019"),
    ExprTy {
      sql_type: SqlType::Text,
      nullable: false,
    },
  )?;
  let pred = col_cmp_expr(&mut plan, 2, SqlType::Text, BinaryOp::Le, t_bound)?;
  assert!((filter_row_cnt(&mut plan, scan, pred, &stats)? - 200.0).abs() < 1e-6);

  let n_bound = bound_param(
    &mut plan,
    BoundValue::Numeric("009.00".to_string()),
    SqlType::Numeric,
  )?;
  let pred = col_cmp_expr(&mut plan, 3, SqlType::Numeric, BinaryOp::Le, n_bound)?;
  assert!((filter_row_cnt(&mut plan, scan, pred, &stats)? - 100.0).abs() < 1e-6);
  Ok(())
}

#[test]
fn exponential_backoff_mitigates_correlated_conjunct_underflow() -> TestResult {
  let make_uniform = |ndv: u32| -> Result<ColumnStat, Box<dyn error::Error>> {
    let sample: Vec<Vec<u8>> = (0..ndv)
      .map(|v| encode_datum(Datum::Int8(i64::from(v))))
      .collect::<Result<_, _>>()?;
    Ok(ColumnStat::from_byte_sample(
      SqlType::Int8,
      sample,
      u64::from(ndv),
      4,
    ))
  };
  let mut stats = StatsCatalog::new();
  stats.insert(
    TableId::new(3),
    TableStat::new(
      10_000,
      vec![
        make_uniform(10)?,
        make_uniform(10)?,
        make_uniform(20)?,
        make_uniform(5)?,
        make_uniform(10)?,
      ],
    ),
  );
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 3, 5)?;
  let zero = plan.push_expr(
    ExprNode::Int8(0),
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  )?;
  let c0 = col_cmp_expr(&mut plan, 0, SqlType::Int8, BinaryOp::Eq, zero)?;
  let c1 = col_cmp_expr(&mut plan, 1, SqlType::Int8, BinaryOp::Eq, zero)?;
  let c2 = col_cmp_expr(&mut plan, 2, SqlType::Int8, BinaryOp::Eq, zero)?;
  let c3 = col_cmp_expr(&mut plan, 3, SqlType::Int8, BinaryOp::Eq, zero)?;
  let c4 = col_cmp_expr(&mut plan, 4, SqlType::Int8, BinaryOp::Eq, zero)?;
  let a1 = plan.push_expr(ExprNode::And(c0, c1), BOOL_TY)?;
  let a2 = plan.push_expr(ExprNode::And(a1, c2), BOOL_TY)?;
  let a3 = plan.push_expr(ExprNode::And(a2, c3), BOOL_TY)?;
  let a4 = plan.push_expr(ExprNode::And(a3, c4), BOOL_TY)?;

  // Sorted selectivities: [0.05, 0.1, 0.1, 0.1, 0.2], capped at 4 terms.
  let expected_sel =
    0.05_f64 * 0.1_f64.sqrt() * 0.1_f64.sqrt().sqrt() * 0.1_f64.sqrt().sqrt().sqrt();
  let actual = filter_row_cnt(&mut plan, scan, a4, &stats)?;
  assert!(
    (actual - 10_000.0 * expected_sel).abs() < 1e-4,
    "actual={actual} expected={}",
    10_000.0 * expected_sel
  );

  // `false` conjunct always collapses selectivity to the 1e-9 floor (1.0 row).
  let f = plan.push_expr(ExprNode::Bool(false), BOOL_TY)?;
  let with_false = plan.push_expr(ExprNode::And(a4, f), BOOL_TY)?;
  assert!((filter_row_cnt(&mut plan, scan, with_false, &stats)? - 1.0).abs() < 1e-6);
  Ok(())
}

#[test]
fn spearman_correlation_uses_average_ranks_for_ties() {
  let ties_asc = vec![b"a".to_vec(), b"a".to_vec(), b"b".to_vec(), b"b".to_vec()];
  let expected = 4.0_f64 / 20.0_f64.sqrt();
  let stat_asc = ColumnStat::from_byte_sample(SqlType::Text, ties_asc, 4, 2);
  assert!(
    (stat_asc.correlation - expected).abs() < 1e-9,
    "asc={}",
    stat_asc.correlation
  );

  let ties_desc = vec![b"b".to_vec(), b"b".to_vec(), b"a".to_vec(), b"a".to_vec()];
  let stat_desc = ColumnStat::from_byte_sample(SqlType::Text, ties_desc, 4, 2);
  assert!(
    (stat_desc.correlation + expected).abs() < 1e-9,
    "desc={}",
    stat_desc.correlation
  );

  let partial_ties = vec![b"a".to_vec(), b"b".to_vec(), b"b".to_vec(), b"c".to_vec()];
  let stat_partial = ColumnStat::from_byte_sample(SqlType::Text, partial_ties, 4, 2);
  let exp_partial = 4.5_f64 / 22.5_f64.sqrt();
  assert!(
    (stat_partial.correlation - exp_partial).abs() < 1e-9,
    "partial={}",
    stat_partial.correlation
  );

  let constant = vec![b"x".to_vec(); 5];
  let stat_const = ColumnStat::from_byte_sample(SqlType::Text, constant, 5, 1);
  assert!((stat_const.correlation - 1.0).abs() < 1e-9);
}

fn brute_force_best_cost(rel_li: &[RelStat], edge_li: &[JoinEdge]) -> f64 {
  let n = rel_li.len();
  let full = (1usize << n) - 1;
  let mut cost_li = vec![f64::INFINITY; 1 << n];
  let mut row_li = vec![1.0_f64; 1 << n];
  let mut ord_li = vec![false; 1 << n];
  for (i, rel) in rel_li.iter().enumerate() {
    let m = 1usize << i;
    cost_li[m] = rel.row_cnt.max(1.0);
    row_li[m] = rel.row_cnt.max(1.0);
    ord_li[m] = rel.ordered;
  }
  for cnt in 2..=n {
    for mask in 1..=full {
      if mask.count_ones() as usize != cnt {
        continue;
      }
      let mut sub = (mask - 1) & mask;
      while sub != 0 {
        let other = mask ^ sub;
        if sub < other && cost_li[sub].is_finite() && cost_li[other].is_finite() {
          let mut sel = 1.0_f64;
          let mut has_edge = false;
          let mut has_equi = false;
          for e in edge_li {
            let cross = ((sub & (1 << e.left)) != 0 && (other & (1 << e.right)) != 0)
              || ((sub & (1 << e.right)) != 0 && (other & (1 << e.left)) != 0);
            if cross {
              has_edge = true;
              has_equi |= e.equi;
              sel *= e.selectivity.clamp(1e-9, 1.0);
            }
          }
          if has_edge {
            let rows = (row_li[sub] * row_li[other] * sel).max(1.0);
            let build = row_li[sub].min(row_li[other]);
            let probe = row_li[sub].max(row_li[other]);
            let probe_factor = if build > 4_096.0 {
              0.05_f64.mul_add((build / 4_096.0).log2(), 1.0)
            } else {
              1.0
            };
            let hash = 2.0_f64.mul_add(build, probe_factor.mul_add(probe, 0.25 * rows));
            let merge = if has_equi && ord_li[sub] && ord_li[other] {
              probe + rows
            } else {
              f64::INFINITY
            };
            let (j_cost, is_merge) = if !has_equi {
              (build * probe, false)
            } else if merge < hash {
              (merge, true)
            } else {
              (hash, false)
            };
            let cand = cost_li[sub] + cost_li[other] + j_cost;
            if cand < cost_li[mask] {
              cost_li[mask] = cand;
              row_li[mask] = rows;
              ord_li[mask] = is_merge;
            }
          }
        }
        sub = (sub - 1) & mask;
      }
    }
  }
  cost_li[full]
}

#[test]
fn dpccp_prunes_sparse_graphs_and_matches_baseline_cost() -> TestResult {
  // 8-node chain: 36 connected subsets vs 255 total, 84 bipartitions.
  let chain_rel: Vec<RelStat> = [500.0, 40.0, 3_000.0, 20.0, 800.0, 100.0, 5_000.0, 60.0]
    .into_iter()
    .map(|r| RelStat::new(r, r as u64, false))
    .collect();
  let chain_edge: Vec<JoinEdge> = (0..7)
    .map(|i| JoinEdge::new(i, i + 1, 0.05, true))
    .collect();
  let (chain_plan, chain_stat) =
    reorder_with_stat(&chain_rel, &chain_edge).ok_or("missing chain plan")?;
  assert_eq!(chain_plan.algorithm, ReorderAlgorithm::DynamicProgramming);
  assert_eq!(chain_plan.leaf_cnt(), 8);
  assert_eq!(chain_stat.csg_cnt, 36);
  assert_eq!(chain_stat.pair_cnt, 84);
  let chain_base = brute_force_best_cost(&chain_rel, &chain_edge);
  assert!(
    (chain_plan.cost - chain_base).abs() < 1e-6,
    "dpccp={} base={chain_base}",
    chain_plan.cost
  );

  // 8-node star: hub 0 + 7 leaves -> 7 + 2^7 = 135 connected subsets vs 255.
  let star_edge: Vec<JoinEdge> = (1..8).map(|i| JoinEdge::new(0, i, 0.02, true)).collect();
  let (star_plan, star_stat) =
    reorder_with_stat(&chain_rel, &star_edge).ok_or("missing star plan")?;
  assert_eq!(star_plan.leaf_cnt(), 8);
  assert_eq!(star_stat.csg_cnt, 135);
  let star_base = brute_force_best_cost(&chain_rel, &star_edge);
  assert!(
    (star_plan.cost - star_base).abs() < 1e-6,
    "dpccp={} base={star_base}",
    star_plan.cost
  );

  // 4-node cycle: verifies topological DPccp order evaluates every split.
  let cyc_rel: Vec<RelStat> = [100.0, 20.0, 800.0, 50.0]
    .into_iter()
    .map(|r| RelStat::new(r, r as u64, false))
    .collect();
  let cyc_edge = vec![
    JoinEdge::new(0, 1, 0.1, true),
    JoinEdge::new(1, 2, 0.05, true),
    JoinEdge::new(2, 3, 0.2, true),
    JoinEdge::new(3, 0, 0.08, true),
  ];
  let (cyc_plan, cyc_stat) = reorder_with_stat(&cyc_rel, &cyc_edge).ok_or("missing cycle plan")?;
  // Connected subsets of a 4-cycle: 4 + 4 + 4 + 1 = 13 (excludes `{0,2}` and `{1,3}`).
  assert_eq!(cyc_stat.csg_cnt, 13);
  let cyc_base = brute_force_best_cost(&cyc_rel, &cyc_edge);
  assert!(
    (cyc_plan.cost - cyc_base).abs() < 1e-6,
    "dpccp={} base={cyc_base}",
    cyc_plan.cost
  );

  // Disconnected two-component graph merges with cross product.
  let disc_edge = vec![
    JoinEdge::new(0, 1, 0.1, true),
    JoinEdge::new(2, 3, 0.1, true),
  ];
  let (disc_plan, disc_stat) =
    reorder_with_stat(&cyc_rel, &disc_edge).ok_or("missing disc plan")?;
  assert_eq!(disc_plan.algorithm, ReorderAlgorithm::DynamicProgramming);
  assert_eq!(disc_plan.leaf_cnt(), 4);
  assert_eq!(disc_stat.csg_cnt, 6);
  assert_eq!(disc_plan.kind, JoinKindPlan::NestedLoopJoin);
  Ok(())
}

fn count_agg_nodes(plan: &PlanIr, root: PlanId) -> usize {
  let mut count = 0usize;
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.node(id) {
      Some(PlanNode::Aggregate(agg)) => {
        count += 1;
        stack.push(agg.input);
      }
      Some(PlanNode::Join(join)) => {
        stack.push(join.left);
        stack.push(join.right);
      }
      Some(PlanNode::Project { input, .. } | PlanNode::Filter { input, .. }) => stack.push(*input),
      _ => {}
    }
  }
  count
}

fn col_ndv(ndv: u64) -> ColumnStat {
  ColumnStat {
    kind: SqlType::Int8,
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

#[test]
fn partial_agg_pushdown_uses_cost_instead_of_half_ratio_cutoff() -> TestResult {
  // Ratio = 0.6 (> 0.5): narrow 2-column table skips pushdown, while wide
  // 20-column table pushes down because narrowing row width saves join cost.
  type BuiltPlan = Result<(PlanIr, StatsCatalog), Box<dyn error::Error>>;
  let build_plan = |fact_cols: u32| -> BuiltPlan {
    let mut fact_stat_li: Vec<ColumnStat> = vec![col_ndv(600)];
    fact_stat_li.resize(fact_cols as usize, col_ndv(10));
    let mut stats = StatsCatalog::new();
    stats.insert(TableId::new(1), TableStat::new(1_000, fact_stat_li));
    stats.insert(
      TableId::new(2),
      TableStat::new(100, vec![col_ndv(100), col_ndv(50)]),
    );

    let mut plan = PlanIr::new();
    plan.stmt_kind = StmtKind::Select;
    let fact = push_scan(&mut plan, 1, fact_cols)?;
    let dim = push_scan(&mut plan, 2, 2)?;
    let rhs = plan.push_expr(
      ExprNode::Column(fact_cols),
      ExprTy {
        sql_type: SqlType::Int8,
        nullable: false,
      },
    )?;
    let on = col_cmp_expr(&mut plan, 0, SqlType::Int8, BinaryOp::Eq, rhs)?;
    let join = plan.push_node(PlanNode::Join(JoinNode {
      kind: JoinKind::Inner,
      left: fact,
      right: dim,
      on: Some(on),
    }))?;
    let g_expr = plan.push_expr(
      ExprNode::Column(0),
      ExprTy {
        sql_type: SqlType::Int8,
        nullable: false,
      },
    )?;
    let gs = plan.push_expr_ref(g_expr)?;
    let val = plan.push_expr(
      ExprNode::Column(1),
      ExprTy {
        sql_type: SqlType::Int8,
        nullable: false,
      },
    )?;
    let agg_idx = plan.push_agg_item(AggItem {
      func: AggFunc::Sum,
      arg: Some(val),
      delim: None,
      distinct: false,
      filter: None,
      order_li: 0..0,
      within_group_dir: None,
    })?;
    let ar = plan.push_agg_ref(agg_idx)?;
    let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: join,
      group_li: gs..gs + 1,
      agg_li: ar..ar + 1,
      having: None,
      grouping_set_li: Vec::new(),
    })))?;
    plan.root = agg;
    Ok((plan, stats))
  };

  let (mut narrow, narrow_stats) = build_plan(2)?;
  OptimizerPipeline::reorder_join(&mut narrow, &narrow_stats);
  assert_eq!(
    count_agg_nodes(&narrow, narrow.root),
    1,
    "narrow 60% ratio should not push"
  );

  let (mut wide, wide_stats) = build_plan(20)?;
  OptimizerPipeline::reorder_join(&mut wide, &wide_stats);
  assert_eq!(
    count_agg_nodes(&wide, wide.root),
    2,
    "wide 60% ratio should push via width savings"
  );
  Ok(())
}

#[path = "support/stats.rs"]
mod stats;

#[test]
fn persisted_frequencies_require_complete_coverage_for_ranges() -> TestResult {
  let mut catalog = StatsCatalog::new();
  let raw = stats::encode_table(
    9,
    1000,
    &[
      (1, 1000, 900, 3, &[("a_b", 50), ("a_", 20), ("a\u{60}", 30)]),
      (2, 1000, 900, 3, &[("a_b", 50)]),
    ],
  )?;
  catalog.insert_sample(TableId::new(9), None, TableSample::decode(&raw)?)?;
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 9, 2)?;
  let ty = ExprTy {
    sql_type: SqlType::Text,
    nullable: true,
  };
  for (col, op, pattern, expected) in [
    (0, BinaryOp::Like, r"a\_%", 70.),
    (0, BinaryOp::Like, "%%", 100.),
    (0, BinaryOp::LikeInsensitive, "a_b", 5.),
    (0, BinaryOp::LikeInsensitive, "a\u{60}", 5.),
    (0, BinaryOp::Ne, "a_b", 50.),
    (0, BinaryOp::Lt, "a\u{60}", 70.),
    (0, BinaryOp::Le, "a\u{60}", 100.),
    (1, BinaryOp::Lt, "a\u{60}", 33.),
    (1, BinaryOp::Like, r"a\_%", 5.),
  ] {
    let rhs = plan.push_expr(ExprNode::Text(pattern), ty)?;
    let pred = col_cmp_expr(&mut plan, col, SqlType::Text, op, rhs)?;
    let rows = filter_row_cnt(&mut plan, scan, pred, &catalog)?;
    assert!(
      (rows - expected).abs() < 1e-6,
      "col={col} {op:?} {pattern}: {rows} vs {expected}"
    );
  }
  let left = plan.push_expr(ExprNode::Text("a%"), ty)?;
  let right = plan.push_expr(ExprNode::Column(0), ty)?;
  let pred = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Like,
      left,
      right,
    },
    BOOL_TY,
  )?;
  assert!((filter_row_cnt(&mut plan, scan, pred, &catalog)? - 5.).abs() < 1e-6);
  Ok(())
}

#[test]
fn adjacent_integer_bounds_exclude_every_value_before_float_projection() -> TestResult {
  for lo in [1_i64, 1_i64 << 53] {
    let mut catalog = StatsCatalog::new();
    let stat = ColumnStat::from_sample(SqlType::Int8, &[lo as f64, (lo + 1) as f64], 1000, 1);
    catalog.insert(TableId::new(9), TableStat::new(1000, vec![stat]));
    let mut plan = PlanIr::new();
    let scan = push_scan(&mut plan, 9, 1)?;
    let ty = ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    };
    let l = plan.push_expr(ExprNode::Int8(lo), ty)?;
    let h = plan.push_expr(ExprNode::Int8(lo + 1), ty)?;
    let gt = col_cmp_expr(&mut plan, 0, SqlType::Int8, BinaryOp::Gt, l)?;
    let lt = col_cmp_expr(&mut plan, 0, SqlType::Int8, BinaryOp::Lt, h)?;
    let pred = plan.push_expr(ExprNode::And(gt, lt), BOOL_TY)?;
    let rows = filter_row_cnt(&mut plan, scan, pred, &catalog)?;
    assert!(rows <= 1., "lo={lo}, rows={rows}");
  }
  Ok(())
}
