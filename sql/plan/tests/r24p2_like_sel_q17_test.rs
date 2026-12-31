//! r24p2: calibrated leading-wildcard LIKE selectivity regression tests.

use core::error::Error;

use anydb_base::{ColId, Datum, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_index::{IndexKeyBuf, encode_key_col_into};
use anydb_plan::{
  ExprTy, PlanId, PlanIr, PlanNode, ScanNode, StmtKind,
  catalog::StatsCatalog,
  opt::{ColumnStat, OptimizerPipeline, TableStat},
};
use anydb_spi_type::SqlType;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const fn ty(sql_type: SqlType, nullable: bool) -> ExprTy {
  ExprTy { sql_type, nullable }
}

fn push_scan(
  plan: &mut PlanIr,
  table_id: u64,
  col_li: &[u32],
  key_slot: Option<u32>,
  filter: Option<ExprId>,
) -> TestResult<PlanId> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for &cid in col_li {
    plan.col_ref_li.push(ColId::new(cid));
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 1,
    col_li: start..end,
    key_slot,
    sys_col_li: Vec::new(),
    filter,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

fn estimate_filter_rows(
  plan: &PlanIr,
  pattern: &'static str,
  stats: &StatsCatalog,
) -> TestResult<f64> {
  let mut p = plan.clone();
  let scan = push_scan(&mut p, 1, &[1, 2], Some(0), None)?;
  let col = p.push_expr(ExprNode::Column(1), ty(SqlType::Text, true))?;
  let pat = p.push_expr(ExprNode::Text(pattern), ty(SqlType::Text, false))?;
  let pred = p.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Like,
      left: col,
      right: pat,
    },
    ty(SqlType::Bool, true),
  )?;
  let filter = p.push_node(PlanNode::Filter { input: scan, pred })?;
  p.root = filter;
  let costs = OptimizerPipeline::estimate_cost(&p.as_ref(), filter, stats, None);
  Ok(costs.get(&filter).map_or(0.0, |c| c.row_cnt))
}

fn build_text_stats(null_frac: f64) -> TestResult<StatsCatalog> {
  let mut sample = Vec::with_capacity(200);
  for i in 0..200u32 {
    let text = format!("p{i:02}_val");
    let mut buf = IndexKeyBuf::new();
    encode_key_col_into(Datum::Text(&text), &mut buf)?;
    sample.push(buf.into_vec());
  }
  let mut text_stat = ColumnStat::from_byte_sample(SqlType::Text, sample, 200, 100);
  text_stat.null_frac = null_frac;
  let id_stat = ColumnStat {
    kind: SqlType::Int8,
    numeric_prec: None,
    numeric_scale: None,
    ndv: 200_000,
    null_frac: 0.0,
    histogram: None,
    byte_histogram: None,
    top_n: None,
    correlation: 1.0,
    sketch: None,
  };
  let mut stats = StatsCatalog::new();
  stats.insert_with_col_li(
    TableId::new(1),
    &[ColId::new(1), ColId::new(2)],
    TableStat {
      row_cnt: 200_000,
      col_li: vec![id_stat, text_stat],
    },
  );
  Ok(stats)
}

#[test]
fn like_leading_wildcard_005_vs_prefix_histogram() -> TestResult {
  let mut base = PlanIr::new();
  base.stmt_kind = StmtKind::Select;

  let stats = build_text_stats(0.0)?;
  let leading_rows = estimate_filter_rows(&base, "%val%", &stats)?;
  let prefix_rows = estimate_filter_rows(&base, "p00%", &stats)?;

  assert!(
    (leading_rows - 10_000.0).abs() < 1e-3,
    "expected 200_000 * 0.05 = 10_000 rows for LIKE '%val%', got {leading_rows}"
  );
  assert!(
    prefix_rows < leading_rows,
    "prefix LIKE 'p00%' ({prefix_rows}) must remain more selective than leading wildcard '%val%' ({leading_rows})"
  );
  assert!(
    prefix_rows < 5_000.0,
    "prefix LIKE 'p00%' should use byte histogram range estimate (~1%), got {prefix_rows}"
  );

  let stats_null = build_text_stats(0.2)?;
  let leading_null_rows = estimate_filter_rows(&base, "%val%", &stats_null)?;
  assert!(
    (leading_null_rows - 8_000.0).abs() < 1e-3,
    "expected 200_000 * 0.05 * 0.8 = 8_000 rows with null_frac=0.2, got {leading_null_rows}"
  );
  Ok(())
}
