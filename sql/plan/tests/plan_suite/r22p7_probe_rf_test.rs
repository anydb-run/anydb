//! r22p7 tests: binary-order-preserving runtime filter type eligibility and
//! splitter retention of static `IN` hints when `above_pred_li` is present.

use anydb_base::{ColId, SqlType, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ColumnHint, ExprId, ExprNode};
use anydb_plan::{
  PlanIr, PlanNode, ProjectItem, ScanNode,
  opt::{
    PushdownSplitter, RuntimeFilterKind, SplitterCtx, splitter::supports_probe_runtime_filter,
  },
};
use anydb_sql_dialect::PgDialect;

use crate::support::expr;

fn build_in_list(
  plan: &mut PlanIr,
  col_slot: u32,
  count: i64,
) -> Result<ExprId, anydb_plan::Error> {
  let mut acc = None;
  for val in 0..count {
    let col = expr(plan, ExprNode::Column(col_slot), SqlType::Int8)?;
    let lit = expr(plan, ExprNode::Int8(val), SqlType::Int8)?;
    let eq = expr(
      plan,
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: col,
        right: lit,
      },
      SqlType::Bool,
    )?;
    acc = Some(match acc {
      None => eq,
      Some(prev) => expr(plan, ExprNode::Or(prev, eq), SqlType::Bool)?,
    });
  }
  acc.ok_or(anydb_plan::Error::InvalidPlan("empty in list"))
}

#[test]
fn supports_probe_runtime_filter_matches_order_preserving_types() {
  for ty in [
    SqlType::Int1,
    SqlType::Int2,
    SqlType::Int4,
    SqlType::Int8,
    SqlType::Uint1,
    SqlType::Uint2,
    SqlType::Uint4,
    SqlType::Uint8,
    SqlType::Oid,
    SqlType::Date,
    SqlType::Time,
    SqlType::Timestamp,
    SqlType::TimestampTz,
  ] {
    assert!(
      supports_probe_runtime_filter(ty),
      "expected {ty:?} to support probe runtime filter pushdown"
    );
  }
  for ty in [
    SqlType::Bool,
    SqlType::Int128,
    SqlType::Uint128,
    SqlType::Float4,
    SqlType::Float8,
    SqlType::Numeric,
    SqlType::Text,
    SqlType::Varchar,
    SqlType::Bytea,
    SqlType::Jsonb,
    SqlType::Unknown,
  ] {
    assert!(
      !supports_probe_runtime_filter(ty),
      "expected {ty:?} to reject probe runtime filter pushdown"
    );
  }
}

#[test]
fn splitter_keeps_runtime_filter_when_filter_sits_above_project() -> Result<(), anydb_plan::Error> {
  let mut plan = PlanIr::new();
  plan.col_ref_li = vec![ColId::new(1), ColId::new(2)];
  let scan_filter = build_in_list(&mut plan, 1, 128)?;
  let scan_id = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 1,
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: Some(scan_filter),
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let p0 = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let p1 = expr(&mut plan, ExprNode::Column(1), SqlType::Int8)?;
  plan.project_item_li = vec![
    ProjectItem {
      expr: p0,
      name_id: 0,
    },
    ProjectItem {
      expr: p1,
      name_id: 0,
    },
  ];
  let proj_id = plan.push_node(PlanNode::Project {
    input: scan_id,
    item_li: 0..2,
  })?;
  let col0 = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let ten = expr(&mut plan, ExprNode::Int8(10), SqlType::Int8)?;
  let above_pred = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: col0,
      right: ten,
    },
    SqlType::Bool,
  )?;
  let top_id = plan.push_node(PlanNode::Filter {
    input: proj_id,
    pred: above_pred,
  })?;
  plan.root = top_id;
  let ctx = SplitterCtx {
    col_hint_li: vec![
      ColumnHint::new(SqlType::Int8),
      ColumnHint::new(SqlType::Int8),
    ],
    ..SplitterCtx::default()
  };
  let pushdown = PushdownSplitter::<PgDialect>::new(PlanIr::as_ref(&plan), ctx).split(top_id)?;
  let rf = pushdown
    .runtime_filter
    .as_ref()
    .expect("static IN filter below Project must survive an above filter");
  assert_eq!(rf.kind, RuntimeFilterKind::StaticIn);
  assert_eq!(rf.sql_type, SqlType::Int8);
  assert_eq!(rf.build_row_cnt, 128);
  assert!(rf.filter.is_some());
  Ok(())
}
