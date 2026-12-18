//! r9p4 regressions: cast width direction and type modifiers keep range
//! derivation aligned with PostgreSQL full-scan semantics.

use core::num::NonZeroU32;

use anydb_base::{
  ColId, DatabaseId, KeyRange, OrgId, SchemaId, ScopeId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ConstraintKind, ConstraintMeta, FIRST_USER_OID};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  Error, PlanId, PlanIr, PlanNode, ScanNode, StatsCatalog, TableSnapshot,
  opt::{ColumnStat, OptimizerPipeline, TableStat, prune_scan},
};

use crate::support::{SharedTableSpec, expr, index, shared_table};

fn column(plan: &mut PlanIr, sql_type: SqlType) -> ExprId {
  expr(plan, ExprNode::Column(0), sql_type).expect("column expr")
}

fn compare(plan: &mut PlanIr, op: BinaryOp, left: ExprId, right: ExprId) -> ExprId {
  expr(plan, ExprNode::Binary { op, left, right }, SqlType::Bool).expect("binary expr")
}

fn cast(plan: &mut PlanIr, arg: ExprId, to: SqlType, type_mod: i32) -> ExprId {
  expr(plan, ExprNode::Cast { arg, to, type_mod }, to).expect("cast expr")
}

fn cast_table() -> TableSnapshot {
  let mut snap = shared_table(SharedTableSpec {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(10),
    name: "cast_orders",
    scope_id: ScopeId::new(1),
    phys_table_id: 1035,
    col_li: &[
      ("id", SqlType::Int8),
      ("b", SqlType::Int8),
      ("k", SqlType::Text),
    ],
  });
  snap.meta.constraint_li = vec![ConstraintMeta {
    pg_oid: NonZeroU32::new(FIRST_USER_OID).expect("non-zero oid"),
    name: "cast_orders_pkey".into(),
    kind: ConstraintKind::PrimaryKey,
    col_li: vec![ColId::new(1)],
    conenforced: true,
    conperiod: false,
    convalidated: true,
    expr_raw: None,
  }];
  snap.meta.index_li = vec![
    index(202, vec![ColId::new(2)]),
    index(203, vec![ColId::new(3)]),
  ];
  snap
}

fn cast_stats() -> StatsCatalog {
  let mut stats = StatsCatalog::new();
  let col_stat = |kind: SqlType| ColumnStat {
    kind,
    numeric_prec: None,
    numeric_scale: None,
    ndv: 1_000,
    null_frac: 0.0,
    histogram: None,
    byte_histogram: None,
    top_n: None,
    correlation: 0.0,
    sketch: None,
  };
  stats.insert(
    TableId::new(10),
    TableStat {
      row_cnt: 100_000,
      col_li: vec![
        col_stat(SqlType::Int8),
        col_stat(SqlType::Int8),
        col_stat(SqlType::Text),
      ],
    },
  );
  stats
}

fn scan_plan(table: &TableSnapshot) -> Result<(PlanIr, PlanId), Error> {
  let mut plan = PlanIr::new();
  plan
    .col_ref_li
    .extend([ColId::new(1), ColId::new(2), ColId::new(3)]);
  let scan_id = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: table.meta.table_id,
    schema_sig: 1,
    scope_id: table.meta.scope_id,
    col_li: 0..3,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  Ok((plan, scan_id))
}

fn attach_or_filter(
  plan: &mut PlanIr,
  scan_id: PlanId,
  left: ExprId,
  right: ExprId,
) -> Result<(), Error> {
  let pred = expr(plan, ExprNode::Or(left, right), SqlType::Bool)?;
  plan.root = plan.push_node(PlanNode::Filter {
    input: scan_id,
    pred,
  })?;
  Ok(())
}

#[test]
fn literal_typmod_cast_stays_unpruned() {
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Text);
  let lit = expr(&mut plan, ExprNode::Text("abcdef"), SqlType::Text).expect("text");
  // `varchar(2)` carries typmod 2 + VARHDRSZ.
  let cast_lit = cast(&mut plan, lit, SqlType::Varchar, 6);
  let pred = compare(&mut plan, BinaryOp::Eq, col, cast_lit);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(!pruned.full);
  assert_eq!(pruned.range_li, vec![KeyRange::all()]);
}

#[test]
fn unmodified_text_cast_is_still_pruned() {
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Text);
  let lit = expr(&mut plan, ExprNode::Text("abc"), SqlType::Text).expect("text");
  let cast_lit = cast(&mut plan, lit, SqlType::Varchar, -1);
  let pred = compare(&mut plan, BinaryOp::Eq, col, cast_lit);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(pruned.full);
  assert_eq!(pruned.range_li.len(), 1);
}

#[test]
fn column_narrowing_cast_blocks_index_merge_arm() -> Result<(), Error> {
  let table = cast_table();
  let stats = cast_stats();
  let (mut plan, scan_id) = scan_plan(&table)?;
  let id = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let one = expr(&mut plan, ExprNode::Int8(1), SqlType::Int8)?;
  let narrow = cast(&mut plan, id, SqlType::Int2, -1);
  let left = compare(&mut plan, BinaryOp::Eq, narrow, one);
  let b = expr(&mut plan, ExprNode::Column(1), SqlType::Int8)?;
  let b42 = expr(&mut plan, ExprNode::Int8(42), SqlType::Int8)?;
  let right = compare(&mut plan, BinaryOp::Eq, b, b42);
  attach_or_filter(&mut plan, scan_id, left, right)?;
  assert!(!OptimizerPipeline::plan_index_merge(
    &mut plan, &table, &stats
  ));
  Ok(())
}

#[test]
fn column_typmod_cast_blocks_index_merge_arm() -> Result<(), Error> {
  let table = cast_table();
  let stats = cast_stats();
  let (mut plan, scan_id) = scan_plan(&table)?;
  let k = expr(&mut plan, ExprNode::Column(2), SqlType::Text)?;
  let ab = expr(&mut plan, ExprNode::Text("ab"), SqlType::Text)?;
  let narrowed = cast(&mut plan, k, SqlType::Varchar, 6);
  let left = compare(&mut plan, BinaryOp::Eq, narrowed, ab);
  let b = expr(&mut plan, ExprNode::Column(1), SqlType::Int8)?;
  let b42 = expr(&mut plan, ExprNode::Int8(42), SqlType::Int8)?;
  let right = compare(&mut plan, BinaryOp::Eq, b, b42);
  attach_or_filter(&mut plan, scan_id, left, right)?;
  assert!(!OptimizerPipeline::plan_index_merge(
    &mut plan, &table, &stats
  ));
  Ok(())
}

#[test]
fn column_char_cast_blocks_index_merge_arm() -> Result<(), Error> {
  let table = cast_table();
  let stats = cast_stats();
  let (mut plan, scan_id) = scan_plan(&table)?;
  let k = expr(&mut plan, ExprNode::Column(2), SqlType::Text)?;
  let ab = expr(&mut plan, ExprNode::Text("ab"), SqlType::Char)?;
  let padded = cast(&mut plan, k, SqlType::Bpchar, -1);
  let left = compare(&mut plan, BinaryOp::Eq, padded, ab);
  let b = expr(&mut plan, ExprNode::Column(1), SqlType::Int8)?;
  let b42 = expr(&mut plan, ExprNode::Int8(42), SqlType::Int8)?;
  let right = compare(&mut plan, BinaryOp::Eq, b, b42);
  attach_or_filter(&mut plan, scan_id, left, right)?;
  assert!(!OptimizerPipeline::plan_index_merge(
    &mut plan, &table, &stats
  ));
  Ok(())
}

#[test]
fn column_widening_cast_keeps_index_merge_arm() -> Result<(), Error> {
  let table = cast_table();
  let stats = cast_stats();
  let (mut plan, scan_id) = scan_plan(&table)?;
  let id = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let one = expr(&mut plan, ExprNode::Int8(1), SqlType::Int128)?;
  let widened = cast(&mut plan, id, SqlType::Int128, -1);
  let left = compare(&mut plan, BinaryOp::Eq, widened, one);
  let b = expr(&mut plan, ExprNode::Column(1), SqlType::Int8)?;
  let b42 = expr(&mut plan, ExprNode::Int8(42), SqlType::Int8)?;
  let right = compare(&mut plan, BinaryOp::Eq, b, b42);
  attach_or_filter(&mut plan, scan_id, left, right)?;
  assert!(OptimizerPipeline::plan_index_merge(
    &mut plan, &table, &stats
  ));
  Ok(())
}

#[test]
fn literal_narrowing_overflow_is_not_pruned() {
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Int2);
  let wide = expr(&mut plan, ExprNode::Int4(40_000), SqlType::Int4).expect("int4");
  let narrow = cast(&mut plan, wide, SqlType::Int2, -1);
  let pred = compare(&mut plan, BinaryOp::Eq, col, narrow);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(!pruned.full);
  assert_eq!(pruned.range_li, vec![KeyRange::all()]);
}
