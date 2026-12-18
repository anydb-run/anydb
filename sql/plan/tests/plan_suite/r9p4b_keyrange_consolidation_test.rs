//! r9p4b regressions: shared key-range algebra, endpoint tightening and
//! strict lower-bound conversion stay byte-identical across plan paths.

use core::num::NonZeroU32;

use anydb_base::{
  ColId, DatabaseId, IndexId, KeyBound, OrgId, SchemaId, ScopeId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ConstraintKind, ConstraintMeta, FIRST_USER_OID};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_index::index_prefix;
use anydb_plan::{
  Error, PlanId, PlanIr, PlanNode, ScanNode, StatsCatalog, TableSnapshot,
  opt::{
    ColumnStat, OptimizerPipeline, TableStat, keyrange,
    literal_key_bytes, prune_scan,
  },
};

use crate::support::{SharedTableSpec, expr, index, shared_table};

fn column(plan: &mut PlanIr, slot: u32, sql_type: SqlType) -> ExprId {
  expr(plan, ExprNode::Column(slot), sql_type).expect("column expr")
}

fn compare(plan: &mut PlanIr, op: BinaryOp, left: ExprId, right: ExprId) -> ExprId {
  expr(plan, ExprNode::Binary { op, left, right }, SqlType::Bool).expect("binary expr")
}

fn plan_table() -> TableSnapshot {
  let mut snap = shared_table(SharedTableSpec {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(10),
    name: "consolidate",
    scope_id: ScopeId::new(1),
    phys_table_id: 1034,
    col_li: &[
      ("id", SqlType::Int8),
      ("a", SqlType::Int8),
      ("b", SqlType::Int8),
    ],
  });
  snap.meta.constraint_li = vec![ConstraintMeta {
    pg_oid: NonZeroU32::new(FIRST_USER_OID).expect("non-zero oid"),
    name: "consolidate_pkey".into(),
    kind: ConstraintKind::PrimaryKey,
    col_li: vec![ColId::new(1)],
    conenforced: true,
    conperiod: false,
    convalidated: true,
    expr_raw: None,
  }];
  snap.meta.index_li = vec![
    index(201, vec![ColId::new(2)]),
    index(202, vec![ColId::new(3)]),
  ];
  snap
}

fn stats() -> StatsCatalog {
  let mut stats = StatsCatalog::new();
  let col_stat = || ColumnStat {
    kind: SqlType::Int8,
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
      col_li: vec![col_stat(), col_stat(), col_stat()],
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

#[test]
fn r9p4b_gt_excluded_lower_matches_logical_successor_bytes() {
  for value in [255_i64, 511, -257] {
    let mut plan = PlanIr::new();
    let col = column(&mut plan, 0, SqlType::Int8);
    let literal = expr(&mut plan, ExprNode::Int8(value), SqlType::Int8).expect("literal");
    let key = literal_key_bytes(&plan.as_ref(), SqlType::Int8, literal).expect("encoded");
    let next_literal = expr(&mut plan, ExprNode::Int8(value + 1), SqlType::Int8).expect("next");
    let next = literal_key_bytes(&plan.as_ref(), SqlType::Int8, next_literal).expect("next key");
    assert_eq!(
      keyrange::key_successor(SqlType::Int8, &key),
      Some(next.clone()),
      "value {value}"
    );
    let pred = compare(&mut plan, BinaryOp::Gt, col, literal);
    let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
    assert!(pruned.full);
    assert_eq!(
      pruned.range_li,
      vec![anydb_base::KeyRange::with_bound(
        KeyBound::Included(next),
        KeyBound::Unbounded,
      )],
      "value {value}"
    );
  }
}

#[test]
fn r9p4b_like_prefix_matches_shared_bounds() {
  let mut plan = PlanIr::new();
  let col = column(&mut plan, 0, SqlType::Text);
  let pattern = expr(&mut plan, ExprNode::Text("abc%"), SqlType::Text).expect("pattern");
  let pred = compare(&mut plan, BinaryOp::Like, col, pattern);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(pruned.full);
  let lower_lit = expr(&mut plan, ExprNode::Text("abc"), SqlType::Text).expect("lower");
  let upper_lit = expr(&mut plan, ExprNode::Text("abd"), SqlType::Text).expect("upper");
  let lower = literal_key_bytes(&plan.as_ref(), SqlType::Text, lower_lit).expect("lower key");
  let upper = literal_key_bytes(&plan.as_ref(), SqlType::Text, upper_lit).expect("upper key");
  assert_eq!(pruned.range_li.len(), 1);
  assert_eq!(pruned.range_li[0].begin, KeyBound::Included(lower.clone()));
  assert_eq!(pruned.range_li[0].end, KeyBound::Excluded(upper.clone()));

  let direct = keyrange::like_column_range("abc%", |raw| match raw {
    b"abc" => Some(lower.clone()),
    b"abd" => Some(upper.clone()),
    _ => None,
  })
  .expect("direct bounds");
  assert_eq!(
    (direct.0, direct.1, direct.2),
    (
      KeyBound::Included(lower),
      KeyBound::Excluded(upper),
      true
    )
  );
}

#[test]
fn r9p4b_index_merge_excluded_lower_matches_prune_scan() -> Result<(), Error> {
  let table = plan_table();
  let stats = stats();
  let (mut plan, scan_id) = scan_plan(&table)?;
  let a_gt = column(&mut plan, 1, SqlType::Int8);
  let low = expr(&mut plan, ExprNode::Int8(255), SqlType::Int8)?;
  let gt = compare(&mut plan, BinaryOp::Gt, a_gt, low);
  let a_lt = column(&mut plan, 1, SqlType::Int8);
  let hi = expr(&mut plan, ExprNode::Int8(1000), SqlType::Int8)?;
  let lt = compare(&mut plan, BinaryOp::Lt, a_lt, hi);
  let left = expr(&mut plan, ExprNode::And(gt, lt), SqlType::Bool)?;
  let b = column(&mut plan, 2, SqlType::Int8);
  let b42 = expr(&mut plan, ExprNode::Int8(42), SqlType::Int8)?;
  let right = compare(&mut plan, BinaryOp::Eq, b, b42);
  let or_pred = expr(&mut plan, ExprNode::Or(left, right), SqlType::Bool)?;
  plan.root = plan.push_node(PlanNode::Filter {
    input: scan_id,
    pred: or_pred,
  })?;

  let mut expected_plan = PlanIr::new();
  let col = column(&mut expected_plan, 0, SqlType::Int8);
  let lit = expr(&mut expected_plan, ExprNode::Int8(255), SqlType::Int8)?;
  let pred = compare(&mut expected_plan, BinaryOp::Gt, col, lit);
  let pruned = prune_scan(&expected_plan.as_ref(), Some(pred), 0, None)?;
  let KeyBound::Included(expected_col) = &pruned.range_li[0].begin else {
    panic!("expected included lower bound");
  };
  let prefix = index_prefix(
    table.meta.phys_table_id,
    IndexId::new(201),
    table.meta.scope_id,
  )
  .map_err(|_| Error::Internal("index prefix"))?;
  let mut expected = prefix;
  expected.extend_from_slice(expected_col);

  assert!(OptimizerPipeline::plan_index_merge(
    &mut plan, &table, &stats
  ));
  let merge = plan.index_merge_of(scan_id).expect("index merge attached");
  let branch = merge
    .branch_li
    .iter()
    .find(|branch| branch.index_id == Some(IndexId::new(201)))
    .expect("secondary branch");
  assert_eq!(branch.range_li.len(), 1);
  let KeyBound::Included(begin) = &branch.range_li[0].begin else {
    panic!("expected included lower bound");
  };
  assert_eq!(begin, &expected);
  Ok(())
}
