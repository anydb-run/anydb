//! r9p11: contradictory `OR` arms are pruned instead of degrading to full scans.

use core::num::NonZeroU32;

use anydb_base::{
  ColId, DatabaseId, IndexId, KeyBound, OrgId, SchemaId, ScopeId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ConstraintKind, ConstraintMeta, FIRST_USER_OID};
use anydb_expr::{BinaryOp, ExprNode};
use anydb_plan::{
  Error, IndexMergeBranch, IndexMergePlan, PlanId, PlanIr, PlanNode, ScanNode, StatsCatalog,
  TableSnapshot,
  opt::{ColumnStat, OptimizerPipeline, TableStat},
};

use crate::support::{SharedTableSpec, expr, index, shared_table};

fn orders_table() -> TableSnapshot {
  let mut snap = shared_table(SharedTableSpec {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(10),
    name: "orders",
    scope_id: ScopeId::new(1),
    phys_table_id: 1034,
    col_li: &[
      ("id", SqlType::Int8),
      ("a", SqlType::Int8),
      ("b", SqlType::Int8),
      ("c", SqlType::Int8),
    ],
  });
  snap.meta.constraint_li = vec![ConstraintMeta {
    pg_oid: NonZeroU32::new(FIRST_USER_OID).expect("non-zero oid"),
    name: "orders_pkey".into(),
    kind: ConstraintKind::PrimaryKey,
    col_li: vec![ColId::new(1)],
    conenforced: true,
    conperiod: false,
    convalidated: true,
    expr_raw: None,
  }];
  snap.meta.index_li = vec![
    index(201, vec![ColId::new(2), ColId::new(4)]),
    index(202, vec![ColId::new(3)]),
  ];
  snap
}

fn stats_with_rows(table_id: TableId, row_cnt: u64, ndv: u64) -> StatsCatalog {
  let mut stats = StatsCatalog::new();
  let col_stat = |correlation: f64| ColumnStat {
    kind: SqlType::Int8,
    numeric_prec: None,
    numeric_scale: None,
    ndv,
    null_frac: 0.0,
    histogram: None,
    byte_histogram: None,
    top_n: None,
    correlation,
    sketch: None,
  };
  stats.insert(
    table_id,
    TableStat {
      row_cnt,
      col_li: vec![
        col_stat(1.0),
        col_stat(0.0),
        col_stat(0.0),
        col_stat(0.0),
      ],
    },
  );
  stats
}

/// Builds `(range_col > 10 AND range_col < 5) OR eq_col = eq_val`.
fn build_range_or_plan(
  table: &TableSnapshot,
  range_col: u32,
  eq_col: u32,
  eq_val: i64,
) -> Result<(PlanIr, PlanId), Error> {
  let mut plan = PlanIr::new();
  let c_start = u32::try_from(plan.col_ref_li.len()).map_err(|_| Error::Internal("overflow"))?;
  plan
    .col_ref_li
    .extend([ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)]);
  let c_end = u32::try_from(plan.col_ref_li.len()).map_err(|_| Error::Internal("overflow"))?;

  let col_hi = expr(&mut plan, ExprNode::Column(range_col), SqlType::Int8)?;
  let lit_hi = expr(&mut plan, ExprNode::Int8(10), SqlType::Int8)?;
  let gt = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: col_hi,
      right: lit_hi,
    },
    SqlType::Bool,
  )?;
  let col_lo = expr(&mut plan, ExprNode::Column(range_col), SqlType::Int8)?;
  let lit_lo = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8)?;
  let lt = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: col_lo,
      right: lit_lo,
    },
    SqlType::Bool,
  )?;
  let contradiction = expr(&mut plan, ExprNode::And(gt, lt), SqlType::Bool)?;

  let eq_col_expr = expr(&mut plan, ExprNode::Column(eq_col), SqlType::Int8)?;
  let eq_lit = expr(&mut plan, ExprNode::Int8(eq_val), SqlType::Int8)?;
  let eq_pred = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: eq_col_expr,
      right: eq_lit,
    },
    SqlType::Bool,
  )?;

  let or_pred = expr(&mut plan, ExprNode::Or(contradiction, eq_pred), SqlType::Bool)?;
  let scan_id = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: table.meta.table_id,
    schema_sig: 1,
    scope_id: table.meta.scope_id,
    col_li: c_start..c_end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  plan.root = plan.push_node(PlanNode::Filter {
    input: scan_id,
    pred: or_pred,
  })?;
  Ok((plan, scan_id))
}

fn assert_pruned_to_branch(merge: &IndexMergePlan, expected_index: Option<IndexId>) {
  assert_eq!(merge.branch_li.len(), 1);
  assert_single_non_full_range(&merge.branch_li[0], expected_index);
}

fn assert_single_non_full_range(branch: &IndexMergeBranch, expected_index: Option<IndexId>) {
  assert_eq!(branch.index_id, expected_index);
  assert_eq!(branch.range_li.len(), 1);
  let range = &branch.range_li[0];
  assert!(!range.is_empty(), "pruned branch must not carry an empty range");
  assert!(
    !matches!(
      (&range.begin, &range.end),
      (KeyBound::Unbounded, KeyBound::Unbounded)
    ),
    "contradictory branch must not degrade to a full scan"
  );
}

#[test]
fn plan_index_merge_prunes_contradictory_secondary_branch() -> Result<(), Error> {
  let table = orders_table();
  let stats = stats_with_rows(table.meta.table_id, 100_000, 1_000);
  // `(a > 10 AND a < 5) OR id = 1`: the contradictory secondary arm is dropped,
  // leaving only the primary-key point branch.
  let (mut plan, scan_id) = build_range_or_plan(&table, 1, 0, 1)?;
  assert!(OptimizerPipeline::plan_index_merge(
    &mut plan, &table, &stats
  ));
  let merge = plan.index_merge_of(scan_id).expect("index merge attached");
  assert_pruned_to_branch(merge, None);
  let KeyBound::Included(pk_start) = &merge.branch_li[0].range_li[0].begin else {
    panic!("expected included PK bound");
  };
  assert_eq!(pk_start.as_slice(), &anydb_tuple::encode_i64(1));
  Ok(())
}

#[test]
fn plan_index_merge_prunes_contradictory_int_handle_pk_branch() -> Result<(), Error> {
  let table = orders_table();
  let stats = stats_with_rows(table.meta.table_id, 100_000, 1_000);
  // `(id > 10 AND id < 5) OR b = 42`: the empty PK branch is dropped.
  let (mut plan, scan_id) = build_range_or_plan(&table, 0, 2, 42)?;
  assert!(OptimizerPipeline::plan_index_merge(
    &mut plan, &table, &stats
  ));
  let merge = plan.index_merge_of(scan_id).expect("index merge attached");
  assert_pruned_to_branch(merge, Some(IndexId::new(202)));
  Ok(())
}

#[test]
fn plan_index_merge_prunes_contradictory_common_handle_pk_branch() -> Result<(), Error> {
  let table = orders_table();
  let mut common_meta = table.meta.clone();
  common_meta.constraint_li[0].col_li = vec![ColId::new(1), ColId::new(2)];
  let common_snap = TableSnapshot::from_meta(common_meta);
  let stats = stats_with_rows(common_snap.meta.table_id, 100_000, 1_000);
  // `(id > 10 AND id < 5) OR b = 42` on a CommonHandle PK table.
  let (mut plan, scan_id) = build_range_or_plan(&common_snap, 0, 2, 42)?;
  assert!(OptimizerPipeline::plan_index_merge(
    &mut plan,
    &common_snap,
    &stats
  ));
  let merge = plan.index_merge_of(scan_id).expect("index merge attached");
  assert_pruned_to_branch(merge, Some(IndexId::new(202)));
  Ok(())
}
