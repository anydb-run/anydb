//! r9p4a: JSONB range predicates must not produce index-merge range bounds.

use core::num::NonZeroU32;

use anydb_base::{ColId, DatabaseId, OrgId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{ConstraintKind, ConstraintMeta, FIRST_USER_OID};
use anydb_expr::{BinaryOp, ExprNode};
use anydb_plan::{
  Error, PlanId, PlanIr, PlanNode, ScanNode, StatsCatalog, TableSnapshot,
  opt::{
    ColumnStat, IndexProbe, OptimizerPipeline, TableStat,
    keyrange::{comparison_column_range, key_successor},
    order::index_order_col_li,
    select_index,
  },
};
use anydb_spi_type::SqlType;

use crate::support::{SharedTableSpec, expr, index, shared_table};

fn jsonb_table() -> TableSnapshot {
  let mut snap = shared_table(SharedTableSpec {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(10),
    name: "jsonb_orders",
    phys_table_id: 4107,
    col_li: &[
      ("id", SqlType::Int8),
      ("b", SqlType::Int8),
      ("doc", SqlType::Jsonb),
    ],
  });
  snap.meta.constraint_li = vec![ConstraintMeta {
    pg_oid: NonZeroU32::new(FIRST_USER_OID).expect("non-zero oid"),
    name: "jsonb_orders_pkey".into(),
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

fn jsonb_stats() -> StatsCatalog {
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
        col_stat(SqlType::Jsonb),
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
    col_li: 0..3,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  Ok((plan, scan_id))
}

fn jsonb_literal(plan: &mut PlanIr, text: &'static str) -> Result<anydb_expr::ExprId, Error> {
  let inner = expr(plan, ExprNode::Text(text), SqlType::Text)?;
  expr(
    plan,
    ExprNode::Cast {
      arg: inner,
      to: SqlType::Jsonb,
      type_mod: -1,
    },
    SqlType::Jsonb,
  )
}

fn build_or_plan(
  table: &TableSnapshot,
  doc_op: BinaryOp,
  b_val: i64,
) -> Result<(PlanIr, PlanId), Error> {
  let (mut plan, scan_id) = scan_plan(table)?;
  let doc = expr(&mut plan, ExprNode::Column(2), SqlType::Jsonb)?;
  let lit = jsonb_literal(&mut plan, "9")?;
  let doc_pred = expr(
    &mut plan,
    ExprNode::Binary {
      op: doc_op,
      left: doc,
      right: lit,
    },
    SqlType::Bool,
  )?;
  let b = expr(&mut plan, ExprNode::Column(1), SqlType::Int8)?;
  let b_lit = expr(&mut plan, ExprNode::Int8(b_val), SqlType::Int8)?;
  let b_pred = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: b,
      right: b_lit,
    },
    SqlType::Bool,
  )?;
  let pred = expr(&mut plan, ExprNode::Or(doc_pred, b_pred), SqlType::Bool)?;
  plan.root = plan.push_node(PlanNode::Filter {
    input: scan_id,
    pred,
  })?;
  Ok((plan, scan_id))
}

#[test]
fn r9p4a_jsonb_range_arm_blocks_index_merge() -> Result<(), Error> {
  let table = jsonb_table();
  let stats = jsonb_stats();
  let (mut plan, scan_id) = build_or_plan(&table, BinaryOp::Gt, 42)?;
  assert!(!OptimizerPipeline::plan_index_merge(
    &mut plan, &table, &stats
  ));
  assert!(plan.index_merge_of(scan_id).is_none());
  Ok(())
}

#[test]
fn r10p3_jsonb_index_is_not_marked_ordered() -> Result<(), Error> {
  let table = jsonb_table();
  let jsonb_index = &table.meta.index_li[1];
  assert!(index_order_col_li(&table.meta, jsonb_index).is_none());
  let probe = IndexProbe {
    order_col_li: &[ColId::new(3)],
    ..IndexProbe::default()
  };
  assert!(
    select_index(&table.meta, &probe).is_none(),
    "JSONB index must not satisfy a pure ordering probe"
  );
  Ok(())
}

#[test]
fn r9p4a_jsonb_equality_arm_still_merges() -> Result<(), Error> {
  let table = jsonb_table();
  let stats = jsonb_stats();
  let (mut plan, scan_id) = build_or_plan(&table, BinaryOp::Eq, 42)?;
  assert!(OptimizerPipeline::plan_index_merge(
    &mut plan, &table, &stats
  ));
  let merge = plan.index_merge_of(scan_id).expect("jsonb equality merge");
  assert_eq!(merge.branch_li.len(), 2);
  Ok(())
}

#[test]
fn df1_38_fts_types_cannot_build_btree_keyrange() {
  for ty in [SqlType::TsVector, SqlType::TsQuery] {
    assert!(key_successor(ty, b"\x01\x02").is_none());
    for op in [
      BinaryOp::Eq,
      BinaryOp::Lt,
      BinaryOp::Le,
      BinaryOp::Gt,
      BinaryOp::Ge,
    ] {
      assert!(comparison_column_range(ty, b"\x01\x02", op).is_none());
    }
  }
}
