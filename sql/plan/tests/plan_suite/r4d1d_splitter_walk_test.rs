//! Deep plan nesting: the post-order walk must stay iterative.

use anydb_base::{SqlType, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ExprNode};
use anydb_plan::{
  Error, PlanId, PlanIr, PlanNode, ScanNode,
  opt::{LocalExec, SplitterCtx, TiKvExec, TiKvPushdownSplitter},
};
use anydb_sql_dialect::{MariaDbDialect, PgDialect, SqlDialect};

use crate::support::expr;

/// Depth well beyond any thread stack the recursive walk could survive.
const DEPTH: u32 = 30_000;

fn base_scan(plan: &mut PlanIr) -> Result<PlanId, Error> {
  plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 1,
    scope_id: None,
    col_li: 0..1,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))
}

/// Builds `Scan <- Filter <- ... <- Filter` with `DEPTH` stacked filters.
fn deep_filter_chain() -> Result<PlanIr, Error> {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let one = expr(&mut plan, ExprNode::Int8(1), SqlType::Int8)?;
  expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: col,
      right: one,
    },
    SqlType::Bool,
  )?;
  let leaf = expr(&mut plan, ExprNode::Bool(true), SqlType::Bool)?;
  let mut root = base_scan(&mut plan)?;
  // Every constant filter is trivially pushable, so the split also exercises
  // the whole downstream selection path at this depth.
  for _ in 0..DEPTH {
    root = plan.push_node(PlanNode::Filter {
      input: root,
      pred: leaf,
    })?;
  }
  Ok(plan.with_root(root))
}

fn split_deep<D: SqlDialect>() -> Result<(), Error> {
  let plan = deep_filter_chain()?;
  let split =
    TiKvPushdownSplitter::<D>::new(plan.as_ref(), SplitterCtx::default()).split(plan.root())?;
  // The scan lowers into TiKV and every constant filter rides along in the
  // pushed selection; nothing may fall back to a local pipeline.
  assert!(
    split.has_exec(|exec| matches!(exec, TiKvExec::TableScan { .. })),
    "deep chain must still choose the TiKV scan"
  );
  assert!(
    !split.has_local(|local| matches!(local, LocalExec::KvScan | LocalExec::Exchange)),
    "deep chain must not fall back to a local scan"
  );
  Ok(())
}

#[test]
fn deeply_nested_filters_do_not_overflow_the_walk() {
  split_deep::<PgDialect>().expect("pg deep walk");
  split_deep::<MariaDbDialect>().expect("maria deep walk");
}

#[test]
fn a_deep_limit_chain_merges_into_one_local_limit() {
  // Nested `Limit` nodes are the merge branch of the walk: each new limit
  // above a carried limit turns the subtree local without recursing.
  let mut plan = PlanIr::new();
  expr(&mut plan, ExprNode::Column(0), SqlType::Int8).expect("col");
  let scan = base_scan(&mut plan).expect("scan");
  let five = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8).expect("five");
  let mut root = scan;
  for _ in 0..64 {
    root = plan
      .push_node(PlanNode::Limit {
        input: root,
        limit: Some(five),
        offset: Some(five),
        ties: None,
      })
      .expect("limit");
  }
  let plan = plan.with_root(root);
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())
    .expect("split");
  assert!(
    split.has_exec(|exec| matches!(exec, TiKvExec::TableScan { .. })),
    "the scan below nested limits still pushes"
  );
  assert!(
    !split.has_exec(|exec| matches!(exec, TiKvExec::Limit { .. })),
    "nested limits cannot merge into one scan limit"
  );
  assert!(
    split.has_local(|local| matches!(local, LocalExec::Limit)),
    "nested limits stay local"
  );
}
