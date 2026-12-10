//! Per-leaf DAG pushdown under a join, with a distinct index per leaf.

use anydb_base::{ColId, IndexId, ScopeId, SqlType, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  Error, ExprTy, IndexScanNode, JoinNode, PlanId, PlanIr, PlanNode, ScanNode,
  opt::{SplitterCtx, TiKvExec, TiKvPushdownSplitter},
};
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::{JoinKind, SetOpKind};

fn expr(plan: &mut PlanIr, node: ExprNode, sql_type: SqlType) -> Result<ExprId, Error> {
  plan.push_expr(
    node,
    ExprTy {
      sql_type,
      nullable: true,
    },
  )
}

/// Builds one covering index leaf with a `key >= bound` filter.
fn index_leaf(
  plan: &mut PlanIr,
  table_id: u64,
  index_id: u64,
  scope_id: Option<ScopeId>,
  bound: i64,
) -> Result<PlanId, Error> {
  plan.push_col_ref(ColId::new(1))?;
  let col = expr(plan, ExprNode::Column(0), SqlType::Int8)?;
  let literal = expr(plan, ExprNode::Int8(bound), SqlType::Int8)?;
  let filter = expr(
    plan,
    ExprNode::Binary {
      op: BinaryOp::Ge,
      left: col,
      right: literal,
    },
    SqlType::Bool,
  )?;
  plan.push_node(PlanNode::IndexScan(Box::new(IndexScanNode {
    table_id: TableId::new(table_id),
    index_id: IndexId::new(index_id),
    schema_sig: 1,
    scope_id,
    col_li: 0..1,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    index_only: true,
    filter: Some(filter),
    tier_policy: TierPolicy::HOT_ONLY,
  })))
}

#[test]
fn each_join_leaf_keeps_its_own_index_and_scope() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let left = index_leaf(&mut plan, 1, 11, Some(ScopeId::new(5)), 10)?;
  let right = index_leaf(&mut plan, 2, 22, None, 20)?;
  let root = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left,
    right,
    on: None,
  }))?;
  plan.root = root;

  let splitter = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default());
  let leaf_li = splitter.split_per_leaf(root)?;
  assert_eq!(leaf_li.len(), 2);

  assert_eq!(leaf_li[0].scan_plan_id, Some(left));
  assert_eq!(leaf_li[0].table_id, Some(TableId::new(1)));
  assert_eq!(leaf_li[0].plan.scope_id, Some(ScopeId::new(5)));
  match leaf_li[0].plan.exec_li.first() {
    Some(TiKvExec::IndexScan {
      index_id, scope_id, ..
    }) => {
      assert_eq!(*index_id, IndexId::new(11));
      assert_eq!(*scope_id, Some(ScopeId::new(5)));
    }
    other => panic!("left leaf must scan its own index, got {other:?}"),
  }
  assert!(!leaf_li[0].plan.has_join);

  assert_eq!(leaf_li[1].scan_plan_id, Some(right));
  assert_eq!(leaf_li[1].table_id, Some(TableId::new(2)));
  assert!(leaf_li[1].plan.scope_id.is_none());
  match leaf_li[1].plan.exec_li.first() {
    Some(TiKvExec::IndexScan { index_id, .. }) => assert_eq!(*index_id, IndexId::new(22)),
    other => panic!("right leaf must scan its own index, got {other:?}"),
  }
  Ok(())
}

#[test]
fn operators_above_the_join_do_not_hide_its_leaves() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let left = index_leaf(&mut plan, 1, 11, None, 10)?;
  let right = index_leaf(&mut plan, 2, 22, None, 20)?;
  let join = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left,
    right,
    on: None,
  }))?;
  let limit = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8)?;
  let root = plan.push_node(PlanNode::Limit {
    input: join,
    limit: Some(limit),
    offset: None,
  })?;
  plan.root = root;

  let leaf_li = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split_per_leaf(root)?;
  assert_eq!(leaf_li.len(), 2, "the join must be reached through Limit");
  assert_eq!(leaf_li[0].scan_plan_id, Some(left));
  assert_eq!(leaf_li[1].scan_plan_id, Some(right));
  Ok(())
}

#[test]
fn each_leaf_resolves_its_own_context() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let left = index_leaf(&mut plan, 1, 11, None, 10)?;
  let right = index_leaf(&mut plan, 2, 22, None, 20)?;
  let root = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left,
    right,
    on: None,
  }))?;
  plan.root = root;

  let base = SplitterCtx::default();
  let leaf_li = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), base.clone())
    .split_per_leaf_with(root, |leaf| SplitterCtx {
      cop_cache: leaf == right,
      ..base.clone()
    })?;
  assert_eq!(leaf_li.len(), 2);
  for leaf in &leaf_li {
    let expected = leaf.scan_plan_id == Some(right);
    assert_eq!(
      leaf.plan.read.is_cop_cache(),
      expected,
      "leaf {:?} must use its own read strategy",
      leaf.scan_plan_id
    );
  }
  Ok(())
}

#[test]
fn a_partitioned_union_splits_into_one_leaf_per_branch() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let left = index_leaf(&mut plan, 3, 11, None, 10)?;
  let right = index_leaf(&mut plan, 3, 22, None, 20)?;
  let root = plan.push_node(PlanNode::SetOp {
    op: SetOpKind::Union,
    all: true,
    left,
    right,
  })?;
  plan.root = root;

  let leaf_li = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split_per_leaf(root)?;
  assert_eq!(leaf_li.len(), 2, "each UNION branch is its own DAG leaf");
  assert_eq!(leaf_li[0].scan_plan_id, Some(left));
  assert_eq!(leaf_li[1].scan_plan_id, Some(right));
  assert_eq!(leaf_li[0].table_id, Some(TableId::new(3)));
  assert_eq!(leaf_li[1].table_id, Some(TableId::new(3)));
  Ok(())
}

#[test]
fn a_plan_without_a_join_is_one_leaf() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(3),
    schema_sig: 1,
    scope_id: None,
    col_li: 0..0,
    key_slot: None,
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
  })))?;
  plan.root = scan;

  let single =
    TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default()).split(scan)?;
  let leaf_li = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split_per_leaf(scan)?;
  assert_eq!(leaf_li.len(), 1);
  assert_eq!(leaf_li[0].scan_plan_id, single.scan_plan_id);
  assert_eq!(leaf_li[0].table_id, single.scan_table_id);
  assert_eq!(leaf_li[0].plan.exec_li, single.exec_li);
  Ok(())
}
