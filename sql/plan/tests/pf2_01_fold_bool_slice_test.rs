//! Regression tests for PF2_01: balanced folding in `fold_bool_slice`.

use std::error;

use anydb_expr::{ExprId, ExprNode};
use anydb_plan::{ExprTy, PlanIr, shared::fold_bool_slice};
use anydb_spi_type::SqlType;

type TestResult = Result<(), Box<dyn error::Error>>;

const SAMPLE_SIZES: [usize; 7] = [1, 2, 3, 5, 65, 66, 1024];

fn expected_height(len: usize) -> usize {
  if len <= 1 {
    0
  } else {
    usize::BITS as usize - (len - 1).leading_zeros() as usize
  }
}

fn build_leaves(
  len: usize,
  nullable_at: Option<usize>,
) -> Result<(PlanIr, Vec<ExprId>), Box<dyn error::Error>> {
  let mut plan = PlanIr::new();
  let mut leaves = Vec::with_capacity(len);
  for idx in 0..len {
    let slot = u32::try_from(idx)?;
    let ty = ExprTy {
      sql_type: SqlType::Bool,
      nullable: nullable_at == Some(idx),
    };
    leaves.push(plan.push_expr(ExprNode::Column(slot), ty)?);
  }
  Ok((plan, leaves))
}

fn inspect_tree(
  plan: &PlanIr,
  root: ExprId,
  is_or: bool,
) -> Result<(usize, usize, Vec<u32>), Box<dyn error::Error>> {
  let mut max_height = 0_usize;
  let mut internal_cnt = 0_usize;
  let mut leaf_order = Vec::new();
  let mut stack = vec![(root, 0_usize)];
  while let Some((id, depth)) = stack.pop() {
    let node = plan.expr_ir().node(id).ok_or("missing expression node")?;
    let ty = plan.expr_ty(id);
    assert_eq!(ty.sql_type, SqlType::Bool);
    match node {
      ExprNode::Or(left, right) if is_or => {
        let expected_nullable = plan.expr_ty(*left).nullable || plan.expr_ty(*right).nullable;
        assert_eq!(ty.nullable, expected_nullable);
        internal_cnt += 1;
        stack.push((*right, depth + 1));
        stack.push((*left, depth + 1));
      }
      ExprNode::And(left, right) if !is_or => {
        let expected_nullable = plan.expr_ty(*left).nullable || plan.expr_ty(*right).nullable;
        assert_eq!(ty.nullable, expected_nullable);
        internal_cnt += 1;
        stack.push((*right, depth + 1));
        stack.push((*left, depth + 1));
      }
      ExprNode::Column(col) => {
        max_height = max_height.max(depth);
        leaf_order.push(*col);
      }
      other => return Err(format!("unexpected expression node: {other:?}").into()),
    }
  }
  Ok((max_height, internal_cnt, leaf_order))
}

fn check_case(len: usize, is_or: bool, nullable_at: Option<usize>) -> TestResult {
  let (mut plan, leaves) = build_leaves(len, nullable_at)?;
  let root = fold_bool_slice(&mut plan, &leaves, is_or, !is_or)?;
  if len == 1 {
    assert_eq!(root, leaves[0]);
  }
  let (max_height, internal_cnt, leaf_order) = inspect_tree(&plan, root, is_or)?;
  let want_height = expected_height(len);
  assert_eq!(max_height, want_height, "len={len} is_or={is_or}");
  if len == 1024 {
    assert_eq!(max_height, 10);
  }
  assert_eq!(internal_cnt, len - 1, "len={len} is_or={is_or}");
  assert_eq!(
    plan.expr_node_li.len(),
    2 * len - 1,
    "len={len} is_or={is_or}"
  );
  let expected_order: Vec<u32> = (0..u32::try_from(len)?).collect();
  assert_eq!(leaf_order, expected_order, "len={len} is_or={is_or}");
  assert_eq!(
    plan.expr_ty(root).nullable,
    nullable_at.is_some(),
    "len={len} is_or={is_or} nullable_at={nullable_at:?}"
  );
  Ok(())
}

#[test]
fn fold_bool_slice_empty_emits_non_null_const() -> TestResult {
  for (is_or, empty_value) in [(false, false), (false, true), (true, false), (true, true)] {
    let mut plan = PlanIr::new();
    let root = fold_bool_slice(&mut plan, &[], is_or, empty_value)?;
    assert_eq!(plan.expr_node_li.len(), 1);
    assert_eq!(
      plan.expr_ir().node(root),
      Some(&ExprNode::Bool(empty_value))
    );
    assert_eq!(
      plan.expr_ty(root),
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: false,
      }
    );
  }
  Ok(())
}

#[test]
fn fold_bool_slice_balanced_height_order_and_nullability() -> TestResult {
  for len in SAMPLE_SIZES {
    for is_or in [false, true] {
      check_case(len, is_or, None)?;
      check_case(len, is_or, Some(0))?;
      check_case(len, is_or, Some(len - 1))?;
      if len >= 3 {
        check_case(len, is_or, Some(len / 2))?;
      }
    }
  }
  Ok(())
}
