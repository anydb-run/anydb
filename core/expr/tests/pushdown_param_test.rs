//! Bound-parameter pushdown: values known at plan time become constants.

use anydb_base::SqlType;
use anydb_expr::{
  BinaryOp, ColumnHint, EvalPolicy, ExprId, ExprIr, ExprNode, ParamValue, SchemaHint,
  TiKvPushdownPolicy, is_tikv_pushable,
};

/// Runs the classifier over one parameter node.
fn policy_of(
  node_li: &[ExprNode],
  root: ExprId,
  param_li: &[ColumnHint],
  value_li: &[Option<ParamValue<'_>>],
  policy: EvalPolicy,
) -> TiKvPushdownPolicy {
  let ir = ExprIr::from_node_li(node_li);
  let hint = SchemaHint::with_param_value(&[], param_li, value_li);
  is_tikv_pushable(&ir, root, &hint, policy)
}

#[test]
fn bound_text_and_bytea_parameter_is_a_constant() {
  let text_hint = [ColumnHint::new(SqlType::Text)];
  let text_value = [Some(ParamValue::Text("click"))];
  assert_eq!(
    policy_of(
      &[ExprNode::Param(0)],
      ExprId(0),
      &text_hint,
      &text_value,
      EvalPolicy::PG,
    ),
    TiKvPushdownPolicy::ExactPushable
  );

  let bytea_hint = [ColumnHint::new(SqlType::Bytea)];
  let bytea_value = [Some(ParamValue::Bytea(&[0, 1, 255]))];
  assert_eq!(
    policy_of(
      &[ExprNode::Param(0)],
      ExprId(0),
      &bytea_hint,
      &bytea_value,
      EvalPolicy::PG,
    ),
    TiKvPushdownPolicy::ExactPushable
  );
}

#[test]
fn runtime_parameter_without_a_value_stays_local() {
  let text_hint = [ColumnHint::new(SqlType::Text)];
  assert_eq!(
    policy_of(
      &[ExprNode::Param(0)],
      ExprId(0),
      &text_hint,
      &[None],
      EvalPolicy::PG,
    ),
    TiKvPushdownPolicy::LocalOnly
  );
}

#[test]
fn value_family_must_match_the_declared_type() {
  let bytea_hint = [ColumnHint::new(SqlType::Bytea)];
  let text_value = [Some(ParamValue::Text("1"))];
  assert_eq!(
    policy_of(
      &[ExprNode::Param(0)],
      ExprId(0),
      &bytea_hint,
      &text_value,
      EvalPolicy::PG,
    ),
    TiKvPushdownPolicy::LocalOnly
  );
}

#[test]
fn bounded_decimal_literal_is_pushable_but_unbounded_is_local() {
  let bounded = [ColumnHint::numeric(20, 4)];
  let value = [Some(ParamValue::Numeric("123.4500"))];
  assert_eq!(
    policy_of(
      &[ExprNode::Param(0)],
      ExprId(0),
      &bounded,
      &value,
      EvalPolicy::PG,
    ),
    TiKvPushdownPolicy::ExactPushable
  );

  let unbounded = [ColumnHint::new(SqlType::Numeric)];
  assert_eq!(
    policy_of(
      &[ExprNode::Param(0)],
      ExprId(0),
      &unbounded,
      &value,
      EvalPolicy::PG,
    ),
    TiKvPushdownPolicy::LocalOnly
  );
}

#[test]
fn empty_text_parameter_is_local_under_oracle_semantics() {
  let text_hint = [ColumnHint::new(SqlType::Text)];
  let empty = [Some(ParamValue::Text(""))];
  assert_eq!(
    policy_of(
      &[ExprNode::Param(0)],
      ExprId(0),
      &text_hint,
      &empty,
      EvalPolicy::ORACLE,
    ),
    TiKvPushdownPolicy::LocalOnly
  );
}

#[test]
fn bound_like_pattern_with_a_tail_escape_stays_local() {
  let col_hint = [ColumnHint::new(SqlType::Text)];
  let param_hint = [ColumnHint::new(SqlType::Text)];
  let value_li = [None, Some(ParamValue::Text("abc\\"))];
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Param(1),
    ExprNode::Binary {
      op: BinaryOp::Like,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let hint = SchemaHint::with_param_value(&col_hint, &param_hint, &value_li);
  assert!(
    is_tikv_pushable(&ir, ExprId(2), &hint, EvalPolicy::PG).is_local(),
    "a dangling LIKE escape changes the match set"
  );
}
