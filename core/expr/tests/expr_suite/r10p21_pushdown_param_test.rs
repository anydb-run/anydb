//! Bound parameter-slot literals and `rtrim` pushdown classification.

use anydb_base::SqlType;
use anydb_expr::{
  CollationHint, ColumnHint, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, ParamValue,
  TiKvPushdownPolicy, is_tikv_pushable,
};

use crate::support::call_len;

type SlotHint<'a> = (
  &'a [ColumnHint],
  &'a [ColumnHint],
  &'a [Option<ParamValue<'a>>],
);

fn policy_of(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: ExprId,
  (col_li, param_li, value_li): SlotHint<'_>,
  policy: EvalPolicy,
) -> TiKvPushdownPolicy {
  let ir = ExprIr::new(node_li, arg_li);
  let hint = anydb_expr::SchemaHint::with_param_value(col_li, param_li, value_li);
  is_tikv_pushable(&ir, root, &hint, policy)
}

#[test]
fn regexp_replace_param_text_literals_match_direct_nodes() {
  let col_li = [ColumnHint::new(SqlType::Text)];
  let param_li = [
    ColumnHint::new(SqlType::Text),
    ColumnHint::new(SqlType::Text),
    ColumnHint::new(SqlType::Text),
  ];
  let pattern = r"^https?://(?:www\.)?([^/]+)/.*$";
  let replacement = r"\1";
  let value_li = [
    None,
    Some(ParamValue::Text(pattern)),
    Some(ParamValue::Text(replacement)),
  ];
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Param(1),
    ExprNode::Param(2),
    call_len(FuncId::RegexpReplace, 3),
  ];
  let arg_li = [ExprId(0), ExprId(1), ExprId(2)];
  assert_eq!(
    policy_of(
      &node_li,
      &arg_li,
      ExprId(3),
      (&col_li, &param_li, &value_li),
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::ExactPushable
  );

  // A runtime parameter has no bound value and must stay local.
  let runtime_value_li = [None, None, None];
  assert_eq!(
    policy_of(
      &node_li,
      &arg_li,
      ExprId(3),
      (&col_li, &param_li, &runtime_value_li),
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::LocalOnly
  );

  // A value whose family disagrees with its declared type is rejected.
  let wrong_hint = [
    ColumnHint::new(SqlType::Text),
    ColumnHint::new(SqlType::Int4),
    ColumnHint::new(SqlType::Text),
  ];
  assert_eq!(
    policy_of(
      &node_li,
      &arg_li,
      ExprId(3),
      (&col_li, &wrong_hint, &value_li),
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::LocalOnly
  );

  // Oracle folds an empty text literal into NULL.
  let empty_value_li = [
    None,
    Some(ParamValue::Text("")),
    Some(ParamValue::Text(replacement)),
  ];
  assert_eq!(
    policy_of(
      &node_li,
      &arg_li,
      ExprId(3),
      (&col_li, &param_li, &empty_value_li),
      EvalPolicy::ORACLE
    ),
    TiKvPushdownPolicy::LocalOnly
  );

  // A locale collation on the parameter hint still blocks the pushdown.
  let locale_hint = ColumnHint {
    collation: CollationHint::Locale,
    ..ColumnHint::new(SqlType::Text)
  };
  let locale_param_li = [locale_hint, locale_hint, locale_hint];
  assert_eq!(
    policy_of(
      &node_li,
      &arg_li,
      ExprId(3),
      (&col_li, &locale_param_li, &value_li),
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::LocalOnly
  );
}

#[test]
fn substring_param_integer_slots_are_exact_and_reject_mismatches() {
  let col_li = [ColumnHint::new(SqlType::Text)];
  let param_li = [
    ColumnHint::new(SqlType::Unknown),
    ColumnHint::new(SqlType::Int4),
    ColumnHint::new(SqlType::Int4),
  ];
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Param(1),
    ExprNode::Param(2),
    call_len(FuncId::Substr, 3),
  ];
  let arg_li = [ExprId(0), ExprId(1), ExprId(2)];
  let value_li = [
    None,
    Some(ParamValue::Int(1)),
    Some(ParamValue::Int(4)),
  ];
  assert_eq!(
    policy_of(
      &node_li,
      &arg_li,
      ExprId(3),
      (&col_li, &param_li, &value_li),
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::ExactPushable
  );

  // Signed/unsigned widths must match the declared family.
  let unsigned_hint = [
    ColumnHint::new(SqlType::Unknown),
    ColumnHint::new(SqlType::Uint4),
    ColumnHint::new(SqlType::Int4),
  ];
  let unsigned_value = [
    None,
    Some(ParamValue::Uint(2)),
    Some(ParamValue::Int(4)),
  ];
  assert_eq!(
    policy_of(
      &node_li,
      &arg_li,
      ExprId(3),
      (&col_li, &unsigned_hint, &unsigned_value),
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::ExactPushable
  );
  assert_eq!(
    policy_of(
      &node_li,
      &arg_li,
      ExprId(3),
      (&col_li, &unsigned_hint, &value_li),
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::LocalOnly
  );

  // Negative starts and lengths stay outside the PostgreSQL/MySQL domain.
  let negative_start = [
    None,
    Some(ParamValue::Int(-1)),
    Some(ParamValue::Int(4)),
  ];
  assert_eq!(
    policy_of(
      &node_li,
      &arg_li,
      ExprId(3),
      (&col_li, &param_li, &negative_start),
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::LocalOnly
  );
  let negative_len = [
    None,
    Some(ParamValue::Int(1)),
    Some(ParamValue::Int(-4)),
  ];
  assert_eq!(
    policy_of(
      &node_li,
      &arg_li,
      ExprId(3),
      (&col_li, &param_li, &negative_len),
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::LocalOnly
  );

  // A text or decimal value cannot stand in for an integer argument.
  let text_hint = [
    ColumnHint::new(SqlType::Unknown),
    ColumnHint::new(SqlType::Text),
    ColumnHint::new(SqlType::Int4),
  ];
  let text_value = [
    None,
    Some(ParamValue::Text("1")),
    Some(ParamValue::Int(4)),
  ];
  assert_eq!(
    policy_of(
      &node_li,
      &arg_li,
      ExprId(3),
      (&col_li, &text_hint, &text_value),
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::LocalOnly
  );
  let numeric_hint = [
    ColumnHint::new(SqlType::Unknown),
    ColumnHint::numeric(2, 0),
    ColumnHint::new(SqlType::Int4),
  ];
  let numeric_value = [
    None,
    Some(ParamValue::Numeric("1")),
    Some(ParamValue::Int(4)),
  ];
  assert_eq!(
    policy_of(
      &node_li,
      &arg_li,
      ExprId(3),
      (&col_li, &numeric_hint, &numeric_value),
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::LocalOnly
  );
}

#[test]
fn rtrim_pushdown_requires_single_c_collated_non_null_text() {
  let text_hint = [ColumnHint::new(SqlType::Text)];
  let node_li = [ExprNode::Column(0), call_len(FuncId::Rtrim, 1)];
  let arg_li = [ExprId(0)];
  assert_eq!(
    policy_of(
      &node_li,
      &arg_li,
      ExprId(1),
      (&text_hint, &[], &[]),
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::ExactPushable
  );

  let bpchar_hint = [ColumnHint::new(SqlType::Bpchar)];
  assert_eq!(
    policy_of(
      &node_li,
      &arg_li,
      ExprId(1),
      (&bpchar_hint, &[], &[]),
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::ExactPushable
  );

  let locale_hint = [ColumnHint {
    collation: CollationHint::Locale,
    ..ColumnHint::new(SqlType::Text)
  }];
  assert_eq!(
    policy_of(
      &node_li,
      &arg_li,
      ExprId(1),
      (&locale_hint, &[], &[]),
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::LocalOnly
  );

  let int_hint = [ColumnHint::new(SqlType::Int4)];
  assert_eq!(
    policy_of(
      &node_li,
      &arg_li,
      ExprId(1),
      (&int_hint, &[], &[]),
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::LocalOnly
  );

  assert_eq!(
    policy_of(
      &node_li,
      &arg_li,
      ExprId(1),
      (&text_hint, &[], &[]),
      EvalPolicy::ORACLE
    ),
    TiKvPushdownPolicy::LocalOnly
  );

  // Two arguments use the character-set form, which TiKV does not implement.
  let two_arg_node = [ExprNode::Column(0), ExprNode::Column(1), call_len(FuncId::Rtrim, 2)];
  let two_arg_hint = [
    ColumnHint::new(SqlType::Text),
    ColumnHint::new(SqlType::Text),
  ];
  assert_eq!(
    policy_of(
      &two_arg_node,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      (&two_arg_hint, &[], &[]),
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::LocalOnly
  );
}
