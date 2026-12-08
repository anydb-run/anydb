//! `TiKvPushdownPolicy` positive and negative cases.

use anydb_base::SqlType;
use anydb_expr::{
  BinaryOp, CollationHint, ColumnHint, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, PushdownGuard,
  SchemaHint, TiKvPushdownPolicy, is_tikv_pushable,
};

/// Runs the classifier over a node list with no extra argument slice.
fn policy_of(node_li: &[ExprNode], root: ExprId, hint: &SchemaHint<'_>) -> TiKvPushdownPolicy {
  let ir = ExprIr::from_node_li(node_li);
  is_tikv_pushable(&ir, root, hint, EvalPolicy::PG)
}

#[test]
fn integer_comparison_is_exact() {
  let col_hint = [ColumnHint::new(SqlType::Int4)];
  let hint = SchemaHint::new(&col_hint, &[]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(1),
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert_eq!(
    policy_of(&node_li, ExprId(2), &hint),
    TiKvPushdownPolicy::ExactPushable
  );
}

#[test]
fn float_arithmetic_requires_non_nan_guard() {
  let col_hint = [ColumnHint::new(SqlType::Float8)];
  let hint = SchemaHint::new(&col_hint, &[]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Float8(1.0),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert!(matches!(
    policy_of(&node_li, ExprId(2), &hint),
    TiKvPushdownPolicy::GuardPushable(guard)
      if guard.contains(PushdownGuard::NON_NAN_FLOAT)
        && guard.contains(PushdownGuard::SAFE_FLOAT_ARITH)
  ));

  let div = [
    ExprNode::Column(0),
    ExprNode::Float8(2.0),
    ExprNode::Binary {
      op: BinaryOp::Div,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert!(matches!(
    policy_of(&div, ExprId(2), &hint),
    TiKvPushdownPolicy::GuardPushable(guard)
      if guard.contains(PushdownGuard::SAFE_FLOAT_DIV)
        && guard.contains(PushdownGuard::SAFE_FLOAT_ARITH)
  ));
}

#[test]
fn float_comparison_requires_non_nan_guard() {
  let col_hint = [ColumnHint::new(SqlType::Float4)];
  let hint = SchemaHint::new(&col_hint, &[]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Float4(0.0),
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert!(matches!(
    policy_of(&node_li, ExprId(2), &hint),
    TiKvPushdownPolicy::GuardPushable(guard)
      if guard.contains(PushdownGuard::NON_NAN_FLOAT)
  ));
}

#[test]
fn literal_nan_is_local_only() {
  let col_hint = [ColumnHint::new(SqlType::Float8)];
  let hint = SchemaHint::new(&col_hint, &[]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Float8(f64::NAN),
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert!(policy_of(&node_li, ExprId(2), &hint).is_local());
}

#[test]
fn integer_arithmetic_requires_guard() {
  let col_hint = [
    ColumnHint::new(SqlType::Int4),
    ColumnHint::new(SqlType::Int4),
  ];
  let hint = SchemaHint::new(&col_hint, &[]);
  let add = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert!(matches!(
    policy_of(&add, ExprId(2), &hint),
    TiKvPushdownPolicy::GuardPushable(guard)
      if guard.contains(PushdownGuard::SAFE_INTEGER_ARITH)
  ));

  let div = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Div,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert!(matches!(
    policy_of(&div, ExprId(2), &hint),
    TiKvPushdownPolicy::GuardPushable(guard)
      if guard.contains(PushdownGuard::SAFE_INTEGER_DIV)
        && guard.contains(PushdownGuard::SAFE_INTEGER_ARITH)
  ));
}

#[test]
fn unbounded_numeric_is_local_only() {
  let unbounded_hint = [ColumnHint::new(SqlType::Numeric)];
  let unbounded = SchemaHint::new(&unbounded_hint, &[]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(1),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert!(policy_of(&node_li, ExprId(2), &unbounded).is_local());

  let bounded_hint = [ColumnHint::numeric(38, 0)];
  let bounded = SchemaHint::new(&bounded_hint, &[]);
  assert_eq!(
    policy_of(&node_li, ExprId(2), &bounded),
    TiKvPushdownPolicy::ExactPushable
  );

  let wide_hint = [ColumnHint::numeric(39, 0)];
  let too_wide = SchemaHint::new(&wide_hint, &[]);
  assert!(policy_of(&node_li, ExprId(2), &too_wide).is_local());
}

#[test]
fn vector_function_classification() {
  let col_hint = [
    ColumnHint::new(SqlType::Vector),
    ColumnHint::new(SqlType::Vector),
  ];
  let hint = SchemaHint::new(&col_hint, &[]);
  for id in [
    FuncId::VecL1Distance,
    FuncId::VecL2Distance,
    FuncId::VecNegativeInnerProduct,
  ] {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::FuncCall { id, arg_li: 0..2 },
    ];
    let arg_li = [ExprId(0), ExprId(1)];
    let ir = ExprIr::new(&node_li, &arg_li);
    assert!(
      matches!(
        is_tikv_pushable(&ir, ExprId(2), &hint, EvalPolicy::PG),
        TiKvPushdownPolicy::GuardPushable(guard)
          if guard.contains(PushdownGuard::SAFE_FLOAT_ARITH)
      ),
      "{} must require a finite-result guard",
      id.sql_name()
    );
  }

  let cosine = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::FuncCall {
      id: FuncId::VecCosineDistance,
      arg_li: 0..2,
    },
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  let ir = ExprIr::new(&cosine, &arg_li);
  assert!(matches!(
    is_tikv_pushable(&ir, ExprId(2), &hint, EvalPolicy::PG),
    TiKvPushdownPolicy::GuardPushable(guard)
      if guard.contains(PushdownGuard::NON_ZERO_VECTOR)
        && guard.contains(PushdownGuard::SAFE_FLOAT_ARITH)
  ));

  let norm = [
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::VecL2Norm,
      arg_li: 0..1,
    },
  ];
  let arg_li = [ExprId(0)];
  let ir = ExprIr::new(&norm, &arg_li);
  assert_eq!(
    is_tikv_pushable(&ir, ExprId(1), &hint, EvalPolicy::PG),
    TiKvPushdownPolicy::ExactPushable
  );

  let wrong_hint = [ColumnHint::new(SqlType::Int4)];
  let wrong = SchemaHint::new(&wrong_hint, &[]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(1),
    ExprNode::FuncCall {
      id: FuncId::VecL2Distance,
      arg_li: 0..2,
    },
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  let ir = ExprIr::new(&node_li, &arg_li);
  assert!(is_tikv_pushable(&ir, ExprId(2), &wrong, EvalPolicy::PG).is_local());
}

#[test]
fn regex_and_locale_text_are_local_only() {
  let col_hint = [ColumnHint::new(SqlType::Text)];
  let hint = SchemaHint::new(&col_hint, &[]);
  let regex = [
    ExprNode::Column(0),
    ExprNode::Text("x"),
    ExprNode::Binary {
      op: BinaryOp::RegexMatchInsensitive,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert!(policy_of(&regex, ExprId(2), &hint).is_local());

  let locale_hint = [ColumnHint {
    collation: CollationHint::Locale,
    ..ColumnHint::new(SqlType::Text)
  }];
  let locale = SchemaHint::new(&locale_hint, &[]);
  let compare = [
    ExprNode::Column(0),
    ExprNode::Text("x"),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert!(policy_of(&compare, ExprId(2), &locale).is_local());
}

#[test]
fn cast_follows_the_safety_matrix() {
  let text_hint = [ColumnHint::new(SqlType::Text)];
  let text = SchemaHint::new(&text_hint, &[]);
  let to_int = [
    ExprNode::Column(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Int4,
      type_mod: -1,
    },
  ];
  assert!(policy_of(&to_int, ExprId(1), &text).is_local());

  let int_hint = [ColumnHint::new(SqlType::Int4)];
  let int = SchemaHint::new(&int_hint, &[]);
  let to_big = [
    ExprNode::Column(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Int8,
      type_mod: -1,
    },
  ];
  assert!(matches!(
    policy_of(&to_big, ExprId(1), &int),
    TiKvPushdownPolicy::GuardPushable(guard)
      if guard.contains(PushdownGuard::SAFE_INTEGER_ARITH)
  ));

  let float_hint = [ColumnHint::new(SqlType::Float8)];
  let float = SchemaHint::new(&float_hint, &[]);
  let float_to_int = [
    ExprNode::Column(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Int4,
      type_mod: -1,
    },
  ];
  assert!(policy_of(&float_to_int, ExprId(1), &float).is_local());

  let int_to_float = [
    ExprNode::Column(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Float8,
      type_mod: -1,
    },
  ];
  assert!(matches!(
    policy_of(&int_to_float, ExprId(1), &int),
    TiKvPushdownPolicy::GuardPushable(guard)
      if guard.contains(PushdownGuard::SAFE_FLOAT_ARITH)
  ));
}

#[test]
fn boolean_connector_merges_child_policy() {
  let col_hint = [ColumnHint::new(SqlType::Int4)];
  let hint = SchemaHint::new(&col_hint, &[]);
  let exact_and = [
    ExprNode::Column(0),
    ExprNode::Int4(1),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
    ExprNode::Bool(true),
    ExprNode::And(ExprId(2), ExprId(3)),
  ];
  assert_eq!(
    policy_of(&exact_and, ExprId(4), &hint),
    TiKvPushdownPolicy::ExactPushable
  );

  let text_hint = [ColumnHint::new(SqlType::Text)];
  let text = SchemaHint::new(&text_hint, &[]);
  let local_or = [
    ExprNode::Column(0),
    ExprNode::Text("x"),
    ExprNode::Binary {
      op: BinaryOp::RegexMatchInsensitive,
      left: ExprId(0),
      right: ExprId(1),
    },
    ExprNode::Bool(true),
    ExprNode::Or(ExprId(2), ExprId(3)),
  ];
  assert!(policy_of(&local_or, ExprId(4), &text).is_local());
}

#[test]
fn case_with_float_branch_requires_guard() {
  let col_hint = [ColumnHint::new(SqlType::Float8)];
  let hint = SchemaHint::new(&col_hint, &[]);
  let node_li = [
    ExprNode::Bool(true),
    ExprNode::Column(0),
    ExprNode::Case {
      when_li: 0..2,
      default: ExprId(1),
    },
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  let ir = ExprIr::new(&node_li, &arg_li);
  assert!(matches!(
    is_tikv_pushable(&ir, ExprId(2), &hint, EvalPolicy::PG),
    TiKvPushdownPolicy::GuardPushable(guard)
      if guard.contains(PushdownGuard::NON_NAN_FLOAT)
  ));
}

#[test]
fn case_result_type_ignores_when_condition() {
  let int_hint = [
    ColumnHint::new(SqlType::Bool),
    ColumnHint::new(SqlType::Int4),
  ];
  let int = SchemaHint::new(&int_hint, &[]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Int4(0),
    ExprNode::Case {
      when_li: 0..2,
      default: ExprId(2),
    },
    ExprNode::Int4(1),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(3),
      right: ExprId(4),
    },
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  let ir = ExprIr::new(&node_li, &arg_li);
  assert_eq!(
    is_tikv_pushable(&ir, ExprId(5), &int, EvalPolicy::PG),
    TiKvPushdownPolicy::ExactPushable
  );

  let locale_hint = [
    ColumnHint::new(SqlType::Bool),
    ColumnHint {
      collation: CollationHint::Locale,
      ..ColumnHint::new(SqlType::Text)
    },
  ];
  let locale = SchemaHint::new(&locale_hint, &[]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Text("x"),
    ExprNode::Case {
      when_li: 0..2,
      default: ExprId(2),
    },
    ExprNode::Text("y"),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(3),
      right: ExprId(4),
    },
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  let ir = ExprIr::new(&node_li, &arg_li);
  assert!(is_tikv_pushable(&ir, ExprId(5), &locale, EvalPolicy::PG).is_local());
}

#[test]
fn is_distinct_and_null_if_mirror_equality_guard() {
  let float_hint = [
    ColumnHint::new(SqlType::Float8),
    ColumnHint::new(SqlType::Float8),
  ];
  let float = SchemaHint::new(&float_hint, &[]);
  let is_distinct = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::IsDistinct {
      left: ExprId(0),
      right: ExprId(1),
      negated: false,
    },
  ];
  assert!(matches!(
    policy_of(&is_distinct, ExprId(2), &float),
    TiKvPushdownPolicy::GuardPushable(guard)
      if guard.contains(PushdownGuard::NON_NAN_FLOAT)
  ));
  let null_if = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::NullIf(ExprId(0), ExprId(1)),
  ];
  assert!(matches!(
    policy_of(&null_if, ExprId(2), &float),
    TiKvPushdownPolicy::GuardPushable(guard)
      if guard.contains(PushdownGuard::NON_NAN_FLOAT)
  ));

  let numeric_hint = [
    ColumnHint::new(SqlType::Numeric),
    ColumnHint::new(SqlType::Int4),
  ];
  let numeric = SchemaHint::new(&numeric_hint, &[]);
  assert!(policy_of(&is_distinct, ExprId(2), &numeric).is_local());
  assert!(policy_of(&null_if, ExprId(2), &numeric).is_local());

  let locale_hint = [
    ColumnHint {
      collation: CollationHint::Locale,
      ..ColumnHint::new(SqlType::Text)
    },
    ColumnHint {
      collation: CollationHint::Locale,
      ..ColumnHint::new(SqlType::Text)
    },
  ];
  let locale = SchemaHint::new(&locale_hint, &[]);
  assert!(policy_of(&is_distinct, ExprId(2), &locale).is_local());
  assert!(policy_of(&null_if, ExprId(2), &locale).is_local());

  let int_hint = [
    ColumnHint::new(SqlType::Int4),
    ColumnHint::new(SqlType::Int4),
  ];
  let int = SchemaHint::new(&int_hint, &[]);
  assert_eq!(
    policy_of(&is_distinct, ExprId(2), &int),
    TiKvPushdownPolicy::ExactPushable
  );
  assert_eq!(
    policy_of(&null_if, ExprId(2), &int),
    TiKvPushdownPolicy::ExactPushable
  );
}

#[test]
fn unknown_node_and_slot_are_local_only() {
  let hint = SchemaHint::empty();
  let node_li = [ExprNode::Int4(1)];
  assert!(policy_of(&node_li, ExprId(9), &hint).is_local());

  let missing = [ExprNode::Column(3)];
  assert!(policy_of(&missing, ExprId(0), &hint).is_local());
}

#[test]
fn null_against_non_comparable_type_stays_local() {
  let vector_hint = [ColumnHint::new(SqlType::Vector)];
  let equal = [
    ExprNode::Null,
    ExprNode::Column(0),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert!(policy_of(&equal, ExprId(2), &SchemaHint::new(&vector_hint, &[])).is_local());

  let json_hint = [ColumnHint::new(SqlType::Jsonb)];
  assert!(policy_of(&equal, ExprId(2), &SchemaHint::new(&json_hint, &[])).is_local());

  let nullif = [
    ExprNode::Column(0),
    ExprNode::Null,
    ExprNode::NullIf(ExprId(0), ExprId(1)),
  ];
  assert!(policy_of(&nullif, ExprId(2), &SchemaHint::new(&vector_hint, &[])).is_local());
}

#[test]
fn null_against_locale_text_stays_local() {
  let locale_hint = [ColumnHint {
    collation: CollationHint::Locale,
    ..ColumnHint::new(SqlType::Text)
  }];
  let equal = [
    ExprNode::Null,
    ExprNode::Column(0),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert!(policy_of(&equal, ExprId(2), &SchemaHint::new(&locale_hint, &[])).is_local());
}

#[test]
fn null_against_comparable_type_is_pushable() {
  let real_hint = [ColumnHint::new(SqlType::Float8)];
  let equal = [
    ExprNode::Null,
    ExprNode::Column(0),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert!(!policy_of(&equal, ExprId(2), &SchemaHint::new(&real_hint, &[])).is_local());
}

#[test]
fn vector_case_and_coalesce_stay_local() {
  let vector_hint = [ColumnHint::new(SqlType::Vector)];
  let case = [
    ExprNode::Bool(true),
    ExprNode::Column(0),
    ExprNode::Column(0),
    ExprNode::Case {
      when_li: 0..2,
      default: ExprId(2),
    },
  ];
  let case_arg = [ExprId(0), ExprId(1)];
  let hint = SchemaHint::new(&vector_hint, &[]);
  let ir = ExprIr::new(&case, &case_arg);
  assert!(is_tikv_pushable(&ir, ExprId(3), &hint, EvalPolicy::PG).is_local());

  let coalesce = [
    ExprNode::Column(0),
    ExprNode::Column(0),
    ExprNode::Coalesce(0..2),
  ];
  let coalesce_arg = [ExprId(0), ExprId(1)];
  let hint = SchemaHint::new(&vector_hint, &[]);
  let ir = ExprIr::new(&coalesce, &coalesce_arg);
  assert!(is_tikv_pushable(&ir, ExprId(2), &hint, EvalPolicy::PG).is_local());
}

#[test]
fn case_and_coalesce_require_one_comparison_class() {
  let hint_li = [
    ColumnHint::new(SqlType::Bool),
    ColumnHint::new(SqlType::Int4),
    ColumnHint::new(SqlType::Text),
    ColumnHint::new(SqlType::Date),
    ColumnHint::new(SqlType::Timestamp),
    ColumnHint::new(SqlType::Int8),
    ColumnHint::new(SqlType::Float8),
  ];
  let hint = SchemaHint::new(&hint_li, &[]);
  // (Int4, Text): TiKV has no signature that returns both.
  let case = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Column(2),
    ExprNode::Case {
      when_li: 0..2,
      default: ExprId(2),
    },
  ];
  let case_arg = [ExprId(0), ExprId(1)];
  assert!(
    is_tikv_pushable(
      &ExprIr::new(&case, &case_arg),
      ExprId(3),
      &hint,
      EvalPolicy::PG
    )
    .is_local()
  );
  // (Date, Timestamp) mixes two temporal kinds.
  let coalesce = [
    ExprNode::Column(3),
    ExprNode::Column(4),
    ExprNode::Coalesce(0..2),
  ];
  let coalesce_arg = [ExprId(0), ExprId(1)];
  assert!(
    is_tikv_pushable(
      &ExprIr::new(&coalesce, &coalesce_arg),
      ExprId(2),
      &hint,
      EvalPolicy::PG
    )
    .is_local()
  );
  // An `Int8` branch is not exact in `f64`.
  let wide = [
    ExprNode::Column(5),
    ExprNode::Column(6),
    ExprNode::Coalesce(0..2),
  ];
  assert!(
    is_tikv_pushable(
      &ExprIr::new(&wide, &coalesce_arg),
      ExprId(2),
      &hint,
      EvalPolicy::PG
    )
    .is_local()
  );
  // A narrow integer widens exactly, so the mixed branch keeps its guard.
  let narrow = [
    ExprNode::Column(1),
    ExprNode::Column(6),
    ExprNode::Coalesce(0..2),
  ];
  assert!(matches!(
    is_tikv_pushable(
      &ExprIr::new(&narrow, &coalesce_arg),
      ExprId(2),
      &hint,
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::GuardPushable(guard)
      if guard.contains(PushdownGuard::NON_NAN_FLOAT)
  ));
}

#[test]
fn numeric_division_is_local_without_null_on_zero() {
  let hint_li = [ColumnHint::numeric(10, 0), ColumnHint::numeric(10, 0)];
  let hint = SchemaHint::new(&hint_li, &[]);
  let binary = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Div,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&binary);
  assert!(is_tikv_pushable(&ir, ExprId(2), &hint, EvalPolicy::PG).is_local());

  let modulo = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::FuncCall {
      id: FuncId::Mod,
      arg_li: 0..2,
    },
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  let ir = ExprIr::new(&modulo, &arg_li);
  assert!(is_tikv_pushable(&ir, ExprId(2), &hint, EvalPolicy::PG).is_local());
}

#[test]
fn real_arithmetic_and_narrowing_cast_stay_local() {
  let real_hint = [ColumnHint::new(SqlType::Float4)];
  let hint = SchemaHint::new(&real_hint, &[]);
  // TiKV evaluates both `Real` operands as `f64` and never rounds the result
  // back to `f32`, so `float4` arithmetic disagrees with PostgreSQL.
  for op in [BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul, BinaryOp::Div] {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Float4(1.5),
      ExprNode::Binary {
        op,
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    assert!(policy_of(&node_li, ExprId(2), &hint).is_local(), "{op:?}");
  }

  // The `float4` comparator itself remains exact.
  let compare = [
    ExprNode::Column(0),
    ExprNode::Float4(0.0),
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert!(matches!(
    policy_of(&compare, ExprId(2), &hint),
    TiKvPushdownPolicy::GuardPushable(guard)
      if guard.contains(PushdownGuard::NON_NAN_FLOAT)
  ));

  // Widening `float4` to `float8` is exact; narrowing back is not.
  let widen = [
    ExprNode::Column(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Float8,
      type_mod: -1,
    },
  ];
  assert!(!policy_of(&widen, ExprId(1), &hint).is_local());
  let double_hint = [ColumnHint::new(SqlType::Float8)];
  let double = SchemaHint::new(&double_hint, &[]);
  let narrow = [
    ExprNode::Column(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Float4,
      type_mod: -1,
    },
  ];
  assert!(policy_of(&narrow, ExprId(1), &double).is_local());
}
