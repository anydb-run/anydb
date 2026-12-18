//! Locale-preserving casts and numeric operand widening in pushdown.

use anydb_base::SqlType;
use anydb_expr::{
  BinaryOp, CollationHint, ColumnHint, EvalPolicy, ExprId, ExprIr, ExprNode, PushdownGuard,
  SchemaHint, TiKvPushdownPolicy, is_tikv_pushable,
};

/// Runs the classifier over a node list with no extra argument slice.
fn policy_of(
  node_li: &[ExprNode],
  root: ExprId,
  hint: &SchemaHint<'_>,
  policy: EvalPolicy,
) -> TiKvPushdownPolicy {
  let ir = ExprIr::from_node_li(node_li);
  is_tikv_pushable(&ir, root, hint, policy)
}

#[test]
fn cast_to_text_family_keeps_locale_collation() {
  let locale_hint = [ColumnHint {
    collation: CollationHint::Locale,
    ..ColumnHint::new(SqlType::Text)
  }];
  let hint = SchemaHint::new(&locale_hint, &[]);
  for to in [
    SqlType::Varchar,
    SqlType::Bpchar,
    SqlType::Char,
    SqlType::Name,
  ] {
    let equal = [
      ExprNode::Column(0),
      ExprNode::Cast {
        arg: ExprId(0),
        to,
        type_mod: -1,
      },
      ExprNode::Text("abc"),
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: ExprId(1),
        right: ExprId(2),
      },
    ];
    assert!(
      policy_of(&equal, ExprId(3), &hint, EvalPolicy::PG).is_local(),
      "cast to {to:?} must keep the locale collation for equality"
    );

    let like = [
      ExprNode::Column(0),
      ExprNode::Cast {
        arg: ExprId(0),
        to,
        type_mod: -1,
      },
      ExprNode::Text("a%"),
      ExprNode::Binary {
        op: BinaryOp::Like,
        left: ExprId(1),
        right: ExprId(2),
      },
    ];
    assert!(
      policy_of(&like, ExprId(3), &hint, EvalPolicy::PG).is_local(),
      "cast to {to:?} must keep the locale collation for LIKE"
    );
  }

  // A C-collation source stays pushable through the same cast.
  let byte_hint = [ColumnHint::new(SqlType::Text)];
  let byte_hint = SchemaHint::new(&byte_hint, &[]);
  let equal = [
    ExprNode::Column(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Varchar,
      type_mod: -1,
    },
    ExprNode::Text("abc"),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(1),
      right: ExprId(2),
    },
  ];
  assert!(!policy_of(&equal, ExprId(3), &byte_hint, EvalPolicy::PG).is_local());
}

#[test]
fn numeric_arithmetic_requires_numeric_peer() {
  let col_hint = [
    ColumnHint::numeric(10, 0),
    ColumnHint::new(SqlType::Date),
    ColumnHint::new(SqlType::Int4),
  ];
  let hint = SchemaHint::new(&col_hint, &[]);
  for op in [BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul] {
    let mixed = [
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::Binary {
        op,
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    assert!(
      policy_of(&mixed, ExprId(2), &hint, EvalPolicy::PG).is_local(),
      "{op:?} numeric/date must stay local"
    );

    let integer = [
      ExprNode::Column(0),
      ExprNode::Column(2),
      ExprNode::Binary {
        op,
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    let actual = policy_of(&integer, ExprId(2), &hint, EvalPolicy::PG);
    assert!(
      matches!(
        actual,
        TiKvPushdownPolicy::GuardPushable(guard)
          if guard.contains(PushdownGuard::SAFE_NUMERIC)
      ),
      "{op:?} numeric/int must stay pushable: {actual:?}"
    );
  }

  let text_hint = [ColumnHint::numeric(10, 0), ColumnHint::new(SqlType::Text)];
  let text_mixed = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let text_schema = SchemaHint::new(&text_hint, &[]);
  assert!(policy_of(&text_mixed, ExprId(2), &text_schema, EvalPolicy::PG).is_local());
}

#[test]
fn numeric_div_mod_requires_numeric_peer() {
  let policy = EvalPolicy {
    div_by_zero_null: true,
    ..EvalPolicy::PG
  };
  let col_hint = [
    ColumnHint::numeric(10, 0),
    ColumnHint::new(SqlType::Date),
    ColumnHint::new(SqlType::Int4),
  ];
  let hint = SchemaHint::new(&col_hint, &[]);
  for op in [BinaryOp::Div, BinaryOp::Mod] {
    let mixed = [
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::Binary {
        op,
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    assert!(
      policy_of(&mixed, ExprId(2), &hint, policy).is_local(),
      "{op:?} numeric/date must stay local"
    );

    let integer = [
      ExprNode::Column(0),
      ExprNode::Column(2),
      ExprNode::Binary {
        op,
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    assert!(
      matches!(
        policy_of(&integer, ExprId(2), &hint, policy),
        TiKvPushdownPolicy::GuardPushable(guard)
          if guard.contains(PushdownGuard::SAFE_NUMERIC)
      ),
      "{op:?} numeric/int must stay pushable"
    );
  }
}

#[test]
fn numeric_scale_boundary_stays_pushable() {
  let hint_li = [ColumnHint::numeric(38, 30)];
  let hint = SchemaHint::new(&hint_li, &[]);
  let equal = [
    ExprNode::Column(0),
    ExprNode::Int4(1),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert_eq!(
    policy_of(&equal, ExprId(2), &hint, EvalPolicy::PG),
    TiKvPushdownPolicy::ExactPushable
  );
}

#[test]
fn numeric_scale_over_tikv_limit_stays_local() {
  for (prec, scale) in [(35, 31), (38, 32)] {
    let hint_li = [ColumnHint::numeric(prec, scale)];
    let hint = SchemaHint::new(&hint_li, &[]);
    let equal = [
      ExprNode::Column(0),
      ExprNode::Int4(1),
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    assert!(
      policy_of(&equal, ExprId(2), &hint, EvalPolicy::PG).is_local(),
      "numeric({prec}, {scale}) must stay local"
    );
  }
}

#[test]
fn numeric_product_scale_exceeding_limit_stays_local() {
  let product = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Mul,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let wide_hint = [ColumnHint::numeric(20, 20), ColumnHint::numeric(20, 20)];
  assert!(
    policy_of(
      &product,
      ExprId(2),
      &SchemaHint::new(&wide_hint, &[]),
      EvalPolicy::PG
    )
    .is_local(),
    "numeric(20, 20) * numeric(20, 20) must stay local"
  );

  let bounded_hint = [ColumnHint::numeric(20, 15), ColumnHint::numeric(20, 15)];
  let policy = policy_of(
    &product,
    ExprId(2),
    &SchemaHint::new(&bounded_hint, &[]),
    EvalPolicy::PG,
  );
  assert!(
    matches!(
      policy,
      TiKvPushdownPolicy::GuardPushable(guard)
        if guard.contains(PushdownGuard::SAFE_NUMERIC)
    ),
    "numeric(20, 15) * numeric(20, 15) must stay guarded-pushable: {policy:?}"
  );
}

#[test]
fn case_numeric_scale_merge_keeps_safe_branch() {
  let hint_li = [
    ColumnHint::numeric(20, 10),
    ColumnHint::numeric(20, 12),
    ColumnHint::numeric(38, 32),
  ];
  let hint = SchemaHint::new(&hint_li, &[]);
  let node_li = [
    ExprNode::Bool(true),
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Case {
      when_li: 0..2,
      default: ExprId(2),
    },
    ExprNode::Column(2),
    ExprNode::Case {
      when_li: 0..2,
      default: ExprId(4),
    },
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  let ir = ExprIr::new(&node_li, &arg_li);
  assert!(
    !is_tikv_pushable(&ir, ExprId(3), &hint, EvalPolicy::PG).is_local(),
    "CASE over bounded scales must stay pushable"
  );
  assert!(
    is_tikv_pushable(&ir, ExprId(5), &hint, EvalPolicy::PG).is_local(),
    "CASE with a wide-scale branch must stay local"
  );
}
