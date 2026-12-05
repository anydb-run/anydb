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
      ExprNode::Cast { arg: ExprId(0), to },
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
      ExprNode::Cast { arg: ExprId(0), to },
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
    ColumnHint::numeric(10),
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

  let text_hint = [ColumnHint::numeric(10), ColumnHint::new(SqlType::Text)];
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
    ColumnHint::numeric(10),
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
