//! Dialect expression policy: empty string, concatenation, division and overflow.

use anydb_base::{Datum, OwnedDatum, SqlType};
use anydb_expr::{
  BinaryOp, Error, EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, cast_datum, eval_row,
};

/// Oracle semantics: empty string is `NULL` and `||` ignores `NULL`.
const ORACLE_POLICY: EvalPolicy = EvalPolicy {
  empty_str_is_null: true,
  concat_null_propagates: false,
  concat_fn_null_propagates: false,
  div_by_zero_null: false,
  overflow_saturate: false,
};

/// MariaDB semantics: division by zero yields `NULL` and overflow saturates.
const MARIADB_POLICY: EvalPolicy = EvalPolicy {
  empty_str_is_null: false,
  concat_null_propagates: true,
  concat_fn_null_propagates: true,
  div_by_zero_null: true,
  overflow_saturate: true,
};

fn eval_with(node_li: &[ExprNode], root: ExprId, policy: EvalPolicy) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::from_node_li(node_li);
  let ctx = EvalCtx::new(&[], &[]).with_policy(policy);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn concat(left: ExprNode, right: ExprNode) -> Vec<ExprNode> {
  vec![
    left,
    right,
    ExprNode::Binary {
      op: BinaryOp::Concat,
      left: ExprId(0),
      right: ExprId(1),
    },
  ]
}

fn arithmetic(op: BinaryOp, left: ExprNode, right: ExprNode) -> Vec<ExprNode> {
  vec![
    left,
    right,
    ExprNode::Binary {
      op,
      left: ExprId(0),
      right: ExprId(1),
    },
  ]
}

#[test]
fn oracle_empty_string_is_null_and_concat_ignores_null() {
  let empty = eval_with(&[ExprNode::Text("")], ExprId(0), ORACLE_POLICY).unwrap();
  assert!(empty.is_null());

  let joined = concat(ExprNode::Text("a"), ExprNode::Null);
  let value = eval_with(&joined, ExprId(2), ORACLE_POLICY).unwrap();
  assert_eq!(value.as_datum().as_text(), Some("a"));

  let empty_left = concat(ExprNode::Text(""), ExprNode::Text("b"));
  let value = eval_with(&empty_left, ExprId(2), ORACLE_POLICY).unwrap();
  assert_eq!(value.as_datum().as_text(), Some("b"));

  let both_empty = concat(ExprNode::Text(""), ExprNode::Null);
  let value = eval_with(&both_empty, ExprId(2), ORACLE_POLICY).unwrap();
  assert!(value.is_null());
}

#[test]
fn postgres_concat_propagates_null() {
  let joined = concat(ExprNode::Text("a"), ExprNode::Null);
  let value = eval_with(&joined, ExprId(2), EvalPolicy::PG).unwrap();
  assert!(value.is_null());
}

#[test]
fn mariadb_division_by_zero_yields_null_and_saturates_overflow() {
  let div = arithmetic(BinaryOp::Div, ExprNode::Int1(5), ExprNode::Int1(0));
  let value = eval_with(&div, ExprId(2), MARIADB_POLICY).unwrap();
  assert!(value.is_null());

  let add = arithmetic(BinaryOp::Add, ExprNode::Int1(127), ExprNode::Int1(1));
  let value = eval_with(&add, ExprId(2), MARIADB_POLICY).unwrap();
  assert_eq!(value, OwnedDatum::Int1(127));

  let sub = arithmetic(BinaryOp::Sub, ExprNode::Int1(-128), ExprNode::Int1(1));
  let value = eval_with(&sub, ExprId(2), MARIADB_POLICY).unwrap();
  assert_eq!(value, OwnedDatum::Int1(-128));
}

#[test]
fn mariadb_float_modulo_still_reports_missing_operator() {
  // `%` has no floating overload, so the NULL-on-division-by-zero policy must
  // not hide the binder's `42883` diagnostic.
  let modulo = arithmetic(BinaryOp::Mod, ExprNode::Float8(1.0), ExprNode::Float8(0.0));
  assert!(matches!(
    eval_with(&modulo, ExprId(2), MARIADB_POLICY),
    Err(Error::MissingOperator { .. })
  ));
  assert!(matches!(
    eval_with(&modulo, ExprId(2), EvalPolicy::PG),
    Err(Error::MissingOperator { .. })
  ));
}

#[test]
fn cast_datum_normalizes_empty_text_under_oracle_policy() {
  let ctx = EvalCtx::new(&[], &[]).with_policy(ORACLE_POLICY);
  // An empty input is NULL before the cast, so parsing never sees `""`.
  assert!(
    cast_datum(Datum::Text(""), SqlType::Int4, &ctx)
      .expect("empty text stays NULL")
      .is_null()
  );
  assert_eq!(
    cast_datum(Datum::Text("12"), SqlType::Int4, &ctx).expect("non-empty text parses"),
    Datum::Int4(12)
  );
}

#[test]
fn postgres_keeps_strict_division_and_overflow_error() {
  let div = arithmetic(BinaryOp::Div, ExprNode::Int1(5), ExprNode::Int1(0));
  assert!(matches!(
    eval_with(&div, ExprId(2), EvalPolicy::PG),
    Err(Error::DivisionByZero)
  ));

  let add = arithmetic(BinaryOp::Add, ExprNode::Int1(127), ExprNode::Int1(1));
  assert!(matches!(
    eval_with(&add, ExprId(2), EvalPolicy::PG),
    Err(Error::NumericOutOfRange(_))
  ));
}
