//! TiKV 9 alignment regressions: numeric special values, shift widths, Oracle
//! empty strings, text formatting and the pushdown safety matrix.

use anydb_base::{Datum, OwnedDatum, SqlDecimal, SqlType};
use anydb_expr::{
  BinaryOp, ColumnHint, Error, EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId,
  PushdownGuard, SchemaHint, TiKvPushdownPolicy, UnaryOp, eval_row, is_tikv_pushable,
};

fn binary(op: BinaryOp, left: ExprId, right: ExprId) -> ExprNode {
  ExprNode::Binary { op, left, right }
}

fn unary(op: UnaryOp, arg: ExprId) -> ExprNode {
  ExprNode::Unary { op, arg }
}

fn call(id: FuncId, arg_len: u32) -> ExprNode {
  ExprNode::FuncCall {
    id,
    arg_li: 0..arg_len,
  }
}

fn eval_cols(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: ExprId,
  col_li: &[Datum<'_>],
  policy: EvalPolicy,
) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(col_li, &[]).with_policy(policy);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn numeric_pair(left: SqlDecimal, right: SqlDecimal, op: BinaryOp) -> Result<OwnedDatum, Error> {
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    binary(op, ExprId(0), ExprId(1)),
  ];
  let col_li = [Datum::Numeric(&left), Datum::Numeric(&right)];
  eval_cols(&node_li, &[], ExprId(2), &col_li, EvalPolicy::PG)
}

fn is_numeric(datum: &OwnedDatum, expected: &SqlDecimal) -> bool {
  matches!(datum.as_datum(), Datum::Numeric(value) if value == expected)
}

#[test]
fn numeric_infinity_arithmetic_follows_postgres() -> Result<(), Error> {
  use SqlDecimal::{Infinity, NaN, NegInfinity};
  assert!(is_numeric(
    &numeric_pair(Infinity, NegInfinity, BinaryOp::Add)?,
    &NaN
  ));
  assert!(is_numeric(
    &numeric_pair(SqlDecimal::from(1_i32), Infinity, BinaryOp::Sub)?,
    &NegInfinity
  ));
  assert!(is_numeric(
    &numeric_pair(Infinity, SqlDecimal::from(-5_i32), BinaryOp::Mul)?,
    &NegInfinity
  ));
  assert!(is_numeric(
    &numeric_pair(Infinity, SqlDecimal::from(-2_i32), BinaryOp::Div)?,
    &NegInfinity
  ));
  assert!(matches!(
    numeric_pair(Infinity, SqlDecimal::from(0_i32), BinaryOp::Div),
    Err(Error::DivisionByZero)
  ));
  assert!(is_numeric(
    &numeric_pair(Infinity, SqlDecimal::from(5_i32), BinaryOp::Mod)?,
    &NaN
  ));
  assert!(is_numeric(
    &numeric_pair(SqlDecimal::from(5_i32), Infinity, BinaryOp::Mod)?,
    &SqlDecimal::from(5_i32)
  ));
  assert!(is_numeric(
    &numeric_pair(Infinity, Infinity, BinaryOp::Div)?,
    &NaN
  ));
  assert!(is_numeric(
    &numeric_pair(SqlDecimal::from(5_i32), Infinity, BinaryOp::Div)?,
    &SqlDecimal::from(0_i32)
  ));
  Ok(())
}

#[test]
fn shifts_keep_the_operand_width() -> Result<(), Error> {
  let shift = |left: ExprNode, right: ExprNode, op: BinaryOp| {
    let node_li = [left, right, binary(op, ExprId(0), ExprId(1))];
    let ir = ExprIr::from_node_li(&node_li);
    let ctx = EvalCtx::new(&[], &[]);
    eval_row(&ir, ExprId(2), &ctx).map(Datum::into_owned)
  };
  assert_eq!(
    shift(ExprNode::Int4(1), ExprNode::Int4(31), BinaryOp::Shl)?.as_datum(),
    Datum::Int4(i32::MIN)
  );
  assert_eq!(
    shift(ExprNode::Int1(-128), ExprNode::Int4(1), BinaryOp::Shl)?.as_datum(),
    Datum::Int1(0)
  );
  assert_eq!(
    shift(ExprNode::Int4(-8), ExprNode::Int4(100), BinaryOp::Shr)?.as_datum(),
    Datum::Int4(-1)
  );
  // A negative count reverses the direction, as in PostgreSQL.
  assert_eq!(
    shift(ExprNode::Int4(1), ExprNode::Int4(-1), BinaryOp::Shl)?.as_datum(),
    Datum::Int4(0)
  );
  assert_eq!(
    shift(ExprNode::Uint1(0x80), ExprNode::Int4(1), BinaryOp::Shl)?.as_datum(),
    Datum::Uint1(0)
  );
  Ok(())
}

#[test]
fn oracle_empty_string_is_null_everywhere() -> Result<(), Error> {
  let empty = [Datum::Text("")];
  let is_null = [ExprNode::Column(0), unary(UnaryOp::IsNull, ExprId(0))];
  assert_eq!(
    eval_cols(&is_null, &[], ExprId(1), &empty, EvalPolicy::ORACLE)?.as_datum(),
    Datum::Bool(true)
  );

  let coalesce = [
    ExprNode::Column(0),
    ExprNode::Text("x"),
    ExprNode::Coalesce(0..2),
  ];
  assert_eq!(
    eval_cols(
      &coalesce,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &empty,
      EvalPolicy::ORACLE
    )?
    .as_datum(),
    Datum::Text("x")
  );

  let length = [ExprNode::Column(0), call(FuncId::Length, 1)];
  assert_eq!(
    eval_cols(&length, &[ExprId(0)], ExprId(1), &empty, EvalPolicy::ORACLE)?.as_datum(),
    Datum::Null
  );

  let distinct = [
    ExprNode::Column(0),
    ExprNode::Text(""),
    ExprNode::IsDistinct {
      left: ExprId(0),
      right: ExprId(1),
      negated: false,
    },
  ];
  assert_eq!(
    eval_cols(&distinct, &[], ExprId(2), &empty, EvalPolicy::ORACLE)?.as_datum(),
    Datum::Bool(false)
  );
  Ok(())
}

#[test]
fn regexp_and_format_keep_literal_dollars_and_nulls() -> Result<(), Error> {
  let replace = [
    ExprNode::Text("a"),
    ExprNode::Text("(a)"),
    ExprNode::Text("$100"),
    call(FuncId::RegexpReplace, 3),
  ];
  assert_eq!(
    eval_cols(
      &replace,
      &[ExprId(0), ExprId(1), ExprId(2)],
      ExprId(3),
      &[],
      EvalPolicy::PG
    )?
    .as_datum(),
    Datum::Text("$100")
  );

  let back_ref = [
    ExprNode::Text("a"),
    ExprNode::Text("(a)"),
    ExprNode::Text(r"\10"),
    call(FuncId::RegexpReplace, 3),
  ];
  assert_eq!(
    eval_cols(
      &back_ref,
      &[ExprId(0), ExprId(1), ExprId(2)],
      ExprId(3),
      &[],
      EvalPolicy::PG
    )?
    .as_datum(),
    Datum::Text("a0")
  );

  let null_format = [ExprNode::Null, call(FuncId::Format, 1)];
  assert_eq!(
    eval_cols(&null_format, &[ExprId(0)], ExprId(1), &[], EvalPolicy::PG)?.as_datum(),
    Datum::Null
  );

  let null_literal = [
    ExprNode::Text("%L"),
    ExprNode::Null,
    call(FuncId::Format, 2),
  ];
  assert_eq!(
    eval_cols(
      &null_literal,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[],
      EvalPolicy::PG
    )?
    .as_datum(),
    Datum::Text("NULL")
  );

  let null_ident = [
    ExprNode::Text("%I"),
    ExprNode::Null,
    call(FuncId::Format, 2),
  ];
  assert!(matches!(
    eval_cols(
      &null_ident,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[],
      EvalPolicy::PG
    ),
    Err(Error::InvalidArgument(_))
  ));

  let unknown = [
    ExprNode::Text("%z"),
    ExprNode::Int4(1),
    call(FuncId::Format, 2),
  ];
  assert!(matches!(
    eval_cols(
      &unknown,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[],
      EvalPolicy::PG
    ),
    Err(Error::InvalidArgument(_))
  ));
  Ok(())
}

#[test]
fn sign_and_two_argument_log() -> Result<(), Error> {
  let zero = [ExprNode::Float8(0.0), call(FuncId::Sign, 1)];
  assert_eq!(
    eval_cols(&zero, &[ExprId(0)], ExprId(1), &[], EvalPolicy::PG)?.as_datum(),
    Datum::Float8(0.0)
  );
  let negative_zero = [ExprNode::Float8(-0.0), call(FuncId::Sign, 1)];
  assert_eq!(
    eval_cols(&negative_zero, &[ExprId(0)], ExprId(1), &[], EvalPolicy::PG)?.as_datum(),
    Datum::Float8(0.0)
  );
  let log = [ExprNode::Int4(2), ExprNode::Int4(8), call(FuncId::Log, 2)];
  assert_eq!(
    eval_cols(
      &log,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[],
      EvalPolicy::PG
    )?
    .as_datum(),
    Datum::Float8(3.0)
  );
  Ok(())
}

#[test]
fn constant_folding_matches_runtime_widths() {
  let narrow = [
    ExprNode::Int4(i32::MAX),
    ExprNode::Int4(1),
    binary(BinaryOp::Add, ExprId(0), ExprId(1)),
  ];
  assert_eq!(ExprIr::from_node_li(&narrow).fold_i64(ExprId(2)), None);

  let complement = [ExprNode::Uint1(0), unary(UnaryOp::BitNot, ExprId(0))];
  assert_eq!(
    ExprIr::from_node_li(&complement).fold_i64(ExprId(1)),
    Some(255)
  );

  let mut node_li = vec![ExprNode::Int1(1)];
  for index in 0..200 {
    node_li.push(unary(UnaryOp::Neg, ExprId(index)));
  }
  assert_eq!(ExprIr::from_node_li(&node_li).fold_i64(ExprId(200)), None);
}

#[test]
fn pushdown_matrix_rejects_tikv_incompatible_shapes() {
  let pushable = |node_li: &[ExprNode], root: ExprId, col_li: &[ColumnHint]| {
    is_tikv_pushable(
      &ExprIr::from_node_li(node_li),
      root,
      &SchemaHint::new(col_li, &[]),
      EvalPolicy::PG,
    )
  };
  let float_hint = [ColumnHint::new(SqlType::Float8)];
  let float_is_null = [ExprNode::Column(0), unary(UnaryOp::IsNull, ExprId(0))];
  assert!(matches!(
    pushable(&float_is_null, ExprId(1), &float_hint),
    TiKvPushdownPolicy::GuardPushable(guard) if guard.contains(PushdownGuard::NON_NAN_FLOAT)
  ));

  let int128_hint = [ColumnHint::new(SqlType::Int128)];
  let int128_col = [ExprNode::Column(0)];
  assert!(pushable(&int128_col, ExprId(0), &int128_hint).is_local());

  let time_hint = [
    ColumnHint::new(SqlType::Time),
    ColumnHint::new(SqlType::Date),
  ];
  let cross = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    binary(BinaryOp::Eq, ExprId(0), ExprId(1)),
  ];
  assert!(pushable(&cross, ExprId(2), &time_hint).is_local());

  let int_hint = [
    ColumnHint::new(SqlType::Int4),
    ColumnHint::new(SqlType::Int4),
  ];
  let signed_and = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    binary(BinaryOp::BitAnd, ExprId(0), ExprId(1)),
  ];
  assert!(pushable(&signed_and, ExprId(2), &int_hint).is_local());

  let real_hint = [
    ColumnHint::new(SqlType::Float8),
    ColumnHint::new(SqlType::Float8),
  ];
  let float_mod = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    binary(BinaryOp::Mod, ExprId(0), ExprId(1)),
  ];
  assert!(pushable(&float_mod, ExprId(2), &real_hint).is_local());

  let case = [
    ExprNode::Column(0),
    ExprNode::Int4(7),
    ExprNode::Case {
      when_li: 0..2,
      default: ExprId(1),
    },
  ];
  let case_args = [ExprId(0), ExprId(1)];
  assert!(
    is_tikv_pushable(
      &ExprIr::new(&case, &case_args),
      ExprId(2),
      &SchemaHint::new(&int_hint, &[]),
      EvalPolicy::PG
    )
    .is_local()
  );
}
