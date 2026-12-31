//! Issue 07f2: numeric rounding, calendar interval arithmetic and trim
//! semantics in the shared expression kernel.

use anydb_base::{Datum, OwnedDatum, SqlArray, SqlDecimal, SqlInterval};
use anydb_expr::{
  BinaryOp, Error, EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, UnaryOp, eval_row,
};
use anydb_spi_type::SqlType;

fn eval(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: ExprId,
  col_li: &[Datum<'_>],
) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(col_li, &[]).with_policy(EvalPolicy::PG);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn numeric_call(id: FuncId, cnt: u32) -> ExprNode {
  ExprNode::FuncCall { id, arg_li: 0..cnt }
}

#[test]
fn numeric_to_integer_rounds_half_away_from_zero() -> Result<(), Error> {
  for (coef, expected) in [(15_i128, 2_i32), (-15, -2), (24, 2), (-24, -2), (14, 1)] {
    let value = SqlDecimal::small(coef, 1);
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Cast {
        arg: ExprId(0),
        to: SqlType::Int4,
        type_mod: -1,
      },
    ];
    let outcome = eval(&node_li, &[], ExprId(1), &[Datum::Numeric(&value)])?;
    assert_eq!(outcome.as_datum(), Datum::Int4(expected), "coef {coef}");
  }
  Ok(())
}

#[test]
fn interval_scales_and_divides_by_numbers() -> Result<(), Error> {
  let one_day = SqlInterval {
    month: 0,
    day: 1,
    micro: 0,
  };
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Mul,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let scaled = eval(
    &node_li,
    &[],
    ExprId(2),
    &[Datum::Interval(one_day), Datum::Int4(3)],
  )?;
  assert_eq!(
    scaled.as_datum(),
    Datum::Interval(SqlInterval {
      month: 0,
      day: 3,
      micro: 0,
    })
  );
  let reversed = eval(
    &node_li,
    &[],
    ExprId(2),
    &[Datum::Int4(2), Datum::Interval(one_day)],
  )?;
  assert_eq!(
    reversed.as_datum(),
    Datum::Interval(SqlInterval {
      month: 0,
      day: 2,
      micro: 0,
    })
  );

  let four_days = SqlInterval {
    month: 0,
    day: 4,
    micro: 0,
  };
  let divide_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Div,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let divided = eval(
    &divide_li,
    &[],
    ExprId(2),
    &[Datum::Interval(four_days), Datum::Int4(2)],
  )?;
  assert_eq!(
    divided.as_datum(),
    Datum::Interval(SqlInterval {
      month: 0,
      day: 2,
      micro: 0,
    })
  );
  Ok(())
}

#[test]
fn interval_negation_flips_every_component() -> Result<(), Error> {
  let value = SqlInterval {
    month: 1,
    day: 2,
    micro: 3,
  };
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Unary {
      op: UnaryOp::Neg,
      arg: ExprId(0),
    },
  ];
  let negated = eval(&node_li, &[], ExprId(1), &[Datum::Interval(value)])?;
  assert_eq!(
    negated.as_datum(),
    Datum::Interval(SqlInterval {
      month: -1,
      day: -2,
      micro: -3,
    })
  );
  Ok(())
}

#[test]
fn trunc_numeric_keeps_the_requested_scale() -> Result<(), Error> {
  let value = SqlDecimal::small(129, 2);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    numeric_call(FuncId::Trunc, 2),
  ];
  let truncated = eval(
    &node_li,
    &[ExprId(0), ExprId(1)],
    ExprId(2),
    &[Datum::Numeric(&value), Datum::Int4(1)],
  )?;
  assert_eq!(
    truncated.as_datum(),
    Datum::Numeric(&SqlDecimal::small(12, 1))
  );
  Ok(())
}

#[test]
fn interval_literal_text_with_a_unit_parses_once() -> Result<(), Error> {
  for (text, expected) in [
    (
      "5 days",
      SqlInterval {
        month: 0,
        day: 5,
        micro: 0,
      },
    ),
    (
      "05:00",
      SqlInterval {
        month: 0,
        day: 0,
        micro: 5 * 3_600 * 1_000_000,
      },
    ),
  ] {
    let node_li = [
      ExprNode::Text(text),
      ExprNode::Cast {
        arg: ExprId(0),
        to: SqlType::Interval,
        type_mod: -1,
      },
    ];
    let outcome = eval(&node_li, &[], ExprId(1), &[])?;
    assert_eq!(outcome.as_datum(), Datum::Interval(expected), "{text}");
  }
  Ok(())
}

#[test]
fn exists_all_rejects_a_null_key() -> Result<(), Error> {
  let key_li = SqlArray::from_owned_slice(
    SqlType::Text,
    &[OwnedDatum::Text("a".into()), OwnedDatum::Null],
  )
  .expect("text array");
  let node_li = [
    ExprNode::Text(r#"{"a":1}"#),
    ExprNode::Column(0),
    numeric_call(FuncId::JsonbExistsAll, 2),
  ];
  let outcome = eval(
    &node_li,
    &[ExprId(0), ExprId(1)],
    ExprId(2),
    &[Datum::Array(key_li.as_ref())],
  )?;
  assert_eq!(outcome.as_datum(), Datum::Bool(false));

  let empty_li =
    SqlArray::from_owned_slice(SqlType::Text, &[OwnedDatum::Null]).expect("text array");
  let node_li = [
    ExprNode::Text(r#"{}"#),
    ExprNode::Column(0),
    numeric_call(FuncId::JsonbExistsAll, 2),
  ];
  let outcome = eval(
    &node_li,
    &[ExprId(0), ExprId(1)],
    ExprId(2),
    &[Datum::Array(empty_li.as_ref())],
  )?;
  assert_eq!(outcome.as_datum(), Datum::Bool(false));
  Ok(())
}

#[test]
fn not_like_any_negates_each_element() -> Result<(), Error> {
  let pattern_li = SqlArray::from_owned_slice(SqlType::Text, &[OwnedDatum::Text("a%".into())])
    .expect("text array");
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Int4(8),
    ExprNode::FuncCall {
      id: FuncId::ArrayAnyOp,
      arg_li: 0..3,
    },
  ];
  let outcome = eval(
    &node_li,
    &[ExprId(0), ExprId(1), ExprId(2)],
    ExprId(3),
    &[Datum::Text("b"), Datum::Array(pattern_li.as_ref())],
  )?;
  assert_eq!(outcome.as_datum(), Datum::Bool(true));
  Ok(())
}

#[test]
fn trim_takes_source_then_characters() -> Result<(), Error> {
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    numeric_call(FuncId::Trim, 2),
  ];
  let trimmed = eval(
    &node_li,
    &[ExprId(0), ExprId(1)],
    ExprId(2),
    &[Datum::Text("xxa"), Datum::Text("x")],
  )?;
  assert_eq!(trimmed.as_datum(), Datum::Text("a"));
  Ok(())
}
