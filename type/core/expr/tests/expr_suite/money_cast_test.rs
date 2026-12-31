//! `money` casts through text, numeric and integer inputs.

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{Error, EvalCtx, ExprId, ExprIr, ExprNode, eval_row};
use anydb_spi_type::SqlType;

fn eval(node_li: &[ExprNode], root: ExprId) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::from_node_li(node_li);
  let ctx = EvalCtx::new(&[], &[]);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn cast(arg: ExprId, to: SqlType) -> ExprNode {
  ExprNode::Cast {
    arg,
    to,
    type_mod: -1,
  }
}

#[test]
fn text_money_text_round_trip() {
  let node_li = [
    ExprNode::Text("12.5"),
    cast(ExprId(0), SqlType::Money),
    cast(ExprId(1), SqlType::Text),
  ];
  assert_eq!(
    eval(&node_li, ExprId(2)).unwrap().as_datum().as_text(),
    Some("12.5")
  );
}

#[test]
fn money_input_accepts_currency_grouping_and_parenthesis() {
  let node_li = [
    ExprNode::Text("$1,234.56"),
    cast(ExprId(0), SqlType::Money),
    cast(ExprId(1), SqlType::Text),
  ];
  assert_eq!(
    eval(&node_li, ExprId(2)).unwrap().as_datum().as_text(),
    Some("1234.56")
  );

  let negative_li = [
    ExprNode::Text("($1,234.56)"),
    cast(ExprId(0), SqlType::Money),
    cast(ExprId(1), SqlType::Text),
  ];
  assert_eq!(
    eval(&negative_li, ExprId(2)).unwrap().as_datum().as_text(),
    Some("-1234.56")
  );
}

#[test]
fn integer_float_and_numeric_convert_to_money() {
  let int_li = [
    ExprNode::Int4(7),
    cast(ExprId(0), SqlType::Money),
    cast(ExprId(1), SqlType::Numeric),
  ];
  match eval(&int_li, ExprId(2)).unwrap().as_datum() {
    Datum::Numeric(value) => assert_eq!(value.to_string(), "7"),
    other => panic!("expected numeric, got {other:?}"),
  }

  let float_li = [
    ExprNode::Float8(1.5),
    cast(ExprId(0), SqlType::Money),
    cast(ExprId(1), SqlType::Numeric),
  ];
  match eval(&float_li, ExprId(2)).unwrap().as_datum() {
    Datum::Numeric(value) => assert_eq!(value.to_string(), "1.5"),
    other => panic!("expected numeric, got {other:?}"),
  }

  let numeric_li = [
    ExprNode::Text("3.25"),
    cast(ExprId(0), SqlType::Numeric),
    cast(ExprId(1), SqlType::Money),
  ];
  match eval(&numeric_li, ExprId(2)).unwrap().as_datum() {
    Datum::Numeric(value) => assert_eq!(value.to_string(), "3.25"),
    other => panic!("expected numeric, got {other:?}"),
  }
}

#[test]
fn invalid_money_text_reports_money_type() {
  let node_li = [ExprNode::Text("abc"), cast(ExprId(0), SqlType::Money)];
  let Err(Error::InvalidText(data)) = eval(&node_li, ExprId(1)) else {
    panic!("expected invalid money text");
  };
  assert_eq!(data.ty, "money");
}
