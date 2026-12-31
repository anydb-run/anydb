//! PostgreSQL `to_char` templates for temporal and numeric values.

use anydb_base::Datum;
use anydb_expr::{Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, eval_row};
use anydb_spi_type::SqlType;

fn eval_text(node_li: &[ExprNode], arg_li: &[ExprId], root: ExprId) -> Result<String, Error> {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(&[], &[]);
  let out = eval_row(&ir, root, &ctx)?;
  Ok(out.as_text().unwrap_or_default().to_owned())
}

fn numeric(value: ExprNode, format: &'static str) -> Vec<ExprNode> {
  vec![
    value,
    ExprNode::Text(format),
    ExprNode::FuncCall {
      id: FuncId::ToChar,
      arg_li: 0..2,
    },
  ]
}

#[test]
fn numeric_template_pads_group_and_fill() {
  let case_li = [
    (ExprNode::Int4(42), "999", "  42"),
    (ExprNode::Int4(42), "FM999", "42"),
    (ExprNode::Float8(1234.5), "9999.99", " 1234.50"),
    (ExprNode::Int4(1234567), "9,999,999", " 1,234,567"),
    (ExprNode::Int4(0), "999", "   0"),
    (ExprNode::Float8(0.5), "9.9", "  .5"),
    (ExprNode::Float8(0.5), "0.9", " 0.5"),
    (ExprNode::Int4(7), "MI99", "  7"),
    (ExprNode::Int4(-7), "MI99", "- 7"),
    (ExprNode::Int4(7), "99SG", " 7+"),
  ];
  for (value, format, want) in case_li {
    let node_li = numeric(value, format);
    assert_eq!(
      eval_text(&node_li, &[ExprId(0), ExprId(1)], ExprId(2)).unwrap(),
      want,
      "{format}"
    );
  }
}

#[test]
fn numeric_template_zero_fill_leading_slot() {
  let case_li = [
    (ExprNode::Int4(42), "0999", " 0042"),
    (ExprNode::Int4(42), "FM0999", "0042"),
    (ExprNode::Int4(-42), "0999", "-0042"),
    (ExprNode::Int4(42), "9099", "  042"),
    (ExprNode::Int4(42), "0,099", " 0,042"),
  ];
  for (value, format, want) in case_li {
    let node_li = numeric(value, format);
    assert_eq!(
      eval_text(&node_li, &[ExprId(0), ExprId(1)], ExprId(2)).unwrap(),
      want,
      "{format}"
    );
  }
}

#[test]
fn temporal_template_matches_postgres_field_output() {
  let node_li = [
    ExprNode::Text("2024-01-02 03:04:05.678"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Timestamp,
      type_mod: -1,
    },
    ExprNode::Text("YYYY-MM-DD HH24:MI:SS.MS"),
    ExprNode::FuncCall {
      id: FuncId::ToChar,
      arg_li: 0..2,
    },
  ];
  assert_eq!(
    eval_text(&node_li, &[ExprId(1), ExprId(2)], ExprId(3)).unwrap(),
    "2024-01-02 03:04:05.678"
  );

  let date_li = [
    ExprNode::Text("2024-01-02"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Date,
      type_mod: -1,
    },
    ExprNode::Text("YYYY/MM/DD"),
    ExprNode::FuncCall {
      id: FuncId::ToChar,
      arg_li: 0..2,
    },
  ];
  assert_eq!(
    eval_text(&date_li, &[ExprId(1), ExprId(2)], ExprId(3)).unwrap(),
    "2024/01/02"
  );
}

#[test]
fn null_argument_stays_null() {
  let node_li = [
    ExprNode::Null,
    ExprNode::Text("999"),
    ExprNode::FuncCall {
      id: FuncId::ToChar,
      arg_li: 0..2,
    },
  ];
  let ir = ExprIr::new(&node_li, &[ExprId(0), ExprId(1)]);
  let ctx = EvalCtx::new(&[], &[]);
  assert_eq!(eval_row(&ir, ExprId(2), &ctx).unwrap(), Datum::Null);
}

#[test]
fn roman_template_renders_without_digit_slot() {
  let case_li = [
    (ExprNode::Int4(4), "RN", "IV"),
    (ExprNode::Int4(4), "rn", "iv"),
    (ExprNode::Int4(4), "FMRN", "IV"),
    (ExprNode::Int4(1994), "RN", "MCMXCIV"),
    // PostgreSQL renders a negative, zero or above-3999 value as overflow.
    (ExprNode::Int4(-4), "RN", "###############"),
    (ExprNode::Int4(0), "RN", "###############"),
    (ExprNode::Int4(4000), "RN", "###############"),
  ];
  for (value, format, want) in case_li {
    let node_li = numeric(value, format);
    assert_eq!(
      eval_text(&node_li, &[ExprId(0), ExprId(1)], ExprId(2)).unwrap(),
      want,
      "{format}"
    );
  }
}
