//! Row-comparison deparsing for expression and partial indexes.

use std::error;

use anydb_base::ColId;
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_index::{ExprPlan, compile_expr, deparse_expr, encode_expr};

fn row_cmp_plan(op: FuncId) -> Result<ExprPlan, Box<dyn error::Error>> {
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(10),
    ExprNode::Column(1),
    ExprNode::Int4(20),
    ExprNode::FuncCall {
      id: op,
      arg_li: 0..4,
    },
  ];
  let arg_li = [ExprId(0), ExprId(1), ExprId(2), ExprId(3)];
  Ok(compile_expr(
    &encode_expr(&node_li, &arg_li, ExprId(4))?,
    vec![ColId::new(1), ColId::new(2)],
  )?)
}

fn col_name(col_id: ColId) -> Option<String> {
  match col_id.get() {
    1 => Some(String::from("a")),
    2 => Some(String::from("b")),
    _ => None,
  }
}

#[test]
fn row_comparison_deparses_to_standard_sql_syntax() -> Result<(), Box<dyn error::Error>> {
  for (op, want) in [
    (FuncId::RowLt, "((a, b) < (10, 20))"),
    (FuncId::RowLe, "((a, b) <= (10, 20))"),
    (FuncId::RowGt, "((a, b) > (10, 20))"),
    (FuncId::RowGe, "((a, b) >= (10, 20))"),
  ] {
    let plan = row_cmp_plan(op)?;
    assert_eq!(deparse_expr(&plan, col_name)?, want);
  }
  Ok(())
}

#[test]
fn row_comparison_deparse_rejects_odd_arity() -> Result<(), Box<dyn error::Error>> {
  let node_li = [
    ExprNode::Int4(1),
    ExprNode::FuncCall {
      id: FuncId::RowLt,
      arg_li: 0..1,
    },
  ];
  let arg_li = [ExprId(0)];
  let plan = compile_expr(&encode_expr(&node_li, &arg_li, ExprId(1))?, Vec::new())?;
  assert!(deparse_expr(&plan, |_| None).is_err());
  Ok(())
}
