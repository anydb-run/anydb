//! `lpad`/`rpad` byte accounting for multi-character fill strings.

use anydb_base::Datum;
use anydb_expr::{Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, Result, eval_row};

#[test]
fn pad_multi_char_fill_respects_limit() -> Result<()> {
  let ctx = EvalCtx::new(&[], &[]);

  let node_li = [
    ExprNode::Text("x"),
    ExprNode::Int4(5),
    ExprNode::Text("ab"),
    ExprNode::FuncCall {
      id: FuncId::Lpad,
      arg_li: 0..3,
    },
  ];
  let arg_li = [ExprId(0), ExprId(1), ExprId(2)];
  let ir = ExprIr::new(&node_li, &arg_li);
  assert_eq!(eval_row(&ir, ExprId(3), &ctx)?, Datum::Text("ababx"));

  let node_li = [
    ExprNode::Text("x"),
    ExprNode::Int4(5),
    ExprNode::Text("ab"),
    ExprNode::FuncCall {
      id: FuncId::Rpad,
      arg_li: 0..3,
    },
  ];
  let ir = ExprIr::new(&node_li, &arg_li);
  assert_eq!(eval_row(&ir, ExprId(3), &ctx)?, Datum::Text("xabab"));

  let huge: i32 = 1 << 24;
  let node_li = [
    ExprNode::Text("x"),
    ExprNode::Int4(huge),
    ExprNode::Text("é"),
    ExprNode::FuncCall {
      id: FuncId::Lpad,
      arg_li: 0..3,
    },
  ];
  let ir = ExprIr::new(&node_li, &arg_li);
  assert!(matches!(
    eval_row(&ir, ExprId(3), &ctx),
    Err(Error::InvalidArgument("pad result is too large"))
  ));

  let node_li = [
    ExprNode::Text("x"),
    ExprNode::Int4(huge),
    ExprNode::Text("é"),
    ExprNode::FuncCall {
      id: FuncId::Rpad,
      arg_li: 0..3,
    },
  ];
  let ir = ExprIr::new(&node_li, &arg_li);
  assert!(matches!(
    eval_row(&ir, ExprId(3), &ctx),
    Err(Error::InvalidArgument("pad result is too large"))
  ));
  Ok(())
}
