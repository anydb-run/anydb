//! Ordered row comparison kernel.

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{BinaryOp, Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, eval_row};

fn row_eval(op: FuncId, pair_li: &[(ExprNode, ExprNode)]) -> Result<OwnedDatum, Error> {
  let mut node_li = Vec::with_capacity(pair_li.len() * 2 + 1);
  let mut arg_li = Vec::with_capacity(pair_li.len() * 2);
  for (left, right) in pair_li {
    arg_li.push(ExprId(node_li.len() as u32));
    node_li.push(left.clone());
    arg_li.push(ExprId(node_li.len() as u32));
    node_li.push(right.clone());
  }
  let root = ExprId(node_li.len() as u32);
  node_li.push(ExprNode::FuncCall {
    id: op,
    arg_li: 0..arg_li.len() as u32,
  });
  let ir = ExprIr::new(&node_li, &arg_li);
  let ctx = EvalCtx::new(&[], &[]);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn bool_row_eval(op: FuncId, pair_li: &[(ExprNode, ExprNode)]) -> Result<bool, Error> {
  match row_eval(op, pair_li)? {
    OwnedDatum::Bool(value) => Ok(value),
    other => panic!("expected bool, got {other:?}"),
  }
}

#[test]
fn ordered_row_comparison_is_lexicographic() -> Result<(), Error> {
  let less = || (ExprNode::Int4(1), ExprNode::Int4(2));
  let greater = || (ExprNode::Int4(3), ExprNode::Int4(2));
  for (op, pair, want) in [
    (FuncId::RowLt, less(), true),
    (FuncId::RowLe, less(), true),
    (FuncId::RowGt, less(), false),
    (FuncId::RowGe, less(), false),
    (FuncId::RowLt, greater(), false),
    (FuncId::RowGt, greater(), true),
  ] {
    assert_eq!(bool_row_eval(op, &[pair])?, want);
  }
  Ok(())
}

#[test]
fn ordered_row_comparison_falls_through_equal_column() -> Result<(), Error> {
  let equal = || (ExprNode::Int4(1), ExprNode::Int4(1));
  let less = || (ExprNode::Int4(2), ExprNode::Int4(3));
  let greater = || (ExprNode::Int4(2), ExprNode::Int4(1));
  for (op, second, want) in [
    (FuncId::RowLt, less(), true),
    (FuncId::RowLe, less(), true),
    (FuncId::RowGt, less(), false),
    (FuncId::RowGe, less(), false),
    (FuncId::RowLt, greater(), false),
    (FuncId::RowLe, greater(), false),
    (FuncId::RowGt, greater(), true),
    (FuncId::RowGe, greater(), true),
  ] {
    assert_eq!(bool_row_eval(op, &[equal(), second])?, want);
  }
  for op in [FuncId::RowLe, FuncId::RowGe] {
    assert!(bool_row_eval(op, &[equal(), equal()])?);
  }
  for op in [FuncId::RowLt, FuncId::RowGt] {
    assert!(!bool_row_eval(op, &[equal(), equal()])?);
  }
  Ok(())
}

#[test]
fn ordered_row_comparison_keeps_sql_null_semantics() -> Result<(), Error> {
  let null_left = || (ExprNode::Null, ExprNode::Int4(1));
  let five = || (ExprNode::Int4(5), ExprNode::Int4(0));
  for op in [FuncId::RowLt, FuncId::RowLe, FuncId::RowGt, FuncId::RowGe] {
    assert!(matches!(
      row_eval(op, &[null_left(), five()])?,
      OwnedDatum::Null
    ));
  }
  // A difference in an earlier column decides before a later NULL is reached.
  assert!(bool_row_eval(
    FuncId::RowLt,
    &[
      (ExprNode::Int4(1), ExprNode::Int4(2)),
      (ExprNode::Null, ExprNode::Int4(0))
    ],
  )?);
  // A NULL in the deciding column yields NULL.
  for op in [FuncId::RowLt, FuncId::RowLe, FuncId::RowGt, FuncId::RowGe] {
    assert!(matches!(
      row_eval(
        op,
        &[
          (ExprNode::Int4(1), ExprNode::Int4(1)),
          (ExprNode::Null, ExprNode::Int4(0))
        ],
      )?,
      OwnedDatum::Null
    ));
  }
  Ok(())
}

#[test]
fn ordered_row_comparison_handles_right_side_null() -> Result<(), Error> {
  // The deciding column yields `NULL` from either side.
  for op in [FuncId::RowLt, FuncId::RowLe, FuncId::RowGt, FuncId::RowGe] {
    assert!(matches!(
      row_eval(
        op,
        &[
          (ExprNode::Int4(1), ExprNode::Int4(1)),
          (ExprNode::Int4(2), ExprNode::Null)
        ],
      )?,
      OwnedDatum::Null
    ));
  }
  // An earlier difference decides before the right-side `NULL` is reached.
  assert!(bool_row_eval(
    FuncId::RowLt,
    &[
      (ExprNode::Int4(1), ExprNode::Int4(2)),
      (ExprNode::Int4(2), ExprNode::Null),
    ],
  )?);
  // A `NULL` in the leading column follows the same rule.
  assert!(matches!(
    row_eval(
      FuncId::RowLt,
      &[
        (ExprNode::Int4(1), ExprNode::Null),
        (ExprNode::Int4(2), ExprNode::Int4(0))
      ],
    )?,
    OwnedDatum::Null
  ));
  Ok(())
}

#[test]
fn ordered_row_comparison_spans_shared_comparison_family() -> Result<(), Error> {
  assert!(bool_row_eval(
    FuncId::RowLt,
    &[
      (ExprNode::Text("世界"), ExprNode::Text("你好")),
      (ExprNode::Int4(9), ExprNode::Int4(0)),
    ],
  )?);
  assert!(bool_row_eval(
    FuncId::RowLt,
    &[(ExprNode::Int4(2), ExprNode::Float8(2.5))],
  )?);
  assert!(bool_row_eval(
    FuncId::RowLt,
    &[
      (ExprNode::Bool(false), ExprNode::Bool(true)),
      (ExprNode::Int4(2), ExprNode::Int4(1)),
    ],
  )?);
  Ok(())
}

#[test]
fn ordered_row_comparison_skips_later_column() -> Result<(), Error> {
  // Node 2 is `1 / 0`; the second pair reuses it on both sides.
  let run = |first: i32| -> Result<OwnedDatum, Error> {
    let node_li = [
      ExprNode::Int4(1),
      ExprNode::Int4(0),
      ExprNode::Binary {
        op: BinaryOp::Div,
        left: ExprId(0),
        right: ExprId(1),
      },
      ExprNode::Int4(first),
      ExprNode::Int4(2),
      ExprNode::FuncCall {
        id: FuncId::RowLt,
        arg_li: 0..4,
      },
    ];
    let arg_li = [ExprId(3), ExprId(4), ExprId(2), ExprId(2)];
    let ir = ExprIr::new(&node_li, &arg_li);
    let ctx = EvalCtx::new(&[], &[]);
    eval_row(&ir, ExprId(5), &ctx).map(Datum::into_owned)
  };
  // The first column differs, so the later division by zero never runs.
  assert!(matches!(run(1), Ok(OwnedDatum::Bool(true))));
  // The first column ties, so the later column is evaluated and raises.
  assert!(matches!(run(2), Err(Error::DivisionByZero)));
  Ok(())
}

#[test]
fn ordered_row_comparison_rejects_a_malformed_arity() {
  for arg_range in [0..0, 0..1] {
    let node_li = [
      ExprNode::Int4(1),
      ExprNode::FuncCall {
        id: FuncId::RowLt,
        arg_li: arg_range,
      },
    ];
    let arg_li = [ExprId(0)];
    let ir = ExprIr::new(&node_li, &arg_li);
    let ctx = EvalCtx::new(&[], &[]);
    assert!(matches!(
      eval_row(&ir, ExprId(1), &ctx),
      Err(Error::InvalidArgument(_))
    ));
  }
}
