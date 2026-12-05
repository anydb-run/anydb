//! Columnar `eval_batch` must agree with single-row `eval_row` exactly.

use anydb_base::{BatchChunk, Datum, SelVec, SqlType};
use anydb_expr::{
  BinaryOp, EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, eval_batch, eval_batch_project, eval_row,
};
use proptest::prelude::*;

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

fn operator(index: u8) -> BinaryOp {
  match index % 6 {
    0 => BinaryOp::Eq,
    1 => BinaryOp::Ne,
    2 => BinaryOp::Lt,
    3 => BinaryOp::Le,
    4 => BinaryOp::Gt,
    _ => BinaryOp::Ge,
  }
}

fn scalar_selection(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: ExprId,
  batch: &BatchChunk,
) -> Vec<usize> {
  let ir = ExprIr::new(node_li, arg_li);
  let mut out = Vec::new();
  let mut col_li = Vec::new();
  for row in 0..batch.row_len() {
    col_li.clear();
    for col in 0..batch.col_len() {
      col_li.push(batch.get(row, col).expect("cell"));
    }
    let ctx = EvalCtx::new(&col_li, &[]);
    if matches!(
      eval_row(&ir, root, &ctx).expect("scalar eval"),
      Datum::Bool(true)
    ) {
      out.push(row);
    }
  }
  out
}

fn build_i32(row_li: &[Option<i32>]) -> BatchChunk {
  let mut batch = BatchChunk::new(&[SqlType::Int4]).expect("chunk");
  for value in row_li {
    let datum = value.map_or(Datum::Null, Datum::Int4);
    batch.push_row(&[datum]).expect("row");
  }
  batch
}

proptest! {
  #![proptest_config(ProptestConfig::with_cases(256))]

  #[test]
  fn simd_filter_matches_row_evaluator(
    row_li in prop::collection::vec(prop::option::of(any::<i32>()), 0..96),
    constant in any::<i32>(),
    op_index in 0_u8..6,
  ) {
    let mut batch = build_i32(&row_li);
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Int4(constant),
      ExprNode::Binary {
        op: operator(op_index),
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    let expected = scalar_selection(&node_li, &[], ExprId(2), &batch);
    let ir = ExprIr::from_node_li(&node_li);
    eval_batch(&ir, ExprId(2), &mut batch, &[], EvalPolicy::PG).expect("batch eval");
    let actual: Vec<usize> = batch.selected().collect();
    prop_assert_eq!(actual, expected);
  }
}

proptest! {
  #![proptest_config(ProptestConfig::with_cases(128))]

  #[test]
  fn column_against_column_agrees(
    left in prop::collection::vec(prop::option::of(any::<i64>()), 0..64),
    right in prop::collection::vec(prop::option::of(any::<i64>()), 0..64),
    op_index in 0_u8..6,
  ) {
    let len = left.len().min(right.len());
    let mut batch = BatchChunk::new(&[SqlType::Int8, SqlType::Int8]).expect("chunk");
    for index in 0..len {
      let left_datum = left[index].map_or(Datum::Null, Datum::Int8);
      let right_datum = right[index].map_or(Datum::Null, Datum::Int8);
      batch.push_row(&[left_datum, right_datum]).expect("row");
    }
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::Binary {
        op: operator(op_index),
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    let expected = scalar_selection(&node_li, &[], ExprId(2), &batch);
    let ir = ExprIr::from_node_li(&node_li);
    eval_batch(&ir, ExprId(2), &mut batch, &[], EvalPolicy::PG).expect("batch eval");
    let actual: Vec<usize> = batch.selected().collect();
    prop_assert_eq!(actual, expected);
  }
}

proptest! {
  #![proptest_config(ProptestConfig::with_cases(128))]

  #[test]
  fn boolean_combinations_match_row_evaluator(
    row_li in prop::collection::vec(prop::option::of(any::<i32>()), 0..64),
    low in any::<i32>(),
    high in any::<i32>(),
    first_op in 0_u8..6,
    second_op in 0_u8..6,
    conjunction in any::<bool>(),
  ) {
    let mut batch = build_i32(&row_li);
    let combine = if conjunction {
      ExprNode::And(ExprId(2), ExprId(4))
    } else {
      ExprNode::Or(ExprId(2), ExprId(4))
    };
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Int4(low),
      ExprNode::Binary {
        op: operator(first_op),
        left: ExprId(0),
        right: ExprId(1),
      },
      ExprNode::Int4(high),
      ExprNode::Binary {
        op: operator(second_op),
        left: ExprId(0),
        right: ExprId(3),
      },
      combine,
    ];
    let expected = scalar_selection(&node_li, &[], ExprId(5), &batch);
    let ir = ExprIr::from_node_li(&node_li);
    eval_batch(&ir, ExprId(5), &mut batch, &[], EvalPolicy::PG).expect("batch eval");
    let actual: Vec<usize> = batch.selected().collect();
    prop_assert_eq!(actual, expected);
  }
}

proptest! {
  #![proptest_config(ProptestConfig::with_cases(128))]

  #[test]
  fn simd_projection_matches_row_evaluator(
    row_li in prop::collection::vec(prop::option::of(any::<i32>()), 0..64),
    constant in any::<i32>(),
    subtract in any::<bool>(),
  ) {
    let batch = build_i32(&row_li);
    let op = if subtract { BinaryOp::Sub } else { BinaryOp::Add };
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Int4(constant),
      ExprNode::Binary {
        op,
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    let ir = ExprIr::from_node_li(&node_li);
    let mut expected = Vec::new();
    let mut scalar_failed = false;
    for row in 0..batch.row_len() {
      let col_li = [batch.get(row, 0).expect("cell")];
      let ctx = EvalCtx::new(&col_li, &[]);
      match eval_row(&ir, ExprId(2), &ctx) {
        Ok(value) => expected.push(value.into_owned()),
        Err(_) => {
          scalar_failed = true;
          break;
        }
      }
    }
    let actual = eval_batch_project(&ir, ExprId(2), &batch, &[], EvalPolicy::PG);
    if scalar_failed {
      prop_assert!(actual.is_err());
    } else {
      prop_assert_eq!(actual.expect("projection"), expected);
    }
  }
}

#[test]
fn projection_checks_overflow() {
  let row_li = [Some(i32::MAX), Some(1)];
  let batch = build_i32(&row_li);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(1),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  assert!(eval_batch_project(&ir, ExprId(2), &batch, &[], EvalPolicy::PG).is_err());
}

#[test]
fn null_constant_selects_nothing() {
  let row_li = [Some(1_i32), Some(2)];
  let mut batch = build_i32(&row_li);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Null,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  eval_batch(&ir, ExprId(2), &mut batch, &[], EvalPolicy::PG).expect("batch eval");
  assert_eq!(batch.selected().collect::<Vec<_>>(), Vec::<usize>::new());
}

#[test]
fn wide_constant_falls_back_to_scalar() {
  let row_li = [Some(-5_i32), Some(0), Some(5)];
  let mut batch = build_i32(&row_li);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int8(i64::MAX),
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  eval_batch(&ir, ExprId(2), &mut batch, &[], EvalPolicy::PG).expect("batch eval");
  assert_eq!(batch.selected().collect::<Vec<_>>(), vec![0, 1, 2]);
}

#[test]
fn boolean_combinations_preserve_selection() {
  let row_li = [Some(1_i32), Some(5), None, Some(9), Some(10), Some(20)];
  let mut batch = build_i32(&row_li);
  // v > 0 AND v < 10
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(0),
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: ExprId(0),
      right: ExprId(1),
    },
    ExprNode::Int4(10),
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: ExprId(0),
      right: ExprId(3),
    },
    ExprNode::And(ExprId(2), ExprId(4)),
  ];
  let expected = scalar_selection(&node_li, &[], ExprId(5), &batch);
  let ir = ExprIr::from_node_li(&node_li);
  eval_batch(&ir, ExprId(5), &mut batch, &[], EvalPolicy::PG).expect("batch eval");
  assert_eq!(batch.selected().collect::<Vec<_>>(), expected);
  assert_eq!(expected, vec![0, 1, 3]);
}

#[test]
fn existing_selection_is_intersected() {
  let row_li = [Some(1_i32), Some(5), Some(9)];
  let mut batch = build_i32(&row_li);
  batch.select(SelVec::from_mask(vec![0b010]));
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(0),
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  eval_batch(&ir, ExprId(2), &mut batch, &[], EvalPolicy::PG).expect("batch eval");
  assert_eq!(batch.selected().collect::<Vec<_>>(), vec![1]);
}

#[test]
fn projection_returns_owning_values() {
  let row_li = [Some(2_i32), None, Some(4)];
  let batch = build_i32(&row_li);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(10),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let out =
    anydb_expr::eval_batch_project(&ir, ExprId(2), &batch, &[], EvalPolicy::PG).expect("project");
  assert_eq!(out[0].as_datum(), Datum::Int4(12));
  assert_eq!(out[1].as_datum(), Datum::Null);
  assert_eq!(out[2].as_datum(), Datum::Int4(14));
}
