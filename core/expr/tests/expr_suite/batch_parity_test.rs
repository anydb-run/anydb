//! Columnar `eval_batch` must agree with single-row `eval_row` exactly.

use anydb_base::{BatchChunk, Datum, SelVec, SqlType};
use anydb_expr::{
  BinaryOp, ColumnSink, EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, eval_batch,
  eval_batch_project, eval_batch_project_into, eval_row,
};
use proptest::prelude::*;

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
  fn boolean_combination_matches_row_evaluator(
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
fn boolean_combination_preserves_selection() {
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
fn projection_returns_owning_value() {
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

/// A view whose only column has no contiguous lane, like an owning batch cell.
struct OwningView {
  row_len: usize,
}

impl anydb_base::ColumnView for OwningView {
  fn row_len(&self) -> usize {
    self.row_len
  }

  fn col_len(&self) -> usize {
    1
  }

  fn col_ty(&self, _col: usize) -> Option<SqlType> {
    Some(SqlType::Int4)
  }

  fn is_null(&self, _col: usize, _row: usize) -> bool {
    false
  }
}

proptest! {
  #![proptest_config(ProptestConfig::with_cases(128))]

  #[test]
  fn negated_comparison_never_turns_null_into_true(
    row_li in prop::collection::vec(prop::option::of(any::<i32>()), 0..64),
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
      ExprNode::Not(ExprId(2)),
    ];
    let expected = scalar_selection(&node_li, &[], ExprId(3), &batch);
    let ir = ExprIr::from_node_li(&node_li);
    eval_batch(&ir, ExprId(3), &mut batch, &[], EvalPolicy::PG).expect("batch eval");
    let actual: Vec<usize> = batch.selected().collect();
    prop_assert_eq!(actual, expected);
  }
}

proptest! {
  #![proptest_config(ProptestConfig::with_cases(128))]

  #[test]
  fn negated_between_keeps_null_rows_unknown(
    row_li in prop::collection::vec(prop::option::of(any::<i32>()), 0..64),
    low in any::<i32>(),
    high in any::<i32>(),
  ) {
    let mut batch = build_i32(&row_li);
    // `NOT BETWEEN` lowers to `Not(And(Ge, Le))` in the planner.
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Int4(low),
      ExprNode::Binary {
        op: BinaryOp::Ge,
        left: ExprId(0),
        right: ExprId(1),
      },
      ExprNode::Int4(high),
      ExprNode::Binary {
        op: BinaryOp::Le,
        left: ExprId(0),
        right: ExprId(3),
      },
      ExprNode::And(ExprId(2), ExprId(4)),
      ExprNode::Not(ExprId(5)),
    ];
    let expected = scalar_selection(&node_li, &[], ExprId(6), &batch);
    let ir = ExprIr::from_node_li(&node_li);
    eval_batch(&ir, ExprId(6), &mut batch, &[], EvalPolicy::PG).expect("batch eval");
    let actual: Vec<usize> = batch.selected().collect();
    prop_assert_eq!(actual, expected);
  }
}

#[test]
fn simd_float_projection_matches_row_evaluator() {
  let mut float4 = BatchChunk::new(&[SqlType::Float4]).expect("chunk");
  for value in [Some(1.5_f32), None, Some(-2.0), Some(0.0), Some(3.25)] {
    float4
      .push_row(&[value.map_or(Datum::Null, Datum::Float4)])
      .expect("row");
  }
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Float4(2.0),
    ExprNode::Binary {
      op: BinaryOp::Mul,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let expected = eval_rows(&ir, ExprId(2), &float4);
  assert_eq!(
    eval_batch_project(&ir, ExprId(2), &float4, &[], EvalPolicy::PG).expect("projection"),
    expected
  );

  let mut float8 = BatchChunk::new(&[SqlType::Float8]).expect("chunk");
  for value in [Some(0.5_f64), Some(4.0), None, Some(-8.0)] {
    float8
      .push_row(&[value.map_or(Datum::Null, Datum::Float8)])
      .expect("row");
  }
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Float8(0.5),
    ExprNode::Binary {
      op: BinaryOp::Sub,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let expected = eval_rows(&ir, ExprId(2), &float8);
  assert_eq!(
    eval_batch_project(&ir, ExprId(2), &float8, &[], EvalPolicy::PG).expect("projection"),
    expected
  );
}

/// Evaluates one expression row by row into owning values.
fn eval_rows(ir: &ExprIr<'_>, root: ExprId, batch: &BatchChunk) -> Vec<anydb_base::OwnedDatum> {
  let mut out = Vec::new();
  for row in 0..batch.row_len() {
    let col_li = [batch.get(row, 0).expect("cell")];
    let ctx = EvalCtx::new(&col_li, &[]);
    out.push(eval_row(ir, root, &ctx).expect("scalar eval").into_owned());
  }
  out
}

#[test]
fn negated_like_keeps_null_rows_unknown() {
  // `NOT LIKE` lowers to `Not(Binary { op: Like })`, which the vector kernel
  // already rejects; this pins the shared scalar three-valued result.
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Text("app%"),
    ExprNode::Binary {
      op: BinaryOp::Like,
      left: ExprId(0),
      right: ExprId(1),
    },
    ExprNode::Not(ExprId(2)),
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let ctx = EvalCtx::new(&[Datum::Text("apple")], &[]);
  assert!(matches!(
    eval_row(&ir, ExprId(3), &ctx).expect("eval"),
    Datum::Bool(false)
  ));
  let ctx = EvalCtx::new(&[Datum::Null], &[]);
  assert!(matches!(
    eval_row(&ir, ExprId(3), &ctx).expect("eval"),
    Datum::Null
  ));
}

#[test]
fn owning_lane_declines_the_vector_kernel() {
  // A set-returning function may emit `int8` cells into a column declared
  // `int4`. The chunk then stores an owning lane, which has no dense lane for
  // the vector kernel; the predicate must fall back to scalar evaluation where
  // numeric promotion is applied row by row.
  let view = OwningView { row_len: 4 };
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(3),
    ExprNode::Binary {
      op: BinaryOp::Ge,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  assert_eq!(
    anydb_expr::eval_batch_mask(&ir, ExprId(2), &view, &[]).expect("mask"),
    None
  );
}

fn build_float4(value_li: &[Option<f32>]) -> BatchChunk {
  let mut batch = BatchChunk::new(&[SqlType::Float4]).expect("chunk");
  for value in value_li {
    batch
      .push_row(&[value.map_or(Datum::Null, Datum::Float4)])
      .expect("row");
  }
  batch
}

fn build_float8(value_li: &[Option<f64>]) -> BatchChunk {
  let mut batch = BatchChunk::new(&[SqlType::Float8]).expect("chunk");
  for value in value_li {
    batch
      .push_row(&[value.map_or(Datum::Null, Datum::Float8)])
      .expect("row");
  }
  batch
}

const COMPARE_OP_LI: [BinaryOp; 6] = [
  BinaryOp::Eq,
  BinaryOp::Ne,
  BinaryOp::Lt,
  BinaryOp::Le,
  BinaryOp::Gt,
  BinaryOp::Ge,
];

#[test]
fn float4_comparison_matches_scalar_nan_order() {
  // Includes NaNs, infinities, signed zeros, nulls and tail rows past the
  // eight-lane SIMD width.
  let batch = build_float4(&[
    Some(f32::NAN),
    Some(f32::INFINITY),
    Some(f32::NEG_INFINITY),
    Some(0.0),
    Some(-0.0),
    Some(1.0),
    None,
    Some(-2.5),
    Some(f32::NAN),
    Some(f32::INFINITY),
  ]);
  for constant in [
    f32::NAN,
    f32::INFINITY,
    f32::NEG_INFINITY,
    0.0,
    -0.0,
    1.0,
    -3.0,
  ] {
    for op in COMPARE_OP_LI {
      let node_li = [
        ExprNode::Column(0),
        ExprNode::Float4(constant),
        ExprNode::Binary {
          op,
          left: ExprId(0),
          right: ExprId(1),
        },
      ];
      let expected = scalar_selection(&node_li, &[], ExprId(2), &batch);
      let ir = ExprIr::from_node_li(&node_li);
      let mut actual_batch = batch.clone();
      eval_batch(&ir, ExprId(2), &mut actual_batch, &[], EvalPolicy::PG).expect("batch eval");
      assert_eq!(
        actual_batch.selected().collect::<Vec<_>>(),
        expected,
        "float4 {op:?} {constant}"
      );
    }
  }
}

#[test]
fn float8_comparison_matches_scalar_nan_order() {
  // Seven rows exercise the four-lane body and the scalar tail.
  let batch = build_float8(&[
    Some(f64::NAN),
    Some(f64::INFINITY),
    Some(f64::NEG_INFINITY),
    Some(-0.0),
    Some(0.0),
    Some(f64::NAN),
    Some(f64::NEG_INFINITY),
  ]);
  for constant in [
    f64::NAN,
    f64::INFINITY,
    f64::NEG_INFINITY,
    0.0,
    -0.0,
    1.0,
  ] {
    for op in COMPARE_OP_LI {
      let node_li = [
        ExprNode::Column(0),
        ExprNode::Float8(constant),
        ExprNode::Binary {
          op,
          left: ExprId(0),
          right: ExprId(1),
        },
      ];
      let expected = scalar_selection(&node_li, &[], ExprId(2), &batch);
      let ir = ExprIr::from_node_li(&node_li);
      let mut actual_batch = batch.clone();
      eval_batch(&ir, ExprId(2), &mut actual_batch, &[], EvalPolicy::PG).expect("batch eval");
      assert_eq!(
        actual_batch.selected().collect::<Vec<_>>(),
        expected,
        "float8 {op:?} {constant}"
      );
    }
  }
}

#[test]
fn float4_comparison_rejects_lossy_constants() {
  let batch = build_float4(&[Some(1.0), Some(16_777_216.0), Some(f32::INFINITY)]);
  let cases = [
    (ExprNode::Float8(1.000_000_01), BinaryOp::Eq, Vec::<usize>::new()),
    (ExprNode::Float8(1.000_000_01), BinaryOp::Lt, vec![0]),
    (ExprNode::Int4(16_777_217), BinaryOp::Eq, Vec::new()),
    (ExprNode::Int4(16_777_217), BinaryOp::Lt, vec![0, 1]),
    (ExprNode::Float8(1e40), BinaryOp::Eq, Vec::new()),
  ];
  for (constant, op, expected) in cases {
    let node_li = [
      ExprNode::Column(0),
      constant,
      ExprNode::Binary {
        op,
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    let ir = ExprIr::from_node_li(&node_li);
    let mut actual_batch = batch.clone();
    eval_batch(&ir, ExprId(2), &mut actual_batch, &[], EvalPolicy::PG).expect("batch eval");
    assert_eq!(
      actual_batch.selected().collect::<Vec<_>>(),
      expected,
      "float4 {op:?}"
    );
    assert_eq!(scalar_selection(&node_li, &[], ExprId(2), &batch), expected);
  }
}

#[test]
fn float_projection_reports_overflow_and_underflow() {
  let float8_block = build_float8(&[Some(1e200); 5]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Float8(1e200),
    ExprNode::Binary {
      op: BinaryOp::Mul,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  assert!(matches!(
    eval_batch_project(&ir, ExprId(2), &float8_block, &[], EvalPolicy::PG),
    Err(anydb_expr::Error::NumericOutOfRange(_))
  ));

  let float8_tail = build_float8(&[Some(1.0), Some(1.0), Some(1.0), Some(1.0), Some(1e200)]);
  assert!(matches!(
    eval_batch_project(&ir, ExprId(2), &float8_tail, &[], EvalPolicy::PG),
    Err(anydb_expr::Error::NumericOutOfRange(_))
  ));

  let underflow_node_li = [
    ExprNode::Column(0),
    ExprNode::Float8(1e-200),
    ExprNode::Binary {
      op: BinaryOp::Mul,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let underflow_ir = ExprIr::from_node_li(&underflow_node_li);
  let float8_underflow = build_float8(&[Some(1e-200); 5]);
  assert!(matches!(
    eval_batch_project(
      &underflow_ir,
      ExprId(2),
      &float8_underflow,
      &[],
      EvalPolicy::PG
    ),
    Err(anydb_expr::Error::NumericOutOfRange(_))
  ));

  let float4_overflow = build_float4(&[Some(3.0e38); 9]);
  let f32_node_li = [
    ExprNode::Column(0),
    ExprNode::Float4(3.0e38),
    ExprNode::Binary {
      op: BinaryOp::Mul,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let f32_ir = ExprIr::from_node_li(&f32_node_li);
  assert!(matches!(
    eval_batch_project(&f32_ir, ExprId(2), &float4_overflow, &[], EvalPolicy::PG),
    Err(anydb_expr::Error::NumericOutOfRange(_))
  ));

  let float4_underflow_node_li = [
    ExprNode::Column(0),
    ExprNode::Float4(1.0e-30),
    ExprNode::Binary {
      op: BinaryOp::Mul,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let f32_underflow_ir = ExprIr::from_node_li(&float4_underflow_node_li);
  let float4_underflow = build_float4(&[Some(1.0e-30); 9]);
  assert!(matches!(
    eval_batch_project(
      &f32_underflow_ir,
      ExprId(2),
      &float4_underflow,
      &[],
      EvalPolicy::PG
    ),
    Err(anydb_expr::Error::NumericOutOfRange(_))
  ));
}

/// Sink used to verify a declined projection writes nothing.
#[derive(Default)]
struct CountSink {
  /// Number of values or nulls appended.
  pushed: usize,
}

impl ColumnSink for CountSink {
  fn push_null(&mut self) -> anydb_expr::Result<()> {
    self.pushed += 1;
    Ok(())
  }

  fn push_i32(&mut self, _value: i32) -> anydb_expr::Result<()> {
    self.pushed += 1;
    Ok(())
  }

  fn push_i64(&mut self, _value: i64) -> anydb_expr::Result<()> {
    self.pushed += 1;
    Ok(())
  }

  fn push_f32(&mut self, _value: f32) -> anydb_expr::Result<()> {
    self.pushed += 1;
    Ok(())
  }

  fn push_f64(&mut self, _value: f64) -> anydb_expr::Result<()> {
    self.pushed += 1;
    Ok(())
  }
}

#[test]
fn owning_lane_projection_falls_back_without_writing() {
  // An owning lane exposes no contiguous slice; the vector projection must
  // decline instead of treating every missing cell as zero.
  let view = OwningView { row_len: 12 };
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
  let mut sink = CountSink::default();
  let handled =
    eval_batch_project_into(&ir, ExprId(2), &view, &[], EvalPolicy::PG, &mut sink).expect("project");
  assert!(!handled);
  assert_eq!(sink.pushed, 0);
}
