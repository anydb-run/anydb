//! Columnar `eval_batch_mask` and `eval_batch_project_into` must agree with
//! single-row `eval_row` exactly.

use anydb_base::{ColumnView, Datum};
use anydb_expr::{
  BinaryOp, Error, EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, eval_batch_mask,
  eval_batch_project_into, eval_row,
};
use proptest::prelude::*;

mod view;

use self::view::{
  CountSink, OwnedSink, OwningView, build_float4, build_float8, build_i32, build_i64_pair,
  eval_project_checked, eval_rows, mask_to_rows, operator, scalar_selection,
};

proptest! {
  #![proptest_config(ProptestConfig::with_cases(256))]

  #[test]
  fn simd_filter_matches_row_evaluator(
    row_li in prop::collection::vec(prop::option::of(any::<i32>()), 0..96),
    constant in any::<i32>(),
    op_index in 0_u8..6,
  ) {
    let view = build_i32(&row_li);
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Int4(constant),
      ExprNode::Binary {
        op: operator(op_index),
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    let expected = scalar_selection(&node_li, &[], ExprId(2), &view);
    let ir = ExprIr::from_node_li(&node_li);
    let mask = eval_batch_mask(&ir, ExprId(2), &view, &[])
      .expect("batch eval")
      .expect("simd mask");
    prop_assert_eq!(mask_to_rows(&mask, view.row_len()), expected);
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
    let view = build_i64_pair(&left, &right);
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::Binary {
        op: operator(op_index),
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    let expected = scalar_selection(&node_li, &[], ExprId(2), &view);
    let ir = ExprIr::from_node_li(&node_li);
    let mask = eval_batch_mask(&ir, ExprId(2), &view, &[])
      .expect("batch eval")
      .expect("simd mask");
    prop_assert_eq!(mask_to_rows(&mask, view.row_len()), expected);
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
    let view = build_i32(&row_li);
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
    let expected = scalar_selection(&node_li, &[], ExprId(5), &view);
    let ir = ExprIr::from_node_li(&node_li);
    let mask = eval_batch_mask(&ir, ExprId(5), &view, &[])
      .expect("batch eval")
      .expect("simd mask");
    prop_assert_eq!(mask_to_rows(&mask, view.row_len()), expected);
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
    let view = build_i32(&row_li);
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
    for row in 0..view.row_len() {
      let col_li = [view.get(row, 0)];
      let ctx = EvalCtx::new(&col_li, &[]);
      match eval_row(&ir, ExprId(2), &ctx) {
        Ok(value) => expected.push(value.into_owned()),
        Err(_) => {
          scalar_failed = true;
          break;
        }
      }
    }
    let mut sink = OwnedSink::default();
    let actual = eval_batch_project_into(&ir, ExprId(2), &view, &[], EvalPolicy::PG, &mut sink);
    if scalar_failed {
      prop_assert!(matches!(actual, Err(Error::NumericOutOfRange(_))));
    } else {
      prop_assert!(actual.expect("projection"));
      prop_assert_eq!(sink.value_li, expected);
    }
  }
}

#[test]
fn projection_checks_overflow() {
  let view = build_i32(&[Some(i32::MAX), Some(1)]);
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
  let mut sink = OwnedSink::default();
  assert!(matches!(
    eval_batch_project_into(&ir, ExprId(2), &view, &[], EvalPolicy::PG, &mut sink),
    Err(Error::NumericOutOfRange(_))
  ));
}

#[test]
fn null_constant_selects_nothing_or_declines() {
  let view = build_i32(&[Some(1_i32), Some(2)]);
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
  if let Some(mask) = eval_batch_mask(&ir, ExprId(2), &view, &[]).expect("mask") {
    assert_eq!(mask_to_rows(&mask, view.row_len()), Vec::<usize>::new());
  }
}

#[test]
fn wide_constant_declines_or_matches_scalar() {
  let view = build_i32(&[Some(-5_i32), Some(0), Some(5)]);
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
  let expected = scalar_selection(&node_li, &[], ExprId(2), &view);
  if let Some(mask) = eval_batch_mask(&ir, ExprId(2), &view, &[]).expect("mask") {
    assert_eq!(mask_to_rows(&mask, view.row_len()), expected);
  }
}

#[test]
fn boolean_combination_preserves_selection() {
  let view = build_i32(&[Some(1_i32), Some(5), None, Some(9), Some(10), Some(20)]);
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
  let expected = scalar_selection(&node_li, &[], ExprId(5), &view);
  let ir = ExprIr::from_node_li(&node_li);
  let mask = eval_batch_mask(&ir, ExprId(5), &view, &[])
    .expect("batch eval")
    .expect("simd mask");
  assert_eq!(mask_to_rows(&mask, view.row_len()), expected);
  assert_eq!(expected, vec![0, 1, 3]);
}

#[test]
fn sparse_selection_maps_logical_rows() {
  let view = build_i32(&[Some(1_i32), Some(5), Some(9)]).with_selection(vec![1]);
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
  let mask = eval_batch_mask(&ir, ExprId(2), &view, &[])
    .expect("batch eval")
    .expect("simd mask");
  assert_eq!(mask_to_rows(&mask, view.row_len()), vec![0]);
}

#[test]
fn projection_returns_owning_value() {
  let view = build_i32(&[Some(2_i32), None, Some(4)]);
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
  let out = eval_project_checked(&ir, ExprId(2), &view).expect("project");
  assert_eq!(out[0].as_datum(), Datum::Int4(12));
  assert_eq!(out[1].as_datum(), Datum::Null);
  assert_eq!(out[2].as_datum(), Datum::Int4(14));
}

proptest! {
  #![proptest_config(ProptestConfig::with_cases(128))]

  #[test]
  fn negated_comparison_never_turns_null_into_true(
    row_li in prop::collection::vec(prop::option::of(any::<i32>()), 0..64),
    constant in any::<i32>(),
    op_index in 0_u8..6,
  ) {
    let view = build_i32(&row_li);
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
    let expected = scalar_selection(&node_li, &[], ExprId(3), &view);
    let ir = ExprIr::from_node_li(&node_li);
    if let Some(mask) = eval_batch_mask(&ir, ExprId(3), &view, &[]).expect("mask") {
      prop_assert_eq!(mask_to_rows(&mask, view.row_len()), expected);
    }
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
    let view = build_i32(&row_li);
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
    let expected = scalar_selection(&node_li, &[], ExprId(6), &view);
    let ir = ExprIr::from_node_li(&node_li);
    if let Some(mask) = eval_batch_mask(&ir, ExprId(6), &view, &[]).expect("mask") {
      prop_assert_eq!(mask_to_rows(&mask, view.row_len()), expected);
    }
  }
}

#[test]
fn simd_float_projection_matches_row_evaluator() {
  let float4 = build_float4(&[Some(1.5_f32), None, Some(-2.0), Some(0.0), Some(3.25)]);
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
  assert_eq!(
    eval_project_checked(&ir, ExprId(2), &float4).expect("projection"),
    eval_rows(&ir, ExprId(2), &float4)
  );

  let float8 = build_float8(&[Some(0.5_f64), Some(4.0), None, Some(-8.0)]);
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
  assert_eq!(
    eval_project_checked(&ir, ExprId(2), &float8).expect("projection"),
    eval_rows(&ir, ExprId(2), &float8)
  );
}

#[test]
fn negated_like_keeps_null_rows_unknown() {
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
    eval_batch_mask(&ir, ExprId(2), &view, &[]).expect("mask"),
    None
  );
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
  let view = build_float4(&[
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
      let expected = scalar_selection(&node_li, &[], ExprId(2), &view);
      let ir = ExprIr::from_node_li(&node_li);
      let mask = eval_batch_mask(&ir, ExprId(2), &view, &[])
        .expect("batch eval")
        .expect("simd mask");
      assert_eq!(
        mask_to_rows(&mask, view.row_len()),
        expected,
        "float4 {op:?} {constant}"
      );
    }
  }
}

#[test]
fn float8_comparison_matches_scalar_nan_order() {
  let view = build_float8(&[
    Some(f64::NAN),
    Some(f64::INFINITY),
    Some(f64::NEG_INFINITY),
    Some(-0.0),
    Some(0.0),
    Some(f64::NAN),
    Some(f64::NEG_INFINITY),
  ]);
  for constant in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 0.0, -0.0, 1.0] {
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
      let expected = scalar_selection(&node_li, &[], ExprId(2), &view);
      let ir = ExprIr::from_node_li(&node_li);
      let mask = eval_batch_mask(&ir, ExprId(2), &view, &[])
        .expect("batch eval")
        .expect("simd mask");
      assert_eq!(
        mask_to_rows(&mask, view.row_len()),
        expected,
        "float8 {op:?} {constant}"
      );
    }
  }
}

#[test]
fn float4_comparison_rejects_lossy_constants() {
  let view = build_float4(&[Some(1.0), Some(16_777_216.0), Some(f32::INFINITY)]);
  let cases = [
    (
      ExprNode::Float8(1.000_000_01),
      BinaryOp::Eq,
      Vec::<usize>::new(),
    ),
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
    if let Some(mask) = eval_batch_mask(&ir, ExprId(2), &view, &[]).expect("mask") {
      assert_eq!(
        mask_to_rows(&mask, view.row_len()),
        expected,
        "float4 {op:?}"
      );
    }
    assert_eq!(scalar_selection(&node_li, &[], ExprId(2), &view), expected);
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
    eval_project_checked(&ir, ExprId(2), &float8_block),
    Err(anydb_expr::Error::NumericOutOfRange(_))
  ));

  let float8_tail = build_float8(&[Some(1.0), Some(1.0), Some(1.0), Some(1.0), Some(1e200)]);
  assert!(matches!(
    eval_project_checked(&ir, ExprId(2), &float8_tail),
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
    eval_project_checked(&underflow_ir, ExprId(2), &float8_underflow),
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
    eval_project_checked(&f32_ir, ExprId(2), &float4_overflow),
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
    eval_project_checked(&f32_underflow_ir, ExprId(2), &float4_underflow),
    Err(anydb_expr::Error::NumericOutOfRange(_))
  ));
}

#[test]
fn owning_lane_projection_falls_back_without_writing() {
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
  let handled = eval_batch_project_into(&ir, ExprId(2), &view, &[], EvalPolicy::PG, &mut sink)
    .expect("project");
  assert!(!handled);
  assert_eq!(sink.pushed, 0);
}
