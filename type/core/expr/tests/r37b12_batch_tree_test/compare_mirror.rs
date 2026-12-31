//! Ordered comparison mirror and float tree-order parity tests.

use super::*;

/// Row-wise query order of every pair in `value_li`, read back from the
/// columnar tree comparison of two `float8` columns.
fn tree_pair_orders(value_li: &[f64]) -> Vec<Ordering> {
  let mut left_li = Vec::with_capacity(value_li.len() * value_li.len());
  let mut right_li = Vec::with_capacity(value_li.len() * value_li.len());
  for &left in value_li {
    for &right in value_li {
      left_li.push(left);
      right_li.push(right);
    }
  }
  let view = TestView::dense(vec![
    TestCol::Float8(left_li, vec![0]),
    TestCol::Float8(right_li, vec![0]),
  ]);
  let mut scratch = BatchScratch::new();
  let run = |op: BinaryOp, scratch: &mut BatchScratch| -> BatchCol {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::Binary {
        op,
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    let ir = ExprIr::from_node_li(&node_li);
    eval_batch_tree(&ir, ExprId(2), &view, &[], EvalPolicy::default(), scratch)
      .expect("tree compare ok")
      .expect("tree compare vec")
  };
  let eq = run(BinaryOp::Eq, &mut scratch);
  let lt = run(BinaryOp::Lt, &mut scratch);
  let gt = run(BinaryOp::Gt, &mut scratch);
  let bool_at = |col: &BatchCol, row: usize| -> bool {
    match batch_row_owned(col, row) {
      OwnedDatum::Bool(value) => value,
      other => panic!("expected bool at row {row}, got {other:?}"),
    }
  };
  (0..view.row_len())
    .map(|row| {
      let hits = [bool_at(&eq, row), bool_at(&lt, row), bool_at(&gt, row)];
      assert_eq!(
        hits.iter().filter(|&&hit| hit).count(),
        1,
        "exactly one of =, <, > must hold at row {row}"
      );
      if hits[0] {
        Ordering::Equal
      } else if hits[1] {
        Ordering::Less
      } else {
        Ordering::Greater
      }
    })
    .collect()
}

#[test]
fn ordered_comparison_mirror_matches_scalar_boundaries() {
  let view = TestView::dense(vec![TestCol::Int4(vec![1, 2, 3], vec![0])]);
  let cases = [
    (BinaryOp::Lt, [true, false, false], [false, false, true]),
    (BinaryOp::Le, [true, true, false], [false, true, true]),
    (BinaryOp::Gt, [false, false, true], [true, false, false]),
    (BinaryOp::Ge, [false, true, true], [true, true, false]),
  ];
  for (op, column_left, literal_left) in cases {
    for (nodes, expected) in [
      (
        [
          ExprNode::Column(0),
          ExprNode::Int4(2),
          ExprNode::Binary {
            op,
            left: ExprId(0),
            right: ExprId(1),
          },
        ],
        column_left,
      ),
      (
        [
          ExprNode::Int4(2),
          ExprNode::Column(0),
          ExprNode::Binary {
            op,
            left: ExprId(0),
            right: ExprId(1),
          },
        ],
        literal_left,
      ),
    ] {
      let ir = ExprIr::from_node_li(&nodes);
      let scalar = scalar_eval(&ir, ExprId(2), &view, &[], EvalPolicy::default());
      let mask = eval_batch_mask(&ir, ExprId(2), &view, &[])
        .expect("mask ok")
        .expect("vectorized");
      for (row, want) in expected.into_iter().enumerate() {
        assert_eq!(
          matches!(scalar[row], OwnedDatum::Bool(true)),
          want,
          "{op:?} scalar row {row}"
        );
        assert_eq!(null_at(&mask, row), want, "{op:?} batch row {row}");
      }
    }
  }
}

/// Columnar tree comparison agrees with PostgreSQL query float order for
/// signed and payload-carrying `NaN`, both infinities and both zeroes.
#[test]
fn float_tree_comparison_follows_query_order() {
  let value_li = [
    f64::NEG_INFINITY,
    -1.5,
    -0.0,
    0.0,
    1.5,
    f64::INFINITY,
    f64::from_bits(0x7ff8_0000_0000_0000),
    -f64::NAN,
    f64::from_bits(0x7ff8_0000_0000_0001),
    f64::from_bits(0xfff0_0000_0000_0007),
  ];
  let order_li = tree_pair_orders(&value_li);
  let width = value_li.len();
  let order_at = |row: usize, col: usize| order_li[row * width + col];
  for (row, &left) in value_li.iter().enumerate() {
    for (col, &right) in value_li.iter().enumerate() {
      let forward = order_at(row, col);
      if left.is_nan() && right.is_nan() {
        assert_eq!(
          forward,
          Ordering::Equal,
          "NaN {:016x} vs {:016x}",
          left.to_bits(),
          right.to_bits()
        );
      } else if left.is_nan() {
        assert_eq!(
          forward,
          Ordering::Greater,
          "NaN {:016x} vs {right}",
          left.to_bits()
        );
      } else if right.is_nan() {
        assert_eq!(
          forward,
          Ordering::Less,
          "{left} vs NaN {:016x}",
          right.to_bits()
        );
      }
      assert_eq!(
        forward.reverse(),
        order_at(col, row),
        "antisymmetry {left} {right}"
      );
      if forward == Ordering::Equal {
        for third in 0..width {
          assert_eq!(
            order_at(row, third),
            order_at(col, third),
            "equality class {left} {right} against row {third}"
          );
        }
      }
    }
  }
  for (left, right) in [(3, 2), (2, 3), (2, 2)] {
    assert_eq!(order_at(left, right), Ordering::Equal, "zero pair");
  }
  for a in 0..width {
    for b in 0..width {
      for c in 0..width {
        if order_at(a, b) != Ordering::Greater && order_at(b, c) != Ordering::Greater {
          assert_ne!(
            order_at(a, c),
            Ordering::Greater,
            "transitivity {:016x} {:016x} {:016x}",
            value_li[a].to_bits(),
            value_li[b].to_bits(),
            value_li[c].to_bits()
          );
        }
      }
    }
  }
}
