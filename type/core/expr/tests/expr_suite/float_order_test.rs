//! Query float ordering shared by the scalar, columnar and executor paths.
//!
//! Every `NaN` compares equal to every other `NaN` whatever its sign or
//! payload, `NaN` sorts above `+Infinity`, and the two zeroes compare equal.
//! A bitwise total order would answer both groups differently, so the pair
//! table below is what separates query semantics from physical key encoding.

use core::cmp::Ordering;

use anydb_base::OwnedDatum;
use anydb_expr::{BinaryOp, EvalCtx, ExprId, ExprIr, ExprNode, eval_row, float_ordering};

/// Negatives, zeroes, infinities and `NaN` values with distinct signs and
/// payloads; a bitwise order keeps all ten entries distinct.
fn special_values() -> Vec<f64> {
  vec![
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
  ]
}

/// Checks the query order invariants of one comparison path.
fn check_query_order(path: &str, ord: impl Fn(f64, f64) -> Ordering) {
  let value_li = special_values();
  for &left in &value_li {
    for &right in &value_li {
      let forward = ord(left, right);
      if left.is_nan() && right.is_nan() {
        assert_eq!(
          forward,
          Ordering::Equal,
          "{path}: NaN {:016x} vs {:016x}",
          left.to_bits(),
          right.to_bits()
        );
      } else if left.is_nan() {
        assert_eq!(
          forward,
          Ordering::Greater,
          "{path}: NaN {:016x} vs {right}",
          left.to_bits()
        );
      } else if right.is_nan() {
        assert_eq!(
          forward,
          Ordering::Less,
          "{path}: {left} vs NaN {:016x}",
          right.to_bits()
        );
      }
      assert_eq!(
        forward.reverse(),
        ord(right, left),
        "{path}: antisymmetry {left} {right}"
      );
      if forward == Ordering::Equal {
        for &third in &value_li {
          assert_eq!(
            ord(left, third),
            ord(right, third),
            "{path}: equality class {left} {right} against {third}"
          );
        }
      }
    }
  }
  for (left, right) in [(-0.0, 0.0), (0.0, -0.0), (-0.0, -0.0)] {
    assert_eq!(
      ord(left, right),
      Ordering::Equal,
      "{path}: zero {left} vs {right}"
    );
  }
  for &a in &value_li {
    for &b in &value_li {
      for &c in &value_li {
        let ab = ord(a, b);
        let bc = ord(b, c);
        if ab != Ordering::Greater && bc != Ordering::Greater {
          assert_ne!(
            ord(a, c),
            Ordering::Greater,
            "{path}: transitivity {:016x} {:016x} {:016x}",
            a.to_bits(),
            b.to_bits(),
            c.to_bits()
          );
        }
      }
    }
  }
}

/// Orders two floats through the scalar predicate evaluator.
fn scalar_order(left: f64, right: f64) -> Ordering {
  let eval = |op: BinaryOp| -> bool {
    let node_li = [
      ExprNode::Float8(left),
      ExprNode::Float8(right),
      ExprNode::Binary {
        op,
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    let ir = ExprIr::from_node_li(&node_li);
    let ctx = EvalCtx::new(&[], &[]);
    match eval_row(&ir, ExprId(2), &ctx)
      .expect("scalar compare")
      .into_owned()
    {
      OwnedDatum::Bool(value) => value,
      other => panic!("expected bool, got {other:?}"),
    }
  };
  if eval(BinaryOp::Eq) {
    Ordering::Equal
  } else if eval(BinaryOp::Lt) {
    Ordering::Less
  } else {
    assert!(eval(BinaryOp::Gt), "{left} and {right} are unordered");
    Ordering::Greater
  }
}

#[test]
fn shared_float_ordering_is_a_query_order() {
  check_query_order("shared", float_ordering);
}

#[test]
fn scalar_predicates_follow_shared_float_ordering() {
  check_query_order("scalar", scalar_order);
}

#[test]
fn scalar_float4_predicates_equate_signed_nan() {
  let eval = |left: f32, right: f32, op: BinaryOp| -> bool {
    let node_li = [
      ExprNode::Float4(left),
      ExprNode::Float4(right),
      ExprNode::Binary {
        op,
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    let ir = ExprIr::from_node_li(&node_li);
    let ctx = EvalCtx::new(&[], &[]);
    match eval_row(&ir, ExprId(2), &ctx)
      .expect("scalar compare")
      .into_owned()
    {
      OwnedDatum::Bool(value) => value,
      other => panic!("expected bool, got {other:?}"),
    }
  };
  let payload_nan = f32::from_bits(0x7fc0_0001);
  assert!(eval(f32::NAN, -f32::NAN, BinaryOp::Eq));
  assert!(eval(f32::NAN, payload_nan, BinaryOp::Eq));
  assert!(eval(payload_nan, f32::INFINITY, BinaryOp::Gt));
  assert!(eval(-0.0, 0.0, BinaryOp::Eq));
  assert!(eval(-0.0, f32::MIN_POSITIVE, BinaryOp::Lt));
}
