//! Regression tests for `BinaryOp::flip_ordering`.

use anydb_expr::BinaryOp;

#[test]
fn flip_ordering_swaps_only_ordered_comparisons() {
  let ordered = [
    (BinaryOp::Lt, BinaryOp::Gt),
    (BinaryOp::Le, BinaryOp::Ge),
    (BinaryOp::Gt, BinaryOp::Lt),
    (BinaryOp::Ge, BinaryOp::Le),
  ];
  for (op, flipped) in ordered {
    assert_eq!(op.flip_ordering(), flipped);
    assert_eq!(flipped.flip_ordering(), op);
  }
  let unchanged = [
    BinaryOp::Add,
    BinaryOp::Eq,
    BinaryOp::Ne,
    BinaryOp::Like,
    BinaryOp::LikeInsensitive,
    BinaryOp::SimilarTo,
    BinaryOp::RegexMatch,
    BinaryOp::RegexMatchInsensitive,
  ];
  for op in unchanged {
    assert_eq!(op.flip_ordering(), op);
  }
}
