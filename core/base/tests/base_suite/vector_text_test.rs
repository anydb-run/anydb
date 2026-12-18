//! Shared bracketed vector text parsing.

use anydb_base::{VectorBracket, parse_vector_text};

#[test]
fn square_brackets_parse_and_normalize_negative_zero() {
  let value_li = parse_vector_text(" [1, -0.0, 2.5] ", VectorBracket::Square).expect("vector");
  assert_eq!(value_li, [1.0, 0.0, 2.5]);
  assert!(value_li[1].is_sign_positive());
}

#[test]
fn round_brackets_are_mariadb_only() {
  assert!(parse_vector_text("(1, 2)", VectorBracket::Square).is_err());
  assert_eq!(
    parse_vector_text("(1, 2)", VectorBracket::SquareOrRound).expect("vector"),
    [1.0, 2.0]
  );
}

#[test]
fn empty_and_malformed_literals_are_rejected_or_empty() {
  assert!(
    parse_vector_text("[]", VectorBracket::Square)
      .expect("empty vector")
      .is_empty()
  );
  for raw in ["1, 2", "[1, two]", "[NaN]", "[inf]"] {
    assert!(parse_vector_text(raw, VectorBracket::SquareOrRound).is_err());
  }
}
