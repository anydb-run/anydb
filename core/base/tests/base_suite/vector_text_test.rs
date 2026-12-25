//! Shared bracketed vector text parsing.

use anydb_base::{Error, VectorBracket, parse_vector_text};

#[test]
fn square_brackets_parse_and_normalize_negative_zero() {
  let value_li = parse_vector_text(" [1, -0.0, 2.5] ", VectorBracket::Square).expect("vector");
  assert_eq!(value_li, [1.0, 0.0, 2.5]);
  assert!(value_li[1].is_sign_positive());
}

#[test]
fn round_brackets_are_mariadb_only() {
  assert!(matches!(
    parse_vector_text("(1, 2)", VectorBracket::Square),
    Err(Error::InvalidParameter("vector literal must be bracketed"))
  ));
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
  assert!(matches!(
    parse_vector_text("1, 2", VectorBracket::SquareOrRound),
    Err(Error::InvalidParameter("vector literal must be bracketed"))
  ));
  assert!(matches!(
    parse_vector_text("[1, two]", VectorBracket::SquareOrRound),
    Err(Error::InvalidParameter("vector element is not a number"))
  ));
  for raw in ["[NaN]", "[inf]"] {
    assert!(matches!(
      parse_vector_text(raw, VectorBracket::SquareOrRound),
      Err(Error::NumericNotFinite)
    ));
  }
}
