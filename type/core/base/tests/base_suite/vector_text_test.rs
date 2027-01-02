//! Shared bracketed vector text parsing.

use anydb_base::{Error, SqlArray, SqlArrayBuilder, VectorBracket, parse_vector_text};
use anydb_spi_type::SqlType;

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

#[test]
fn vector_array_ordering_keeps_strict_total_order_with_corrupt_bytes() {
  let build_raw_vec = |payload: &[u8]| -> SqlArray {
    let mut b = SqlArrayBuilder::with_capacity(SqlType::Vector, 1, false, payload.len()).unwrap();
    b.push_varlen_bytes(payload).unwrap();
    b.finish().unwrap()
  };
  let neg = build_raw_vec(&(-1.0_f32).to_le_bytes());
  let pos = build_raw_vec(&(1.0_f32).to_le_bytes());
  let mal = build_raw_vec(&[0x00, 0x00, 0x80, 0x40, 0x00]);
  assert!(mal < neg);
  assert!(neg < pos);
  assert!(mal < pos);
}
