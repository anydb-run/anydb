//! MariaDB arithmetic, `ENUM`/`SET`, `YEAR`, fractional precision, `VECTOR`
//! and JSON helper semantics.

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{
  EvalCtx, ExprId, ExprIr, ExprNode, FuncId, Result, eval_row,
  mariadb::{
    arith::{MariaDbDifference, check_integer_range, integer_divide, unsigned_subtract},
    enum_set::{enum_index, enum_text, set_index_li, set_mask, set_text},
    fsp::{round_micros, split_micros, validate_fsp},
    json,
    vector::{parse_literal, to_text},
    year::{year, year_text},
  },
};
use anydb_sql_dialect::MariaDbInt;

#[test]
fn unsigned_subtraction_wraps_or_moves_to_the_signed_domain() -> Result<()> {
  assert_eq!(
    unsigned_subtract(1, 2, 8, false)?,
    MariaDbDifference::Unsigned(255)
  );
  assert_eq!(
    unsigned_subtract(1, 2, 8, true)?,
    MariaDbDifference::Signed(-1)
  );
  assert_eq!(
    unsigned_subtract(5, 2, 16, false)?,
    MariaDbDifference::Unsigned(3)
  );
  assert!(unsigned_subtract(1, 2, 0, false).is_err());
  assert!(unsigned_subtract(1, 2, 65, false).is_err());

  // Storing the signed result into an unsigned column is the underflow error
  // that `NO_UNSIGNED_SUBTRACTION` moves from wrapping to a range check.
  let MariaDbDifference::Signed(value) = unsigned_subtract(1, 2, 8, true)? else {
    panic!("expected a signed result");
  };
  assert!(check_integer_range(MariaDbInt::Tiny, true, value).is_err());
  Ok(())
}

#[test]
fn mediumint_and_unsigned_ranges_reject_out_of_range_values() {
  let medium = MariaDbInt::Medium;
  assert!(check_integer_range(medium, false, 8_388_607).is_ok());
  assert!(check_integer_range(medium, false, 8_388_608).is_err());
  assert!(check_integer_range(medium, true, 16_777_215).is_ok());
  assert!(check_integer_range(medium, true, 16_777_216).is_err());
  assert!(check_integer_range(medium, true, -1).is_err());
}

#[test]
fn integer_division_yields_decimal_instead_of_truncating() -> Result<()> {
  let half = integer_divide(1, 2)?;
  assert_eq!(half.to_f64_lossy(), Some(0.5));
  let two_and_half = integer_divide(5, 2)?;
  assert_eq!(two_and_half.to_f64_lossy(), Some(2.5));
  let third = integer_divide(1, 3)?;
  let rounded = third.to_f64_lossy().expect("finite decimal");
  assert!((rounded - 0.3333).abs() < 1e-9, "unexpected {rounded}");
  assert!(integer_divide(1, 0).is_err());
  Ok(())
}

#[test]
fn enum_and_set_round_trip_through_index_and_bitmask() -> Result<()> {
  let member_li = ["red", "green", "blue"];
  assert_eq!(enum_index(&member_li, "green")?, 2);
  assert_eq!(enum_index(&member_li, "RED")?, 1);
  assert_eq!(enum_index(&member_li, "Blue")?, 3);
  assert!(enum_index(&member_li, "pink").is_err());
  assert_eq!(enum_text(&member_li, 3)?, "blue");
  assert!(enum_text(&member_li, 0).is_err());
  assert!(enum_text(&member_li, 4).is_err());

  let mask = set_mask(&member_li, "blue, red")?;
  assert_eq!(mask, 0b101);
  assert_eq!(set_mask(&member_li, "RED,BLUE")?, 0b101);
  assert_eq!(set_mask(&member_li, "")?, 0);
  assert!(set_mask(&member_li, "pink").is_err());
  assert_eq!(set_text(&member_li, mask)?, "red,blue");
  assert_eq!(set_index_li(&member_li, mask)?, vec![1_u16, 3]);
  assert!(set_text(&member_li, 1 << 3).is_err());
  assert!(set_index_li(&member_li, 1 << 3).is_err());
  Ok(())
}

#[test]
fn enum_and_set_reject_case_insensitive_duplicate_members() {
  assert!(enum_index(&["red", "RED"], "red").is_err());
  assert!(enum_text(&["red", "RED"], 1).is_err());
  assert!(set_mask(&["red", "RED"], "red").is_err());
  assert!(set_text(&["red", "RED"], 0).is_err());
  assert!(set_index_li(&["red", "RED"], 1).is_err());
}

#[test]
fn set_rejects_more_than_64_members_at_runtime() {
  let member_li: Vec<String> = (0..65).map(|index| format!("m{index}")).collect();
  let ref_li: Vec<&str> = member_li.iter().map(String::as_str).collect();
  assert!(set_mask(&ref_li, "m0").is_err());
  assert!(set_text(&ref_li, 0).is_err());
  assert!(set_index_li(&ref_li, 1).is_err());
}

#[test]
fn year_normalizes_two_digit_and_four_digit_inputs() {
  assert_eq!(year(2024).ok(), Some(2024));
  assert_eq!(year(0).ok(), Some(0));
  assert_eq!(year(69).ok(), Some(2069));
  assert_eq!(year(70).ok(), Some(1970));
  assert!(year(1900).is_err());
  assert!(year(2156).is_err());
  assert_eq!(year_text("99").ok(), Some(1999));
  assert_eq!(year_text("0000").ok(), Some(0));
  assert_eq!(year_text("1901").ok(), Some(1901));
  assert_eq!(year_text("2155").ok(), Some(2155));
  assert!(year_text("0001").is_err());
  assert!(year_text("0099").is_err());
  assert!(year_text("1900").is_err());
  assert!(year_text("2156").is_err());
  assert!(year_text("19x1").is_err());
}

#[test]
fn fractional_seconds_precision_accepts_zero_to_six() {
  for fsp in 0..=6 {
    assert_eq!(validate_fsp(fsp).ok(), Some(fsp as u8));
  }
  assert!(validate_fsp(7).is_err());
  assert_eq!(round_micros(1_234_567, 3).ok(), Some(1_235_000));
  assert_eq!(round_micros(1_234_499, 3).ok(), Some(1_234_000));
  assert_eq!(round_micros(1_234_500, 3).ok(), Some(1_235_000));
  assert_eq!(round_micros(-1_234_500, 3).ok(), Some(-1_235_000));
  assert_eq!(round_micros(1_234_567, 0).ok(), Some(1_000_000));
  assert_eq!(split_micros(1_234_567), (1, 234_567));
}

#[test]
fn vector_literals_reject_non_finite_and_unbracketed_input() -> Result<()> {
  assert_eq!(parse_literal("[1, 2.5, -0]")?, [1.0, 2.5, 0.0]);
  assert_eq!(parse_literal("(3,4)")?, [3.0, 4.0]);
  assert!(parse_literal("[NaN]").is_err());
  assert!(parse_literal("[inf]").is_err());
  assert!(parse_literal("[]").is_err());
  assert!(parse_literal("()").is_err());
  assert!(parse_literal("1,2").is_err());
  assert_eq!(to_text(&[1.0, -2.5]), "[1.0,-2.5]");
  Ok(())
}

#[test]
fn json_helpers_validate_type_and_unquote() -> Result<()> {
  assert!(json::is_valid(r#"{"a":1}"#));
  assert!(!json::is_valid("{"));
  assert_eq!(json::type_name(r#"{"a":1}"#)?, "OBJECT");
  assert_eq!(json::type_name("[1,2]")?, "ARRAY");
  assert_eq!(json::type_name("\"text\"")?, "STRING");
  assert_eq!(json::type_name("42")?, "INTEGER");
  assert_eq!(json::type_name("-7")?, "INTEGER");
  assert_eq!(json::type_name("1.5")?, "DOUBLE");
  assert_eq!(json::type_name("42.0")?, "DOUBLE");
  assert_eq!(json::unquote("\"a\\nb\"")?, "a\nb");
  assert_eq!(json::unquote("42")?, "42");
  assert!(json::unquote("{").is_err());
  Ok(())
}

/// Evaluates one built-in over text columns.
fn eval_text_fn(id: FuncId, text_li: &[&str]) -> Result<OwnedDatum> {
  let col_li: Vec<Datum<'_>> = text_li.iter().map(|text| Datum::Text(text)).collect();
  let ctx = EvalCtx::new(&col_li, &[]);
  let mut node_li = Vec::with_capacity(text_li.len() + 1);
  let mut arg_li = Vec::with_capacity(text_li.len());
  for index in 0..text_li.len() {
    node_li.push(ExprNode::Column(index as u32));
    arg_li.push(ExprId(index as u32));
  }
  node_li.push(ExprNode::FuncCall {
    id,
    arg_li: 0..text_li.len() as u32,
  });
  let ir = ExprIr::new(&node_li, &arg_li);
  Ok(eval_row(&ir, ExprId(text_li.len() as u32), &ctx)?.into_owned())
}

#[test]
fn maria_db_vector_builtins_resolve_and_evaluate() -> Result<()> {
  assert_eq!(
    FuncId::from_name("vec_distance_cosine"),
    Some(FuncId::VecDistanceCosine)
  );
  assert_eq!(
    FuncId::from_name("vec_distance_euclidean"),
    Some(FuncId::VecDistanceEuclidean)
  );
  assert_eq!(
    FuncId::from_name("vec_from_text"),
    Some(FuncId::VecFromText)
  );
  assert_eq!(FuncId::from_name("vec_to_text"), Some(FuncId::VecToText));

  let from_text = eval_text_fn(FuncId::VecFromText, &["[3,4]"])?;
  let OwnedDatum::Vector(value_li) = from_text else {
    panic!("expected a vector result");
  };
  assert_eq!(value_li, [3.0, 4.0]);

  let col_li = [Datum::Vector(&[3.0, 4.0])];
  let ctx = EvalCtx::new(&col_li, &[]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::VecToText,
      arg_li: 0..1,
    },
  ];
  let ir = ExprIr::new(&node_li, &[ExprId(0)]);
  let text = eval_row(&ir, ExprId(1), &ctx)?.into_owned();
  assert_eq!(text, OwnedDatum::Text("[3.0,4.0]".into()));
  Ok(())
}

/// Evaluates one binary vector built-in over two vector columns.
fn eval_vector_fn(id: FuncId, left: &[f32], right: &[f32]) -> Result<OwnedDatum> {
  let col_li = [Datum::Vector(left), Datum::Vector(right)];
  let ctx = EvalCtx::new(&col_li, &[]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::FuncCall { id, arg_li: 0..2 },
  ];
  let ir = ExprIr::new(&node_li, &[ExprId(0), ExprId(1)]);
  Ok(eval_row(&ir, ExprId(2), &ctx)?.into_owned())
}

#[test]
fn maria_db_vector_distances_handle_zero_norm_vectors() -> Result<()> {
  assert_eq!(
    eval_vector_fn(FuncId::VecDistanceCosine, &[1.0, 0.0], &[1.0, 0.0])?,
    OwnedDatum::Float8(0.0)
  );
  assert_eq!(
    eval_vector_fn(FuncId::VecDistanceCosine, &[0.0, 0.0], &[1.0, 0.0])?,
    OwnedDatum::Null
  );
  assert_eq!(
    eval_vector_fn(FuncId::VecDistanceCosine, &[1.0, 0.0], &[0.0, 0.0])?,
    OwnedDatum::Null
  );
  assert_eq!(
    eval_vector_fn(FuncId::VecDistanceEuclidean, &[0.0, 0.0], &[3.0, 4.0])?,
    OwnedDatum::Float8(5.0)
  );
  // PostgreSQL keeps the raw cosine result, including `NaN`.
  let OwnedDatum::Float8(pg_value) =
    eval_vector_fn(FuncId::VecCosineDistance, &[0.0, 0.0], &[1.0, 0.0])?
  else {
    panic!("expected a float result");
  };
  assert!(pg_value.is_nan());
  Ok(())
}
