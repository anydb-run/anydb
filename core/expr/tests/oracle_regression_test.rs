//! Oracle scalar regressions: conversion, string, regex and proximity edge
//! cases.

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{
  BinaryOp, Error, EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, Result, eval_row,
};

/// Evaluates one expression under the Oracle expression policy.
fn eval_expr(node_li: &[ExprNode], arg_li: &[ExprId], root: usize) -> Result<OwnedDatum> {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(&[], &[]).with_policy(EvalPolicy::ORACLE);
  eval_row(&ir, ExprId(u32::try_from(root).unwrap_or(0)), &ctx).map(Datum::into_owned)
}

/// Evaluates one built-in with leaf literal arguments.
fn eval_args(id: FuncId, arg_li: &[ExprNode]) -> Result<OwnedDatum> {
  let mut node_li = arg_li.to_vec();
  let root = node_li.len();
  node_li.push(ExprNode::FuncCall {
    id,
    arg_li: 0..u32::try_from(arg_li.len()).unwrap_or(0),
  });
  let arg_id_li: Vec<ExprId> = (0..arg_li.len())
    .map(|index| ExprId(u32::try_from(index).unwrap_or(0)))
    .collect();
  eval_expr(&node_li, &arg_id_li, root)
}

fn text_of(datum: &OwnedDatum) -> &str {
  datum.as_datum().as_text().expect("text result")
}

/// Reads the timestamp text produced by `TO_TIMESTAMP`.
fn timestamp_text(source: &'static str, format: &'static str) -> String {
  match eval_args(
    FuncId::OracleToTimestamp,
    &[ExprNode::Text(source), ExprNode::Text(format)],
  )
  .unwrap()
  {
    OwnedDatum::Timestamp(stamp) => stamp.to_string(),
    other => panic!("expected a timestamp: {other:?}"),
  }
}

#[test]
fn fractional_seconds_and_timezone_offsets() {
  for format in [
    "YYYY-MM-DD HH24:MI:SS.FF7",
    "YYYY-MM-DD HH24:MI:SS.FF8",
    "YYYY-MM-DD HH24:MI:SS.FF9",
  ] {
    assert_eq!(
      timestamp_text("2024-01-15 13:45:30.123456789", format),
      "2024-01-15T13:45:30.123456Z",
      "{format}"
    );
  }
  assert_eq!(
    timestamp_text(
      "2024-01-15 13:45:30 +05:30",
      "YYYY-MM-DD HH24:MI:SS TZH:TZM"
    ),
    "2024-01-15T08:15:30Z"
  );
  // Out-of-range clock fields are rejected instead of rolling over.
  assert!(
    eval_args(
      FuncId::OracleToTimestamp,
      &[
        ExprNode::Text("2024-01-15 24:00:00"),
        ExprNode::Text("YYYY-MM-DD HH24:MI:SS"),
      ],
    )
    .is_err()
  );
}

#[test]
fn two_digit_year_templates() {
  assert_eq!(
    timestamp_text("49-01-01", "YY-MM-DD"),
    "2049-01-01T00:00:00Z"
  );
  assert_eq!(
    timestamp_text("50-01-01", "YY-MM-DD"),
    "2050-01-01T00:00:00Z"
  );
  assert_eq!(
    timestamp_text("50-01-01", "RR-MM-DD"),
    "1950-01-01T00:00:00Z"
  );
}

#[test]
fn numeric_zero_and_mask_prefix() {
  assert_eq!(
    text_of(
      &eval_args(
        FuncId::OracleToChar,
        &[ExprNode::Int4(0), ExprNode::Text("FM999")],
      )
      .unwrap()
    ),
    "0"
  );
  assert_eq!(
    text_of(
      &eval_args(
        FuncId::OracleToChar,
        &[ExprNode::Int4(0), ExprNode::Text("9999")],
      )
      .unwrap()
    ),
    "    0"
  );
  let number = eval_args(
    FuncId::OracleToNumber,
    &[ExprNode::Text("42"), ExprNode::Text("FM999")],
  )
  .unwrap();
  let Datum::Numeric(value) = number.as_datum() else {
    panic!("expected numeric");
  };
  assert_eq!(value.to_f64_lossy(), Some(42.0));
  // A huge fractional mask stays bounded instead of allocating its width.
  assert!(
    eval_args(
      FuncId::OracleToChar,
      &[
        ExprNode::Int4(1),
        ExprNode::Text("999999999999999999999999.999999999999999999999999999999"),
      ],
    )
    .is_ok()
  );
}

#[test]
fn instr_counts_overlapping_occurrences() {
  // Oracle counts overlapping matches in both search directions.
  assert_eq!(
    eval_args(
      FuncId::Instr,
      &[
        ExprNode::Text("aaaa"),
        ExprNode::Text("aa"),
        ExprNode::Int4(1),
        ExprNode::Int4(2),
      ],
    )
    .unwrap(),
    OwnedDatum::Int4(2)
  );
  assert_eq!(
    eval_args(
      FuncId::Instr,
      &[
        ExprNode::Text("aaaa"),
        ExprNode::Text("aa"),
        ExprNode::Int4(-1),
        ExprNode::Int4(2),
      ],
    )
    .unwrap(),
    OwnedDatum::Int4(2)
  );
}

#[test]
fn instr_negative_position_and_substr_bounds() {
  assert_eq!(
    eval_args(
      FuncId::Instr,
      &[
        ExprNode::Text("abcab"),
        ExprNode::Text("ab"),
        ExprNode::Int4(-2),
      ],
    )
    .unwrap(),
    OwnedDatum::Int4(4)
  );
  assert_eq!(
    eval_args(
      FuncId::Instr,
      &[
        ExprNode::Text("xyzabc"),
        ExprNode::Text("abc"),
        ExprNode::Int4(-3),
      ],
    )
    .unwrap(),
    OwnedDatum::Int4(4)
  );
  assert_eq!(
    eval_args(
      FuncId::OracleSubstr,
      &[
        ExprNode::Text("abc"),
        ExprNode::Int4(-10),
        ExprNode::Int4(2),
      ],
    )
    .unwrap(),
    OwnedDatum::Null
  );
}

#[test]
fn regexp_null_and_position_semantics() {
  // Required arguments and positional `NULL`s propagate as `NULL`.
  assert_eq!(
    eval_args(
      FuncId::OracleRegexpLike,
      &[ExprNode::Null, ExprNode::Text("a")],
    )
    .unwrap(),
    OwnedDatum::Null
  );
  assert_eq!(
    eval_args(
      FuncId::RegexpSubstr,
      &[ExprNode::Text("abc"), ExprNode::Text("a"), ExprNode::Null,],
    )
    .unwrap(),
    OwnedDatum::Null
  );
  // `NULL` flags behave like the empty flag string.
  assert_eq!(
    eval_args(
      FuncId::OracleRegexpLike,
      &[ExprNode::Text("Abc"), ExprNode::Text("^a"), ExprNode::Null,],
    )
    .unwrap(),
    OwnedDatum::Bool(false)
  );
  // A missing replacement drops the match.
  assert_eq!(
    text_of(
      &eval_args(
        FuncId::OracleRegexpReplace,
        &[ExprNode::Text("a1b2"), ExprNode::Text("[0-9]")],
      )
      .unwrap()
    ),
    "ab"
  );
  // `pos` starts matching exactly at the requested character.
  assert_eq!(
    text_of(
      &eval_args(
        FuncId::OracleRegexpReplace,
        &[
          ExprNode::Text("a1b2"),
          ExprNode::Text("[0-9]"),
          ExprNode::Text("#"),
          ExprNode::Int4(3),
        ],
      )
      .unwrap()
    ),
    "a1b#"
  );
  // A literal dollar is not a backreference sigil.
  assert_eq!(
    text_of(
      &eval_args(
        FuncId::OracleRegexpReplace,
        &[
          ExprNode::Text("abc"),
          ExprNode::Text("b"),
          ExprNode::Text("$"),
        ],
      )
      .unwrap()
    ),
    "a$c"
  );
}

#[test]
fn decode_rejects_short_argument_lists() {
  let Err(Error::ArgLen(data)) = eval_args(
    FuncId::OracleDecode,
    &[ExprNode::Int4(1), ExprNode::Int4(2)],
  ) else {
    panic!("expected an argument length error");
  };
  assert_eq!(data.expected, 3);
}

#[test]
fn coalesce_short_circuits_unused_arguments() {
  // `1/0` is the second argument and must never be evaluated.
  let node_li = [
    ExprNode::Int4(1),
    ExprNode::Int4(1),
    ExprNode::Int4(0),
    ExprNode::Binary {
      op: BinaryOp::Div,
      left: ExprId(1),
      right: ExprId(2),
    },
    ExprNode::Coalesce(0..2),
  ];
  let arg_id_li = [ExprId(0), ExprId(3)];
  assert_eq!(
    eval_expr(&node_li, &arg_id_li, 4).unwrap(),
    OwnedDatum::Int4(1)
  );
}

#[test]
fn near_accepts_many_terms_and_is_unordered() {
  let doc = ExprNode::Text("alpha beta gamma delta epsilon zeta eta theta");
  for query in [
    "NEAR((alpha, theta))",
    "NEAR((theta, alpha))",
    "NEAR((alpha, beta, gamma, delta, epsilon, zeta, eta, theta))",
  ] {
    let score = eval_args(FuncId::Contains, &[doc.clone(), ExprNode::Text(query)]).unwrap();
    let OwnedDatum::Int4(score) = score else {
      panic!("CONTAINS must return an integer");
    };
    assert!(score > 0, "{query}");
  }
  // An explicit `TRUE` keeps the written order.
  assert_eq!(
    eval_args(
      FuncId::Contains,
      &[doc, ExprNode::Text("NEAR((theta, alpha), 100, TRUE)"),],
    )
    .unwrap(),
    OwnedDatum::Int4(0)
  );
  // A ninth operand is rejected instead of building an unbounded tree.
  assert!(
    eval_args(
      FuncId::Contains,
      &[
        ExprNode::Text("a b c"),
        ExprNode::Text("NEAR((a,b,c,d,e,f,g,h,i))"),
      ],
    )
    .is_err()
  );
}

#[test]
fn regexp_replace_occurrence_and_backslash_dollar() {
  // A positive occurrence replaces only that match.
  assert_eq!(
    text_of(
      &eval_args(
        FuncId::OracleRegexpReplace,
        &[
          ExprNode::Text("a1b2c3"),
          ExprNode::Text("[0-9]"),
          ExprNode::Text("#"),
          ExprNode::Int4(1),
          ExprNode::Int4(2),
        ],
      )
      .unwrap()
    ),
    "a1b#c3"
  );
  // An occurrence past the match count leaves the input unchanged.
  assert_eq!(
    text_of(
      &eval_args(
        FuncId::OracleRegexpReplace,
        &[
          ExprNode::Text("a1b2c3"),
          ExprNode::Text("[0-9]"),
          ExprNode::Text("#"),
          ExprNode::Int4(1),
          ExprNode::Int4(9),
        ],
      )
      .unwrap()
    ),
    "a1b2c3"
  );
  // A dollar protected by a backslash stays literal.
  assert_eq!(
    text_of(
      &eval_args(
        FuncId::OracleRegexpReplace,
        &[
          ExprNode::Text("abc"),
          ExprNode::Text("b"),
          ExprNode::Text("\\$1"),
        ],
      )
      .unwrap()
    ),
    "a\\$1c"
  );
}

#[test]
fn near_max_operands_and_distance_stay_bounded() {
  // Eight operands at the maximum distance expand to a pair matrix, not to a
  // `distance^(terms-1)` chain, so the call returns well inside the timeout.
  let score = eval_args(
    FuncId::Contains,
    &[
      ExprNode::Text("alpha beta gamma delta epsilon zeta eta theta"),
      ExprNode::Text("NEAR((alpha, beta, gamma, delta, epsilon, zeta, eta, theta), 1000)"),
    ],
  )
  .unwrap();
  assert!(matches!(score, OwnedDatum::Int4(value) if (0..=100).contains(&value)));
}

#[test]
fn near_honours_large_distances_and_numeric_operands() {
  let mut document = String::from("alpha ");
  for _ in 0..150 {
    document.push_str("filler ");
  }
  document.push_str("omega");
  let document: &'static str = Box::leak(document.into_boxed_str());
  let score = eval_args(
    FuncId::Contains,
    &[
      ExprNode::Text(document),
      ExprNode::Text("NEAR((alpha, omega), 200)"),
    ],
  )
  .unwrap();
  assert!(matches!(score, OwnedDatum::Int4(value) if value > 0));
  // A numeric operand inside the nested parentheses is a term, not a distance.
  let score = eval_args(
    FuncId::Contains,
    &[
      ExprNode::Text("alpha 2024x"),
      ExprNode::Text("NEAR((alpha, 2024x))"),
    ],
  )
  .unwrap();
  assert!(matches!(score, OwnedDatum::Int4(value) if value > 0));
  // Distances beyond the accepted bound are rejected, not silently clamped.
  assert!(
    eval_args(
      FuncId::Contains,
      &[
        ExprNode::Text("alpha omega"),
        ExprNode::Text("NEAR((alpha, omega), 5000)"),
      ],
    )
    .is_err()
  );
}
