//! Oracle scalar regressions: conversion, string, regex and proximity edge
//! cases.

#[path = "expr_suite/oracle_support.rs"]
mod oracle_support;

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{BinaryOp, Error, ExprId, ExprNode, FuncId};
use oracle_support::{eval_args, eval_expr, text_of};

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
  assert!(matches!(
    eval_args(
      FuncId::OracleToTimestamp,
      &[
        ExprNode::Text("2024-01-15 24:00:00"),
        ExprNode::Text("YYYY-MM-DD HH24:MI:SS"),
      ],
    ),
    Err(Error::InvalidText(_) | Error::Time(_))
  ));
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
  let huge_mask = eval_args(
    FuncId::OracleToChar,
    &[
      ExprNode::Int4(1),
      ExprNode::Text("999999999999999999999999.999999999999999999999999999999"),
    ],
  )
  .expect("bounded fractional mask");
  let rendered = text_of(&huge_mask);
  assert!(!rendered.is_empty() && rendered.len() <= 256);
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
  assert!(matches!(
    eval_args(
      FuncId::Contains,
      &[
        ExprNode::Text("a b c"),
        ExprNode::Text("NEAR((a,b,c,d,e,f,g,h,i))"),
      ],
    ),
    Err(Error::InvalidArgument("too many NEAR operands"))
  ));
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
  assert!(matches!(
    eval_args(
      FuncId::Contains,
      &[
        ExprNode::Text("alpha omega"),
        ExprNode::Text("NEAR((alpha, omega), 5000)"),
      ],
    ),
    Err(Error::InvalidArgument("NEAR distance is too large"))
  ));
}

#[test]
fn gv7_92_oracle_datetime_strict_parsing() {
  use anydb_expr::{EvalCtx, ExprIr, eval_row};

  // Negative zero timezone hour applies sign to TZM (`-00:30`, not `+00:30`).
  assert_eq!(
    timestamp_text(
      "2024-01-15 12:00:00 -00:30",
      "YYYY-MM-DD HH24:MI:SS TZH:TZM"
    ),
    "2024-01-15T12:30:00Z"
  );

  // Trailing unconsumed non-whitespace characters are rejected.
  assert!(matches!(
    eval_args(
      FuncId::OracleToTimestamp,
      &[
        ExprNode::Text("2024-01-15 extra"),
        ExprNode::Text("YYYY-MM-DD"),
      ],
    ),
    Err(Error::InvalidText(_))
  ));

  // `DDD` enforces calendar year length (`1..=365/366`).
  for (date_str, ok) in [
    ("2024-366", true),
    ("2023-366", false),
    ("2024-999", false),
    ("2024-000", false),
  ] {
    let res = eval_args(
      FuncId::OracleToDate,
      &[ExprNode::Text(date_str), ExprNode::Text("YYYY-DDD")],
    );
    assert_eq!(res.is_ok(), ok, "DDD check for {date_str}");
  }

  // `Q`, `WW`, `IW`, and `J` validate ranges and reject missing or bad fields.
  for (input, fmt) in [
    ("2024-0", "YYYY-Q"),
    ("2024-5", "YYYY-Q"),
    ("2024-00", "YYYY-WW"),
    ("2024-54", "YYYY-IW"),
    ("2024-0", "YYYY-J"),
    ("2024-", "YYYY-Q"),
  ] {
    assert!(
      matches!(
        eval_args(
          FuncId::OracleToDate,
          &[ExprNode::Text(input), ExprNode::Text(fmt)]
        ),
        Err(Error::InvalidText(_))
      ),
      "expected error for {input} with {fmt}"
    );
  }

  // `RR` resolves relative to the statement timestamp's century, not hardcoded 2000.
  let ts_1995: jiff::Timestamp = "1995-06-15T00:00:00Z".parse().expect("ts");
  let node_li = [
    ExprNode::Text("10-01-01"),
    ExprNode::Text("RR-MM-DD"),
    ExprNode::FuncCall {
      id: FuncId::OracleToTimestamp,
      arg_li: 0..2,
    },
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  let ir = ExprIr::new(&node_li, &arg_li);
  let ctx = EvalCtx::new(&[], &[]).with_now_opt(Some(ts_1995.as_microsecond()));
  let out = eval_row(&ir, ExprId(2), &ctx)
    .expect("1995 RR")
    .into_owned();
  let OwnedDatum::Timestamp(parsed) = out else {
    panic!("expected timestamp");
  };
  assert_eq!(parsed.to_string(), "2010-01-01T00:00:00Z");
}

#[test]
fn gv7_93_oracle_to_number_rejects_undeclared_or_stacked_signs() {
  for (src, fmt) in [
    ("<-+123->", "999"),
    ("<-+123->", "999PR"),
    ("<123>", "999"),
    ("123-", "999"),
    ("--123", "999"),
    ("$1$2$3", "$999"),
    ("$123", "999"),
  ] {
    assert!(
      matches!(
        eval_args(
          FuncId::OracleToNumber,
          &[ExprNode::Text(src), ExprNode::Text(fmt)]
        ),
        Err(Error::InvalidText(_))
      ),
      "expected error for {src} with {fmt}"
    );
  }

  let numeric_text = |datum: &OwnedDatum| match datum.as_datum() {
    Datum::Numeric(num) => num.to_string(),
    other => panic!("expected numeric, got {other:?}"),
  };

  let pr = eval_args(
    FuncId::OracleToNumber,
    &[ExprNode::Text("<123>"), ExprNode::Text("999PR")],
  )
  .expect("999PR");
  assert_eq!(numeric_text(&pr), "-123");

  let mi = eval_args(
    FuncId::OracleToNumber,
    &[ExprNode::Text("123-"), ExprNode::Text("999MI")],
  )
  .expect("999MI");
  assert_eq!(numeric_text(&mi), "-123");

  let cur = eval_args(
    FuncId::OracleToNumber,
    &[ExprNode::Text("-$1,234.50"), ExprNode::Text("$9,999.99")],
  )
  .expect("$9,999.99");
  assert_eq!(numeric_text(&cur), "-1234.50");

  let pr_cur = eval_args(
    FuncId::OracleToNumber,
    &[ExprNode::Text("<$123>"), ExprNode::Text("$999PR")],
  )
  .expect("$999PR");
  assert_eq!(numeric_text(&pr_cur), "-123");
}
