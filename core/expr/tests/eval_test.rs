//! Single-row evaluation: arithmetic, three-valued logic, casts and built-ins.

use anydb_base::{Datum, JsonbDoc, OwnedDatum, SqlArray, SqlType};
use anydb_expr::{BinaryOp, Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, UnaryOp, eval_row};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

fn eval(node_li: &[ExprNode], arg_li: &[ExprId], root: ExprId) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(&[], &[]);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn eval_col_li(
  node_li: &[ExprNode],
  root: ExprId,
  col_li: &[Datum<'_>],
) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::from_node_li(node_li);
  let ctx = EvalCtx::new(col_li, &[]);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn eval_with_cols(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: ExprId,
  col_li: &[Datum<'_>],
) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(col_li, &[]);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn text_of(datum: &OwnedDatum) -> &str {
  datum.as_datum().as_text().expect("text result")
}

fn call(id: FuncId, arg_li: &[ExprId]) -> ExprNode {
  ExprNode::FuncCall {
    id,
    arg_li: 0..arg_li.len() as u32,
  }
}

fn binary(op: BinaryOp, left: ExprId, right: ExprId) -> ExprNode {
  ExprNode::Binary { op, left, right }
}

#[test]
fn integer_arithmetic_checks_overflow_and_zero() {
  let overflow = [
    ExprNode::Int1(127),
    ExprNode::Int1(1),
    binary(BinaryOp::Add, ExprId(0), ExprId(1)),
  ];
  assert!(matches!(
    eval(&overflow, &[], ExprId(2)),
    Err(Error::NumericOutOfRange(_))
  ));

  let zero = [
    ExprNode::Int8(7),
    ExprNode::Int8(0),
    binary(BinaryOp::Div, ExprId(0), ExprId(1)),
  ];
  assert!(matches!(
    eval(&zero, &[], ExprId(2)),
    Err(Error::DivisionByZero)
  ));

  let wide = [
    ExprNode::Uint128(u128::MAX.into()),
    ExprNode::Uint128(1_u128.into()),
    binary(BinaryOp::Add, ExprId(0), ExprId(1)),
  ];
  assert!(matches!(
    eval(&wide, &[], ExprId(2)),
    Err(Error::NumericOutOfRange(_))
  ));

  let min = [
    ExprNode::Int8(i64::MIN),
    ExprNode::Unary {
      op: UnaryOp::Neg,
      arg: ExprId(0),
    },
  ];
  assert!(matches!(
    eval(&min, &[], ExprId(1)),
    Err(Error::NumericOutOfRange(_))
  ));

  let sum = [
    ExprNode::Int4(2),
    ExprNode::Int4(3),
    binary(BinaryOp::Mul, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&sum, &[], ExprId(2)).unwrap().as_datum(),
    Datum::Int4(6)
  );
}

#[test]
fn three_valued_logic_matches_postgres() {
  let null_and_false = [
    ExprNode::Null,
    ExprNode::Bool(false),
    ExprNode::And(ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&null_and_false, &[], ExprId(2)).unwrap().as_datum(),
    Datum::Bool(false)
  );

  let null_and_true = [
    ExprNode::Null,
    ExprNode::Bool(true),
    ExprNode::And(ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&null_and_true, &[], ExprId(2)).unwrap().as_datum(),
    Datum::Null
  );

  let null_or_true = [
    ExprNode::Null,
    ExprNode::Bool(true),
    ExprNode::Or(ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&null_or_true, &[], ExprId(2)).unwrap().as_datum(),
    Datum::Bool(true)
  );

  let not_null = [ExprNode::Null, ExprNode::Not(ExprId(0))];
  assert_eq!(
    eval(&not_null, &[], ExprId(1)).unwrap().as_datum(),
    Datum::Null
  );
}

#[test]
fn conditional_node_short_circuits() {
  let node_li = [
    ExprNode::Bool(false),
    ExprNode::Int4(1),
    ExprNode::Bool(true),
    ExprNode::Int4(2),
    ExprNode::Int4(3),
    ExprNode::Case {
      when_li: 0..4,
      default: ExprId(4),
    },
  ];
  let arg_li = [ExprId(0), ExprId(1), ExprId(2), ExprId(3)];
  assert_eq!(
    eval(&node_li, &arg_li, ExprId(5)).unwrap().as_datum(),
    Datum::Int4(2)
  );

  let coalesce = [ExprNode::Null, ExprNode::Int4(7), ExprNode::Coalesce(0..2)];
  let arg_li = [ExprId(0), ExprId(1)];
  assert_eq!(
    eval(&coalesce, &arg_li, ExprId(2)).unwrap().as_datum(),
    Datum::Int4(7)
  );

  let null_if = [
    ExprNode::Int4(3),
    ExprNode::Int4(3),
    ExprNode::NullIf(ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&null_if, &[], ExprId(2)).unwrap().as_datum(),
    Datum::Null
  );

  let distinct = [
    ExprNode::Null,
    ExprNode::Int4(3),
    ExprNode::IsDistinct {
      left: ExprId(0),
      right: ExprId(1),
      negated: false,
    },
  ];
  assert_eq!(
    eval(&distinct, &[], ExprId(2)).unwrap().as_datum(),
    Datum::Bool(true)
  );
}

#[test]
fn cast_covers_text_number_and_uuid() {
  let to_int = [
    ExprNode::Text("42"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Int4,
    },
  ];
  assert_eq!(
    eval(&to_int, &[], ExprId(1)).unwrap().as_datum(),
    Datum::Int4(42)
  );

  let bad_int = [
    ExprNode::Text("999999999999"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Int4,
    },
  ];
  assert!(matches!(
    eval(&bad_int, &[], ExprId(1)),
    Err(Error::NumericOutOfRange(_))
  ));

  let to_text = [
    ExprNode::Int4(7),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Text,
    },
  ];
  let rendered = eval(&to_text, &[], ExprId(1)).unwrap();
  assert_eq!(text_of(&rendered), "7");

  let to_bool = [
    ExprNode::Text("t"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Bool,
    },
  ];
  assert_eq!(
    eval(&to_bool, &[], ExprId(1)).unwrap().as_datum(),
    Datum::Bool(true)
  );

  let uuid_text = [
    ExprNode::Text("936da01f-9abd-4d9d-80c7-02af85c822a8"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Uuid,
    },
  ];
  match eval(&uuid_text, &[], ExprId(1)).unwrap().as_datum() {
    Datum::Uuid(value) => assert_eq!(value.to_string(), "936da01f-9abd-4d9d-80c7-02af85c822a8"),
    other => panic!("expected uuid, got {other:?}"),
  }
}

#[test]
fn float_to_i128_rejects_the_exclusive_upper_bound() {
  // `i128::MAX as f64` rounds to 2^127; that value must not saturate.
  let overflow = [
    ExprNode::Float8(-(i128::MIN as f64)),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Int128,
    },
  ];
  assert!(matches!(
    eval(&overflow, &[], ExprId(1)),
    Err(Error::NumericOutOfRange(_))
  ));

  let min = [
    ExprNode::Float8(i128::MIN as f64),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Int128,
    },
  ];
  assert_eq!(
    eval(&min, &[], ExprId(1)).unwrap().as_datum(),
    Datum::Int128(i128::MIN)
  );
}

#[test]
fn string_builtin_li_use_memmem_behavior() {
  let node_li = [
    ExprNode::Text("Hello World"),
    call(FuncId::Lower, &[ExprId(0)]),
  ];
  assert_eq!(
    text_of(&eval(&node_li, &[ExprId(0)], ExprId(1)).unwrap()),
    "hello world"
  );

  let node_li = [
    ExprNode::Text("abcdef"),
    ExprNode::Text("cd"),
    call(FuncId::Strpos, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Int4(3)
  );

  let node_li = [
    ExprNode::Text("banana"),
    ExprNode::Text("na"),
    ExprNode::Text("NA"),
    call(FuncId::Replace, &[ExprId(0), ExprId(1), ExprId(2)]),
  ];
  assert_eq!(
    text_of(&eval(&node_li, &[ExprId(0), ExprId(1), ExprId(2)], ExprId(3)).unwrap()),
    "baNANA"
  );

  let node_li = [
    ExprNode::Text("a,b,c"),
    ExprNode::Text(","),
    ExprNode::Int4(2),
    call(FuncId::SplitPart, &[ExprId(0), ExprId(1), ExprId(2)]),
  ];
  assert_eq!(
    text_of(&eval(&node_li, &[ExprId(0), ExprId(1), ExprId(2)], ExprId(3)).unwrap()),
    "b"
  );

  let node_li = [
    ExprNode::Text("abcdef"),
    ExprNode::Int4(2),
    ExprNode::Int4(3),
    call(FuncId::Substr, &[ExprId(0), ExprId(1), ExprId(2)]),
  ];
  assert_eq!(
    text_of(&eval(&node_li, &[ExprId(0), ExprId(1), ExprId(2)], ExprId(3)).unwrap()),
    "bcd"
  );

  let node_li = [
    ExprNode::Text("Straße"),
    call(FuncId::Casefold, &[ExprId(0)]),
  ];
  assert_eq!(
    text_of(&eval(&node_li, &[ExprId(0)], ExprId(1)).unwrap()),
    "strasse"
  );

  let node_li = [
    ExprNode::Text("abc"),
    ExprNode::Text("a%"),
    binary(BinaryOp::Like, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&node_li, &[], ExprId(2)).unwrap().as_datum(),
    Datum::Bool(true)
  );

  let node_li = [
    ExprNode::Text("ABC"),
    ExprNode::Text("a_c"),
    binary(BinaryOp::LikeInsensitive, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&node_li, &[], ExprId(2)).unwrap().as_datum(),
    Datum::Bool(true)
  );
}

#[test]
fn logical_operator_rejects_non_boolean_operand() {
  let node_li = [
    ExprNode::Bool(true),
    ExprNode::Int4(5),
    ExprNode::And(ExprId(0), ExprId(1)),
  ];
  assert!(matches!(
    eval(&node_li, &[], ExprId(2)),
    Err(Error::TypeMismatch { .. })
  ));

  let node_li = [
    ExprNode::Bool(false),
    ExprNode::Text("x"),
    ExprNode::Or(ExprId(0), ExprId(1)),
  ];
  assert!(matches!(
    eval(&node_li, &[], ExprId(2)),
    Err(Error::TypeMismatch { .. })
  ));
}

#[test]
fn calendar_text_cast_and_timezone() {
  let node_li = [
    ExprNode::Text("2020-01-01"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Date,
    },
    ExprNode::Cast {
      arg: ExprId(1),
      to: SqlType::Text,
    },
  ];
  let date = eval(&node_li, &[], ExprId(1)).unwrap();
  match date.as_datum() {
    Datum::Date(days) => assert_eq!(days, 18_262),
    other => panic!("expected date, got {other:?}"),
  }
  let date_text = eval(&node_li, &[], ExprId(2)).unwrap();
  assert_eq!(date_text.as_datum(), Datum::Text("2020-01-01"));

  let node_li = [
    ExprNode::Text("2020-01-01 12:30:00"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Timestamp,
    },
  ];
  assert!(matches!(
    eval(&node_li, &[], ExprId(1)).unwrap().as_datum(),
    Datum::Timestamp(_)
  ));

  let node_li = [
    ExprNode::Text("America/New_York"),
    ExprNode::Text("2020-01-01 00:00:00+00"),
    ExprNode::Cast {
      arg: ExprId(1),
      to: SqlType::Timestamp,
    },
    call(FuncId::Timezone, &[ExprId(0), ExprId(2)]),
  ];
  match eval(&node_li, &[ExprId(0), ExprId(2)], ExprId(3))
    .unwrap()
    .as_datum()
  {
    Datum::Timestamp(value) => assert_eq!(value.to_string(), "2019-12-31T19:00:00Z"),
    other => panic!("expected timestamp, got {other:?}"),
  }
}

#[test]
fn float_division_by_zero_errors() {
  let node_li = [
    ExprNode::Float8(1.0),
    ExprNode::Float8(0.0),
    binary(BinaryOp::Div, ExprId(0), ExprId(1)),
  ];
  assert!(matches!(
    eval(&node_li, &[], ExprId(2)),
    Err(Error::DivisionByZero)
  ));
}

#[test]
fn bytea_escape_and_format_builtin() {
  let node_li = [
    ExprNode::Text("AB"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Bytea,
    },
  ];
  assert_eq!(
    eval(&node_li, &[], ExprId(1)).unwrap().as_datum(),
    Datum::Bytea(b"AB")
  );

  let node_li = [
    ExprNode::Text("value=%s"),
    ExprNode::Int4(7),
    call(FuncId::Format, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    text_of(&eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2)).unwrap()),
    "value=7"
  );

  let node_li = [ExprNode::Int4(0), call(FuncId::Chr, &[ExprId(0)])];
  assert!(eval(&node_li, &[ExprId(0)], ExprId(1)).is_err());
}

#[test]
fn json_negative_array_index_counts_from_the_end() {
  let node_li = [
    ExprNode::Text("[1,2,3]"),
    ExprNode::Text("-1"),
    call(FuncId::JsonbGetText, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    text_of(&eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2)).unwrap()),
    "3"
  );
}

#[test]
fn numeric_text_cast_and_regex_replace() {
  let node_li = [
    ExprNode::Text("1.5"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Numeric,
    },
  ];
  match eval(&node_li, &[], ExprId(1)).unwrap().as_datum() {
    Datum::Numeric(value) => assert_eq!(value.to_string(), "1.5"),
    other => panic!("expected numeric, got {other:?}"),
  }

  let node_li = [
    ExprNode::Text("a1b2"),
    ExprNode::Text(r"\d"),
    ExprNode::Text("#"),
    ExprNode::Text("g"),
    call(
      FuncId::RegexpReplace,
      &[ExprId(0), ExprId(1), ExprId(2), ExprId(3)],
    ),
  ];
  assert_eq!(
    text_of(
      &eval(
        &node_li,
        &[ExprId(0), ExprId(1), ExprId(2), ExprId(3)],
        ExprId(4)
      )
      .unwrap()
    ),
    "a#b#"
  );

  let node_li = [
    ExprNode::Text("a"),
    ExprNode::Text("-"),
    ExprNode::Text("b"),
    ExprNode::Text("c"),
    call(
      FuncId::ConcatWs,
      &[ExprId(1), ExprId(0), ExprId(2), ExprId(3)],
    ),
  ];
  assert_eq!(
    text_of(
      &eval(
        &node_li,
        &[ExprId(1), ExprId(0), ExprId(2), ExprId(3)],
        ExprId(4)
      )
      .unwrap()
    ),
    "a-b-c"
  );
}

#[test]
fn regex_operator_and_json_path() {
  let node_li = [
    ExprNode::Text("abc"),
    ExprNode::Text("^a.c$"),
    binary(BinaryOp::RegexMatch, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&node_li, &[], ExprId(2)).unwrap().as_datum(),
    Datum::Bool(true)
  );

  let node_li = [
    ExprNode::Text(r#"{"a":{"b":[1,2,3]},"name":"pg"}"#),
    ExprNode::Text("a"),
    call(FuncId::JsonbGet, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    text_of(&eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2)).unwrap()),
    r#"{"b":[1,2,3]}"#
  );

  let node_li = [
    ExprNode::Text(r#"{"a":{"b":[1,2,3]},"name":"pg"}"#),
    ExprNode::Text("a,b,1"),
    call(FuncId::JsonbPathGetText, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    text_of(&eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2)).unwrap()),
    "2"
  );

  let node_li = [
    ExprNode::Text(r#"{"a":1,"b":2}"#),
    ExprNode::Text(r#"{"a":1}"#),
    call(FuncId::JsonbContains, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Bool(true)
  );

  let node_li = [
    ExprNode::Text(r#"{"a":1,"b":2}"#),
    ExprNode::Text("b"),
    call(FuncId::JsonbExists, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Bool(true)
  );

  let node_li = [
    ExprNode::Text("[1,2,3]"),
    call(FuncId::JsonbArrayLength, &[ExprId(0)]),
  ];
  assert_eq!(
    eval(&node_li, &[ExprId(0)], ExprId(1)).unwrap().as_datum(),
    Datum::Int4(3)
  );
}

#[test]
fn uuid_and_time_builtin() {
  for (id, version) in [(FuncId::UuidV4, 4), (FuncId::UuidV7, 7)] {
    let node_li = [call(id, &[])];
    match eval(&node_li, &[], ExprId(0)).unwrap().as_datum() {
      Datum::Uuid(value) => assert_eq!(value.get_version_num(), version),
      other => panic!("expected uuid, got {other:?}"),
    }
  }

  let node_li = [
    call(FuncId::Now, &[]),
    ExprNode::Text("day"),
    call(FuncId::DateTrunc, &[ExprId(1), ExprId(0)]),
  ];
  assert!(matches!(
    eval(&node_li, &[ExprId(1), ExprId(0)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Timestamp(_)
  ));

  let node_li = [
    call(FuncId::Now, &[]),
    ExprNode::Text("epoch"),
    call(FuncId::Extract, &[ExprId(1), ExprId(0)]),
  ];
  assert!(matches!(
    eval(&node_li, &[ExprId(1), ExprId(0)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Float8(_)
  ));
}

#[test]
fn crc32_matches_the_reference_value() {
  let node_li = [
    ExprNode::Text("123456789"),
    call(FuncId::Crc32, &[ExprId(0)]),
  ];
  match eval(&node_li, &[ExprId(0)], ExprId(1)).unwrap().as_datum() {
    Datum::Int4(value) => assert_eq!(value as u32, 0xCBF4_3926),
    other => panic!("expected int4, got {other:?}"),
  }
}

#[test]
fn column_slot_resolves_against_the_context() {
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(10),
    binary(BinaryOp::Add, ExprId(0), ExprId(1)),
  ];
  let col_li = [Datum::Int4(5)];
  assert_eq!(
    eval_col_li(&node_li, ExprId(2), &col_li)
      .unwrap()
      .as_datum(),
    Datum::Int4(15)
  );
}

#[test]
fn like_matches_the_whole_text_and_backtracks() {
  let case_li = [
    ("ab", "_", false),
    ("ab", "%a", false),
    ("abc", "a_", false),
    ("abc", "\\a", false),
    ("abab", "%a", false),
    ("ababa", "%a", true),
    ("a", "\\a", true),
    ("abc", "a_c", true),
    ("abc", "%", true),
  ];
  for (text, pattern, expected) in case_li {
    let node_li = [
      ExprNode::Text(text),
      ExprNode::Text(pattern),
      call(FuncId::Like, &[ExprId(0), ExprId(1)]),
    ];
    let value = eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2));
    let matched = value.map(|datum| match datum.as_datum() {
      Datum::Bool(flag) => flag,
      _ => false,
    });
    assert_eq!(
      matched.ok(),
      Some(expected),
      "text {text:?} pattern {pattern:?}"
    );
  }
}

#[test]
fn indexed_jsonb_and_packed_array_builtins() {
  use anydb_base::{JsonbDoc, OwnedDatum, SqlArray, SqlDecimal, SqlType};

  let doc =
    JsonbDoc::from_json_str(r#"{"a": {"b": [10, 20, "ok"]}, "k": "v", "num": 42}"#).unwrap();
  let needle = JsonbDoc::from_json_str(r#"{"num": 42.0}"#).unwrap();
  let col_li = [
    Datum::Jsonb(doc.as_bytes()),
    Datum::Jsonb(needle.as_bytes()),
  ];

  let path_txt = [
    ExprNode::Column(0),
    ExprNode::Text("a,b,-1"),
    call(FuncId::JsonbPathGetText, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_cols(&path_txt, &[ExprId(0), ExprId(1)], ExprId(2), &col_li)
      .unwrap()
      .as_datum(),
    Datum::Text("ok")
  );

  let contains_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    call(FuncId::JsonbContains, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_cols(&contains_node, &[ExprId(0), ExprId(1)], ExprId(2), &col_li)
      .unwrap()
      .as_datum(),
    Datum::Bool(true)
  );

  let exists_node = [
    ExprNode::Column(0),
    ExprNode::Text("k"),
    call(FuncId::JsonbExists, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_cols(&exists_node, &[ExprId(0), ExprId(1)], ExprId(2), &col_li)
      .unwrap()
      .as_datum(),
    Datum::Bool(true)
  );

  let arr_a = SqlArray::from_owned_slice(
    SqlType::Int4,
    &[OwnedDatum::Int4(10), OwnedDatum::Null, OwnedDatum::Int4(30)],
  )
  .unwrap();
  let arr_b = SqlArray::from_i32_slice(&[30, 40]).unwrap();
  let arr_cols = [Datum::Array(arr_a.as_ref()), Datum::Array(arr_b.as_ref())];

  let get_1 = [
    ExprNode::Column(0),
    ExprNode::Int4(3),
    call(FuncId::ArrayGet, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_cols(&get_1, &[ExprId(0), ExprId(1)], ExprId(2), &arr_cols)
      .unwrap()
      .as_datum(),
    Datum::Int4(30)
  );

  let overlap = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    call(FuncId::ArrayOverlap, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_cols(&overlap, &[ExprId(0), ExprId(1)], ExprId(2), &arr_cols)
      .unwrap()
      .as_datum(),
    Datum::Bool(true)
  );

  let concat_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    call(FuncId::ArrayConcat, &[ExprId(0), ExprId(1)]),
  ];
  let expected_concat = SqlArray::from_owned_slice(
    SqlType::Int4,
    &[
      OwnedDatum::Int4(10),
      OwnedDatum::Null,
      OwnedDatum::Int4(30),
      OwnedDatum::Int4(30),
      OwnedDatum::Int4(40),
    ],
  )
  .unwrap();
  assert_eq!(
    eval_with_cols(&concat_node, &[ExprId(0), ExprId(1)], ExprId(2), &arr_cols)
      .unwrap()
      .as_datum(),
    Datum::Array(expected_concat.as_ref())
  );

  let any_eq = [
    ExprNode::Int4(99),
    ExprNode::Column(0),
    call(FuncId::ArrayAnyEq, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_cols(&any_eq, &[ExprId(0), ExprId(1)], ExprId(2), &arr_cols)
      .unwrap()
      .as_datum(),
    Datum::Null
  );

  let pos_null = [
    ExprNode::Column(0),
    ExprNode::Null,
    call(FuncId::ArrayPosition, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_cols(&pos_null, &[ExprId(0), ExprId(1)], ExprId(2), &arr_cols)
      .unwrap()
      .as_datum(),
    Datum::Int4(2)
  );

  let small_a = SqlDecimal::small(12345, 2);
  let small_b = SqlDecimal::small(55, 2);
  let num_cols = [Datum::Numeric(&small_a), Datum::Numeric(&small_b)];
  let num_add = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    binary(BinaryOp::Add, ExprId(0), ExprId(1)),
  ];
  match eval_col_li(&num_add, ExprId(2), &num_cols)
    .unwrap()
    .as_datum()
  {
    Datum::Numeric(n) => assert_eq!(n.to_string(), "124.00"),
    other => panic!("expected numeric, got {other:?}"),
  }
}

#[test]
fn issue47_regression_jsonb_vector_and_array_edges() {
  // 1. JSONB `=` and `<` (`1 == 1.0`, `array < object`) + `#>` on empty path `'{}'`.
  let doc_int = JsonbDoc::from_json_str(r#"{"a":1}"#).unwrap();
  let doc_dec = JsonbDoc::from_json_str(r#"{"a":1.0}"#).unwrap();
  let doc_arr = JsonbDoc::from_json_str("[1]").unwrap();
  let jb_eq_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    binary(BinaryOp::Eq, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval_col_li(
      &jb_eq_node,
      ExprId(2),
      &[
        Datum::Jsonb(doc_int.as_bytes()),
        Datum::Jsonb(doc_dec.as_bytes())
      ]
    )
    .unwrap()
    .as_datum(),
    Datum::Bool(true)
  );
  let jb_lt_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    binary(BinaryOp::Lt, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval_col_li(
      &jb_lt_node,
      ExprId(2),
      &[
        Datum::Jsonb(doc_arr.as_bytes()),
        Datum::Jsonb(doc_int.as_bytes())
      ]
    )
    .unwrap()
    .as_datum(),
    Datum::Bool(true)
  );
  let path_node = [
    ExprNode::Column(0),
    ExprNode::Text("{}"),
    call(FuncId::JsonbPathGet, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_cols(
      &path_node,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[Datum::Jsonb(doc_int.as_bytes())]
    )
    .unwrap()
    .as_datum(),
    Datum::Jsonb(doc_int.as_bytes())
  );

  // 2. `vector[]` construction, subscript, and structural equality.
  let v1 = [1.5_f32, 2.5_f32];
  let v2 = [3.5_f32, 4.5_f32];
  let varr = SqlArray::from_owned_slice(
    SqlType::Vector,
    &[
      OwnedDatum::Vector(v1.to_vec()),
      OwnedDatum::Vector(v2.to_vec()),
    ],
  )
  .unwrap();
  let sub_node = [
    ExprNode::Column(0),
    ExprNode::Int4(2),
    call(FuncId::ArrayGet, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_cols(
      &sub_node,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[Datum::Array(varr.as_ref())]
    )
    .unwrap()
    .as_datum(),
    Datum::Vector(&v2)
  );

  // 3. Cross-width integer `int4 = ANY(int8[])` and PG `NaN = ANY(float8[])`.
  let i8_arr =
    SqlArray::from_owned_slice(SqlType::Int8, &[OwnedDatum::Int8(10), OwnedDatum::Int8(42)])
      .unwrap();
  let any_node = [
    ExprNode::Int4(42),
    ExprNode::Column(0),
    call(FuncId::ArrayAnyEq, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_cols(
      &any_node,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[Datum::Array(i8_arr.as_ref())]
    )
    .unwrap()
    .as_datum(),
    Datum::Bool(true)
  );

  let nan_arr = SqlArray::from_owned_slice(
    SqlType::Float8,
    &[OwnedDatum::Float8(1.0), OwnedDatum::Float8(f64::NAN)],
  )
  .unwrap();
  let nan_any_node = [
    ExprNode::Float8(f64::NAN),
    ExprNode::Column(0),
    call(FuncId::ArrayAnyEq, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_cols(
      &nan_any_node,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[Datum::Array(nan_arr.as_ref())]
    )
    .unwrap()
    .as_datum(),
    Datum::Bool(true)
  );

  // 4. `Text <-> Vector` cast and large `Numeric -> Uint128` (> `i128::MAX`).
  let cast_vec_node = [
    ExprNode::Text("[1.5, -0.0, 2.25]"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Vector,
    },
  ];
  assert_eq!(
    eval(&cast_vec_node, &[], ExprId(1)).unwrap().as_datum(),
    Datum::Vector(&[1.5, 0.0, 2.25])
  );
  let cast_vec_txt = [
    ExprNode::Column(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Text,
    },
  ];
  assert_eq!(
    eval_col_li(&cast_vec_txt, ExprId(1), &[Datum::Vector(&[1.5, -2.5])])
      .unwrap()
      .as_datum(),
    Datum::Text("[1.5,-2.5]")
  );
  let big_u128_val = (i128::MAX as u128) + 12345;
  let big_num: anydb_base::SqlDecimal = big_u128_val.to_string().parse().unwrap();
  let cast_u128 = [
    ExprNode::Column(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Uint128,
    },
  ];
  assert_eq!(
    eval_col_li(&cast_u128, ExprId(1), &[Datum::Numeric(&big_num)])
      .unwrap()
      .as_datum(),
    Datum::Uint128(big_u128_val)
  );
}

#[test]
fn regex_dfa_fast_path_and_fancy_backtracking_fallback() {
  let dfa_cols = [
    Datum::Text("hello 123 world 456"),
    Datum::Text(r"([a-z]+) ([0-9]+)"),
    Datum::Text(r"\1=#\2"),
    Datum::Text("g"),
  ];
  let like_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    call(FuncId::RegexpLike, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_cols(&like_node, &[ExprId(0), ExprId(1)], ExprId(2), &dfa_cols)
      .unwrap()
      .as_datum(),
    Datum::Bool(true)
  );

  let match_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    call(FuncId::RegexpMatch, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_cols(&match_node, &[ExprId(0), ExprId(1)], ExprId(2), &dfa_cols)
      .unwrap()
      .as_datum(),
    Datum::Text("hello")
  );

  let replace_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Column(2),
    ExprNode::Column(3),
    call(
      FuncId::RegexpReplace,
      &[ExprId(0), ExprId(1), ExprId(2), ExprId(3)],
    ),
  ];
  assert_eq!(
    eval_with_cols(
      &replace_node,
      &[ExprId(0), ExprId(1), ExprId(2), ExprId(3)],
      ExprId(4),
      &dfa_cols,
    )
    .unwrap()
    .as_datum(),
    Datum::Text("hello=#123 world=#456")
  );

  let split_node = [
    ExprNode::Text("a,b,c"),
    ExprNode::Text(","),
    call(FuncId::RegexpSplitToArray, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval(&split_node, &[ExprId(0), ExprId(1)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Text("{a,b,c}")
  );

  let op_match = [
    ExprNode::Text("AbC"),
    ExprNode::Text("^abc$"),
    binary(BinaryOp::RegexMatchInsensitive, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&op_match, &[], ExprId(2)).unwrap().as_datum(),
    Datum::Bool(true)
  );

  // Backreferences & lookahead require fallback to `fancy_regex`.
  let lookahead = [
    ExprNode::Text("foo1 bar2 foo3"),
    ExprNode::Text(r"foo(?=3)"),
    call(FuncId::RegexpLike, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval(&lookahead, &[ExprId(0), ExprId(1)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Bool(true)
  );

  let backref = [
    ExprNode::Text("abba"),
    ExprNode::Text(r"(.)(.)\2\1"),
    binary(BinaryOp::RegexMatch, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&backref, &[], ExprId(2)).unwrap().as_datum(),
    Datum::Bool(true)
  );
}
