//! Single-row evaluation: arithmetic, three-valued logic, casts and built-ins.

use anydb_base::Datum;
use anydb_expr::{BinaryOp, Error, ExprId, ExprNode, FuncId, UnaryOp};
use anydb_spi_type::SqlType;

use crate::{
  shared::text_of,
  support::{binary, call_args as call, eval},
};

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
      type_mod: -1,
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
      type_mod: -1,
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
      type_mod: -1,
    },
  ];
  let rendered = eval(&to_text, &[], ExprId(1)).unwrap();
  assert_eq!(text_of(&rendered), "7");

  let to_bool = [
    ExprNode::Text("t"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Bool,
      type_mod: -1,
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
      type_mod: -1,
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
      type_mod: -1,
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
      type_mod: -1,
    },
  ];
  assert_eq!(
    eval(&min, &[], ExprId(1)).unwrap().as_datum(),
    Datum::Int128(i128::MIN.into())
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
    Err(Error::TypeMismatch(_))
  ));

  let node_li = [
    ExprNode::Bool(false),
    ExprNode::Text("x"),
    ExprNode::Or(ExprId(0), ExprId(1)),
  ];
  assert!(matches!(
    eval(&node_li, &[], ExprId(2)),
    Err(Error::TypeMismatch(_))
  ));
}

#[test]
fn calendar_text_cast_and_timezone() {
  let node_li = [
    ExprNode::Text("2020-01-01"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Date,
      type_mod: -1,
    },
    ExprNode::Cast {
      arg: ExprId(1),
      to: SqlType::Text,
      type_mod: -1,
    },
  ];
  let date = eval(&node_li, &[], ExprId(1)).unwrap();
  match date.as_datum() {
    Datum::Date(day_cnt) => assert_eq!(day_cnt, 18_262),
    other => panic!("expected date, got {other:?}"),
  }
  let date_text = eval(&node_li, &[], ExprId(2)).unwrap();
  assert_eq!(date_text.as_datum(), Datum::Text("2020-01-01"));

  let node_li = [
    ExprNode::Text("2020-01-01 12:30:00"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Timestamp,
      type_mod: -1,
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
      type_mod: -1,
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
fn float_division_by_zero_error() {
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
fn float_operand_promotes_numeric() -> Result<(), Error> {
  let node_li = [
    ExprNode::Text("1.5"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Numeric,
      type_mod: -1,
    },
    ExprNode::Float8(2.0),
    binary(BinaryOp::Add, ExprId(1), ExprId(2)),
  ];
  let value = eval(&node_li, &[ExprId(0), ExprId(1), ExprId(2)], ExprId(3))?;
  assert_eq!(value.as_datum(), Datum::Float8(3.5));
  Ok(())
}

/// Evaluates `split_part(text, delim, field)` through the expression engine.
fn split_part_eval(text: &'static str, delim: &'static str, field: i64) -> Result<String, Error> {
  let field_node = match i32::try_from(field) {
    Ok(narrow) => ExprNode::Int4(narrow),
    Err(_) => ExprNode::Int8(field),
  };
  let node_li = [
    ExprNode::Text(text),
    ExprNode::Text(delim),
    field_node,
    call(FuncId::SplitPart, &[ExprId(0), ExprId(1), ExprId(2)]),
  ];
  let value = eval(&node_li, &[ExprId(0), ExprId(1), ExprId(2)], ExprId(3))?;
  Ok(text_of(&value).to_owned())
}

#[test]
fn split_part_negative_field_mirrors_forward_split() -> Result<(), Error> {
  // Self-overlapping, multi-byte, leading and trailing empty fields, and a
  // missing delimiter.
  for (text, delim) in [
    ("aaa", "aa"),
    ("ababa", "aba"),
    ("αβαβα", "αβ"),
    ("ααα", "αα"),
    ("你好你好你", "你好你"),
    ("你好a你好你好b你好", "你好"),
    (",a,,b,", ","),
    ("plain", "zz"),
  ] {
    let part_li: Vec<&str> = text.split(delim).collect();
    let count = i64::try_from(part_li.len()).expect("part count");
    for (index, expected) in part_li.iter().enumerate() {
      let forward = i64::try_from(index).expect("index") + 1;
      let backward = forward - count - 1;
      assert_eq!(split_part_eval(text, delim, forward)?, *expected);
      assert_eq!(split_part_eval(text, delim, backward)?, *expected);
    }
    assert_eq!(split_part_eval(text, delim, count + 1)?, "");
    assert_eq!(split_part_eval(text, delim, -count - 1)?, "");
    assert_eq!(split_part_eval(text, delim, i64::MIN)?, "");
    assert_eq!(split_part_eval(text, delim, i64::MAX)?, "");
  }
  assert_eq!(split_part_eval("aaa", "aa", -1)?, "a");
  assert_eq!(split_part_eval("aaa", "aa", -2)?, "");
  assert_eq!(split_part_eval("ααα", "αα", -1)?, "α");
  // Empty delimiter returns the whole text for fields 1 and -1 only.
  assert_eq!(split_part_eval("abc", "", 1)?, "abc");
  assert_eq!(split_part_eval("abc", "", -1)?, "abc");
  assert_eq!(split_part_eval("abc", "", 2)?, "");
  assert_eq!(split_part_eval("abc", "", -2)?, "");
  assert!(matches!(
    split_part_eval("abc", "", 0),
    Err(Error::InvalidArgument(_))
  ));
  assert!(matches!(
    split_part_eval("a,b", ",", 0),
    Err(Error::InvalidArgument(_))
  ));
  Ok(())
}
