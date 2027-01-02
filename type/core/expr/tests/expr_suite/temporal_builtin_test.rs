//! Calendar arithmetic, LIKE ESCAPE and variadic string/math built-ins.

use anydb_base::{Datum, Error as BaseError, OwnedDatum, SqlInterval};
use anydb_expr::{BinaryOp, Error, ExprId, ExprNode, FuncId};
use anydb_spi_type::SqlType;

use crate::{
  shared::text_of,
  support::{cast_at as cast, eval},
};

fn binary(op: BinaryOp, left: u32, right: u32) -> ExprNode {
  ExprNode::Binary {
    op,
    left: ExprId(left),
    right: ExprId(right),
  }
}

/// Evaluates `nodes[root]` and casts the result to text for comparison.
fn eval_text(node_li: &mut Vec<ExprNode>, root: u32) -> Result<String, Error> {
  node_li.push(cast(root, SqlType::Text));
  let value = eval(node_li, &[], ExprId(root + 1))?;
  Ok(String::from(text_of(&value)))
}

#[test]
fn date_and_timestamp_arithmetic_follow_postgresql_type() -> Result<(), Error> {
  let node_li = [
    ExprNode::Text("2020-01-02"),
    cast(0, SqlType::Date),
    ExprNode::Int4(1),
    binary(BinaryOp::Add, 1, 2),
    ExprNode::Text("2020-01-01"),
    cast(4, SqlType::Date),
    binary(BinaryOp::Sub, 1, 5),
  ];
  let day = eval(&node_li, &[], ExprId(3))?;
  assert!(matches!(day.as_datum(), Datum::Date(_)));
  let diff = eval(&node_li, &[], ExprId(6))?;
  assert_eq!(diff.as_datum(), Datum::Int4(1));
  Ok(())
}

#[test]
fn timestamp_plus_interval_applies_calendar_month() -> Result<(), Error> {
  let node_li = [
    ExprNode::Text("2020-03-01 00:00:00"),
    cast(0, SqlType::Timestamp),
    ExprNode::Text("1 month"),
    cast(2, SqlType::Interval),
    binary(BinaryOp::Add, 1, 3),
    ExprNode::Text("2020-04-01 00:00:00"),
    cast(5, SqlType::Timestamp),
  ];
  let actual = eval(&node_li, &[], ExprId(4))?;
  let expected = eval(&node_li, &[], ExprId(6))?;
  assert_eq!(actual.as_datum(), expected.as_datum());
  Ok(())
}

#[test]
fn interval_addition_normalizes_the_time_part() -> Result<(), Error> {
  let mut node_li = vec![
    ExprNode::Text("1 day"),
    cast(0, SqlType::Interval),
    ExprNode::Text("2 hours"),
    cast(2, SqlType::Interval),
    binary(BinaryOp::Sub, 1, 3),
  ];
  assert_eq!(eval_text(&mut node_li, 4)?, "22:00:00".to_string());
  Ok(())
}

#[test]
fn two_part_clock_parses_as_hour_minute() -> Result<(), Error> {
  let case_li = [
    ("01:30", 5_400_000_000_i64),
    ("-01:30", -5_400_000_000_i64),
    // A dotted second part flips the reading to `MM:SS.fff`.
    ("01:30.5", 90_500_000_i64),
  ];
  for (text, micro) in case_li {
    let node_li = [ExprNode::Text(text), cast(0, SqlType::Interval)];
    assert_eq!(
      eval(&node_li, &[], ExprId(1))?.as_datum(),
      Datum::Interval(SqlInterval {
        month: 0,
        day: 0,
        micro,
      }),
      "{text}"
    );
  }
  Ok(())
}

#[test]
fn time_plus_interval_wraps_within_one_day() -> Result<(), Error> {
  let mut node_li = vec![
    ExprNode::Text("23:00:00"),
    cast(0, SqlType::Time),
    ExprNode::Text("2 hours"),
    cast(2, SqlType::Interval),
    binary(BinaryOp::Add, 1, 3),
  ];
  assert_eq!(eval_text(&mut node_li, 4)?, "01:00:00".to_string());
  Ok(())
}

#[test]
fn interval_addition_accepts_date_and_time_as_the_left_operand() -> Result<(), Error> {
  let node_li = [
    ExprNode::Text("1 day"),
    cast(0, SqlType::Interval),
    ExprNode::Text("2020-01-02"),
    cast(2, SqlType::Date),
    binary(BinaryOp::Add, 1, 3),
    ExprNode::Text("2020-01-03 00:00:00"),
    cast(5, SqlType::Timestamp),
  ];
  assert_eq!(
    eval(&node_li, &[], ExprId(4))?.as_datum(),
    eval(&node_li, &[], ExprId(6))?.as_datum()
  );

  let mut time_li = vec![
    ExprNode::Text("2 hours"),
    cast(0, SqlType::Interval),
    ExprNode::Text("23:00:00"),
    cast(2, SqlType::Time),
    binary(BinaryOp::Add, 1, 3),
  ];
  assert_eq!(eval_text(&mut time_li, 4)?, "01:00:00".to_string());
  Ok(())
}

#[test]
fn greatest_and_least_ignore_null_argument() -> Result<(), Error> {
  let greatest = [
    ExprNode::Null,
    ExprNode::Int4(5),
    ExprNode::Int4(3),
    ExprNode::FuncCall {
      id: FuncId::Greatest,
      arg_li: 0..3,
    },
  ];
  let arg_li = [ExprId(0), ExprId(1), ExprId(2)];
  assert_eq!(
    eval(&greatest, &arg_li, ExprId(3))?.as_datum(),
    Datum::Int4(5)
  );

  let least = [
    ExprNode::Null,
    ExprNode::Int4(5),
    ExprNode::Int4(3),
    ExprNode::FuncCall {
      id: FuncId::Least,
      arg_li: 0..3,
    },
  ];
  assert_eq!(eval(&least, &arg_li, ExprId(3))?.as_datum(), Datum::Int4(3));

  let all_null = [
    ExprNode::Null,
    ExprNode::Null,
    ExprNode::FuncCall {
      id: FuncId::Greatest,
      arg_li: 0..2,
    },
  ];
  let null_arg_li = [ExprId(0), ExprId(1)];
  assert!(
    eval(&all_null, &null_arg_li, ExprId(2))?
      .as_datum()
      .is_null()
  );
  Ok(())
}

#[test]
fn string_overload_evaluate_optional_argument() -> Result<(), Error> {
  let substr = [
    ExprNode::Text("abcdef"),
    ExprNode::Int4(2),
    ExprNode::Int4(3),
    ExprNode::FuncCall {
      id: FuncId::Substr,
      arg_li: 0..3,
    },
  ];
  let arg_li = [ExprId(0), ExprId(1), ExprId(2)];
  assert_eq!(text_of(&eval(&substr, &arg_li, ExprId(3))?), "bcd");

  // A two-argument `substr` with a start at or below the first character
  // returns the whole string, including the `i64` lower bound.
  let two_arg = [ExprId(0), ExprId(1)];
  for start in [i64::MIN, i64::MIN + 1, -3, 0] {
    let node_li = [
      ExprNode::Text("abcdef"),
      ExprNode::Int8(start),
      ExprNode::FuncCall {
        id: FuncId::Substr,
        arg_li: 0..2,
      },
    ];
    assert_eq!(
      text_of(&eval(&node_li, &two_arg, ExprId(2))?),
      "abcdef",
      "{start}"
    );
  }
  // A start below the first character consumes the three-argument length.
  let underflow = [
    ExprNode::Text("abcdef"),
    ExprNode::Int8(i64::MIN),
    ExprNode::Int8(3),
    ExprNode::FuncCall {
      id: FuncId::Substr,
      arg_li: 0..3,
    },
  ];
  assert_eq!(text_of(&eval(&underflow, &arg_li, ExprId(3))?), "");

  let lpad = [
    ExprNode::Text("7"),
    ExprNode::Int4(3),
    ExprNode::Text("0"),
    ExprNode::FuncCall {
      id: FuncId::Lpad,
      arg_li: 0..3,
    },
  ];
  assert_eq!(text_of(&eval(&lpad, &arg_li, ExprId(3))?), "007");
  Ok(())
}

#[test]
fn non_positive_year_text_is_rejected() {
  let text_li = [
    "0000-01-01",
    "{0000-01-01}",
    "0000-01-01 00:00:00",
    "{0000-01-01 00:00:00}",
    "+000000-01-01",
    "-0001-01-01",
  ];
  let type_li = [
    SqlType::Date,
    SqlType::Timestamp,
    SqlType::DateArray,
    SqlType::TimestampArray,
  ];
  for text in text_li {
    for to in type_li {
      let node_li = [ExprNode::Text(text), cast(0, to)];
      if to.is_array() && !text.starts_with('{') {
        assert!(
          matches!(
            eval(&node_li, &[], ExprId(1)),
            Err(Error::Base(err))
              if matches!(*err, BaseError::InvalidText("expected '{' in array literal"))
          ),
          "{text} must not cast to {to:?}"
        );
      } else {
        assert!(
          matches!(
            eval(&node_li, &[], ExprId(1)),
            Err(Error::NumericInvalid("invalid timestamp text"))
          ),
          "{text} must not cast to {to:?}"
        );
      }
    }
  }

  // A positive input year stays valid even when the UTC offset moves the
  // instant into the previous calendar year.
  let ok_li = [
    ("0001-01-01T00:00:00+02:00", SqlType::Timestamp),
    ("{0001-01-01T00:00:00+02:00}", SqlType::TimestampArray),
  ];
  for (text, to) in ok_li {
    let node_li = [ExprNode::Text(text), cast(0, to)];
    let evaluated = eval(&node_li, &[], ExprId(1)).expect("valid 0001 timestamp cast");
    match to {
      SqlType::Timestamp => assert!(matches!(evaluated, OwnedDatum::Timestamp(_))),
      SqlType::TimestampArray => {
        let OwnedDatum::Array(arr) = evaluated else {
          panic!("expected timestamp array, got {evaluated:?}");
        };
        assert_eq!(arr.as_ref().elem_type(), SqlType::Timestamp);
        assert_eq!(arr.as_ref().len(), 1);
      }
      other => panic!("unexpected type {other:?}"),
    }
  }
}

#[test]
fn like_escape_uses_the_explicit_character() -> Result<(), Error> {
  let node_li = [
    ExprNode::Text("a%c"),
    ExprNode::Text(r"a\%c"),
    ExprNode::Text("\\"),
    ExprNode::FuncCall {
      id: FuncId::Like,
      arg_li: 0..3,
    },
  ];
  let arg_li = [ExprId(0), ExprId(1), ExprId(2)];
  assert_eq!(
    eval(&node_li, &arg_li, ExprId(3))?.as_datum(),
    Datum::Bool(true)
  );

  let custom = [
    ExprNode::Text("a%c"),
    ExprNode::Text("a#%c"),
    ExprNode::Text("#"),
    ExprNode::FuncCall {
      id: FuncId::Like,
      arg_li: 0..3,
    },
  ];
  assert_eq!(
    eval(&custom, &arg_li, ExprId(3))?.as_datum(),
    Datum::Bool(true)
  );
  Ok(())
}

#[test]
fn interval_parse_handles_day_clock_exact_large_micros_and_rejects_sci_and_overflow()
-> Result<(), Error> {
  for (text, expected) in [
    (
      "1 2:00:00",
      SqlInterval {
        month: 0,
        day: 1,
        micro: 7_200_000_000,
      },
    ),
    (
      "-1 2:00:00",
      SqlInterval {
        month: 0,
        day: -1,
        micro: -7_200_000_000,
      },
    ),
    // Exact integer arithmetic preserves 2^53 + 1 microseconds without f64 rounding.
    (
      "9007199254740993 us",
      SqlInterval {
        month: 0,
        day: 0,
        micro: 9_007_199_254_740_993,
      },
    ),
    (
      "-9007199254740993 us",
      SqlInterval {
        month: 0,
        day: 0,
        micro: -9_007_199_254_740_993,
      },
    ),
    (
      "-2562047788:00:54.775808",
      SqlInterval {
        month: 0,
        day: 0,
        micro: i64::MIN,
      },
    ),
    (
      "2562047788:00:54.775807",
      SqlInterval {
        month: 0,
        day: 0,
        micro: i64::MAX,
      },
    ),
  ] {
    let node_li = [ExprNode::Text(text), cast(0, SqlType::Interval)];
    assert_eq!(
      eval(&node_li, &[], ExprId(1))?.as_datum(),
      Datum::Interval(expected),
      "{text}"
    );
  }

  for invalid in [
    "1e2:00:00",
    "01:1e1:00",
    "01:02:1e1",
    "1.5:00:00",
    "1e3 seconds",
    "",
  ] {
    let node_li = [ExprNode::Text(invalid), cast(0, SqlType::Interval)];
    assert!(
      matches!(
        eval(&node_li, &[], ExprId(1)),
        Err(Error::InvalidArgument(_))
      ),
      "{invalid}"
    );
  }

  for overflow in [
    "1000000000 years",
    "9223372036854775808 us",
    "3000000000 hours",
    "2562047788:00:54.775808",
    "3000000000:00:00",
    "9223372036854775807:00:00",
    "99999999999999999999:00:00",
    "1 2562047788:00:54.775808",
  ] {
    let node_li = [ExprNode::Text(overflow), cast(0, SqlType::Interval)];
    assert!(
      matches!(
        eval(&node_li, &[], ExprId(1)),
        Err(Error::NumericOutOfRange("interval"))
      ),
      "{overflow}"
    );
  }
  Ok(())
}
