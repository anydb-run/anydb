//! Round-two edge cases: calendar formatting, CASE tail jumps, array append,
//! operator dispatch order and dialect policies.

use anydb_base::{Datum, OwnedDatum, SqlArray, SqlDecimal, SqlInterval};
use anydb_expr::{
  BinaryOp, Error, EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, UnaryOp, eval_row,
};
use anydb_spi_type::SqlType;
use jiff::Timestamp;

use crate::support::{MARIADB_POLICY, ORACLE_POLICY, call_len as call, unary};

fn eval(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: ExprId,
  col_li: &[Datum<'_>],
  policy: EvalPolicy,
) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(col_li, &[]).with_policy(policy);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn text(value: &OwnedDatum) -> &str {
  value.as_datum().as_text().expect("text result")
}

/// Timestamp at `day` days after the Unix epoch.
fn day(day: i64) -> Datum<'static> {
  Datum::Timestamp(Timestamp::from_microsecond(day * 86_400_000_000).expect("valid timestamp"))
}

#[test]
fn age_returns_a_calendar_interval() -> Result<(), Error> {
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    call(FuncId::Age, 2),
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  let one = [day(1), day(0)];
  assert_eq!(
    eval(&node_li, &arg_li, ExprId(2), &one, EvalPolicy::PG)?.as_datum(),
    Datum::Interval(SqlInterval {
      month: 0,
      day: 1,
      micro: 0,
    })
  );

  let two = [day(2), day(0)];
  assert_eq!(
    eval(&node_li, &arg_li, ExprId(2), &two, EvalPolicy::PG)?.as_datum(),
    Datum::Interval(SqlInterval {
      month: 0,
      day: 2,
      micro: 0,
    })
  );
  Ok(())
}

#[test]
fn cyclic_case_default_stops_at_the_frame_bound() {
  // `CASE WHEN false THEN false ELSE <itself> END` never grows the task stack,
  // so the evaluator must count the tail jump instead.
  let node_li = [
    ExprNode::Bool(false),
    ExprNode::Case {
      when_li: 0..2,
      default: ExprId(1),
    },
  ];
  let arg_li = [ExprId(0), ExprId(0)];
  assert!(matches!(
    eval(&node_li, &arg_li, ExprId(1), &[], EvalPolicy::PG),
    Err(Error::StackOverflow(_))
  ));
}

#[test]
fn cyclic_empty_case_default_stops_at_the_frame_bound() {
  // An arm-less `CASE ... ELSE <itself> END` also tail-jumps without pushing
  // a frame, so the empty-arm path must share the same tail budget.
  let node_li = [ExprNode::Case {
    when_li: 0..0,
    default: ExprId(0),
  }];
  assert!(matches!(
    eval(&node_li, &[], ExprId(0), &[], EvalPolicy::PG),
    Err(Error::StackOverflow(_))
  ));
}

#[test]
fn array_append_adopts_packed_element_value() -> Result<(), Error> {
  let node_li = [
    ExprNode::Text("{1.5,2.5}"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::NumericArray,
      type_mod: -1,
    },
    ExprNode::Text("3.5"),
    ExprNode::Cast {
      arg: ExprId(2),
      to: SqlType::Numeric,
      type_mod: -1,
    },
    call(FuncId::ArrayAppend, 2),
  ];
  let arg_li = [ExprId(1), ExprId(3)];
  let value = eval(&node_li, &arg_li, ExprId(4), &[], EvalPolicy::PG)?;
  let OwnedDatum::Array(arr) = value else {
    panic!("array_append must return an array");
  };
  assert_eq!(arr.to_string(), "{1.5,2.5,3.5}");
  Ok(())
}

#[test]
fn division_checks_operand_type_before_zero_policy() {
  let text_zero = [
    ExprNode::Text("abc"),
    ExprNode::Int4(0),
    div(ExprId(0), ExprId(1)),
  ];
  for policy in [EvalPolicy::PG, MARIADB_POLICY] {
    assert!(matches!(
      eval(&text_zero, &[], ExprId(2), &[], policy),
      Err(Error::MissingOperator(_))
    ));
  }

  let date_zero = [
    ExprNode::Column(0),
    ExprNode::Int4(0),
    div(ExprId(0), ExprId(1)),
  ];
  let col_li = [Datum::Date(0)];
  assert!(matches!(
    eval(&date_zero, &[], ExprId(2), &col_li, EvalPolicy::PG),
    Err(Error::MissingOperator(_))
  ));
}

#[test]
fn numeric_special_modulo_and_division_raise_division_by_zero() -> Result<(), Error> {
  use SqlDecimal::{Infinity, NaN, NegInfinity};
  assert!(matches!(
    numeric_pair(Infinity, SqlDecimal::from(0_i32), BinaryOp::Mod),
    Err(Error::DivisionByZero)
  ));
  assert!(matches!(
    numeric_pair(NegInfinity, SqlDecimal::from(0_i32), BinaryOp::Mod),
    Err(Error::DivisionByZero)
  ));
  assert!(is_numeric(
    &numeric_pair(NaN, SqlDecimal::from(0_i32), BinaryOp::Mod)?,
    &NaN
  ));
  assert!(matches!(
    numeric_pair(Infinity, SqlDecimal::from(0_i32), BinaryOp::Div),
    Err(Error::DivisionByZero)
  ));
  assert!(is_numeric(
    &numeric_pair(Infinity, Infinity, BinaryOp::Sub)?,
    &NaN
  ));
  assert!(is_numeric(
    &numeric_pair(SqlDecimal::from(5_i32), Infinity, BinaryOp::Mod)?,
    &SqlDecimal::from(5_i32)
  ));
  Ok(())
}

#[test]
fn negation_and_absolute_saturate_under_mariadb() -> Result<(), Error> {
  let negate = [ExprNode::Int1(-128), unary(UnaryOp::Neg, ExprId(0))];
  assert_eq!(
    eval(&negate, &[], ExprId(1), &[], MARIADB_POLICY)?.as_datum(),
    Datum::Int1(127)
  );
  assert!(matches!(
    eval(&negate, &[], ExprId(1), &[], EvalPolicy::PG),
    Err(Error::NumericOutOfRange(_))
  ));

  let absolute = [ExprNode::Int1(-128), unary(UnaryOp::Abs, ExprId(0))];
  assert_eq!(
    eval(&absolute, &[], ExprId(1), &[], MARIADB_POLICY)?.as_datum(),
    Datum::Int1(127)
  );
  Ok(())
}

#[test]
fn boolean_predicate_rejects_non_boolean_operand() -> Result<(), Error> {
  let case_li = [
    (Datum::Bool(true), UnaryOp::IsTrue, Datum::Bool(true)),
    (Datum::Bool(false), UnaryOp::IsTrue, Datum::Bool(false)),
    (Datum::Null, UnaryOp::IsTrue, Datum::Bool(false)),
    (Datum::Bool(true), UnaryOp::IsFalse, Datum::Bool(false)),
    (Datum::Bool(false), UnaryOp::IsFalse, Datum::Bool(true)),
    (Datum::Null, UnaryOp::IsFalse, Datum::Bool(false)),
  ];
  for (value, op, expected) in case_li {
    let node_li = [ExprNode::Column(0), unary(op, ExprId(0))];
    assert_eq!(
      eval(&node_li, &[], ExprId(1), &[value], EvalPolicy::PG)?.as_datum(),
      expected,
      "{op:?} {value:?}"
    );
  }
  for (value, op) in [
    (Datum::Int4(1), UnaryOp::IsTrue),
    (Datum::Text("true"), UnaryOp::IsFalse),
  ] {
    let node_li = [ExprNode::Column(0), unary(op, ExprId(0))];
    assert!(
      matches!(
        eval(&node_li, &[], ExprId(1), &[value], EvalPolicy::PG),
        Err(Error::TypeMismatch(_))
      ),
      "{op:?} {value:?}"
    );
  }
  Ok(())
}

#[test]
fn concat_builtin_follows_the_null_policy() -> Result<(), Error> {
  let node_li = [ExprNode::Null, ExprNode::Text("a"), call(FuncId::Concat, 2)];
  let arg_li = [ExprId(0), ExprId(1)];
  // PostgreSQL and Oracle skip a NULL argument.
  let postgres = eval(&node_li, &arg_li, ExprId(2), &[], EvalPolicy::PG)?;
  assert_eq!(text(&postgres), "a");
  let oracle = eval(&node_li, &arg_li, ExprId(2), &[], ORACLE_POLICY)?;
  assert_eq!(text(&oracle), "a");
  // MariaDB propagates it.
  let mariadb = eval(&node_li, &arg_li, ExprId(2), &[], MARIADB_POLICY)?;
  assert!(mariadb.is_null());
  Ok(())
}

#[test]
fn float_text_output_uses_postgresql_special_spelling() -> Result<(), Error> {
  let value_li = [
    (Datum::Float4(f32::INFINITY), "Infinity"),
    (Datum::Float4(f32::NEG_INFINITY), "-Infinity"),
    (Datum::Float4(f32::NAN), "NaN"),
    (Datum::Float4(1.5), "1.5"),
    (Datum::Float8(f64::INFINITY), "Infinity"),
    (Datum::Float8(f64::NEG_INFINITY), "-Infinity"),
    (Datum::Float8(f64::NAN), "NaN"),
    (Datum::Float8(2.25), "2.25"),
  ];
  for (value, expected) in value_li {
    let cast_li = [
      ExprNode::Column(0),
      ExprNode::Cast {
        arg: ExprId(0),
        to: SqlType::Text,
        type_mod: -1,
      },
    ];
    assert_eq!(
      text(&eval(&cast_li, &[], ExprId(1), &[value], EvalPolicy::PG)?),
      expected,
      "cast {value:?}"
    );

    let concat_li = [ExprNode::Column(0), call(FuncId::Concat, 1)];
    let concat_arg_li = [ExprId(0)];
    assert_eq!(
      text(&eval(
        &concat_li,
        &concat_arg_li,
        ExprId(1),
        &[value],
        EvalPolicy::PG
      )?),
      expected,
      "concat {value:?}"
    );

    let format_li = [
      ExprNode::Text("%s"),
      ExprNode::Column(0),
      call(FuncId::Format, 2),
    ];
    let format_arg_li = [ExprId(0), ExprId(1)];
    assert_eq!(
      text(&eval(
        &format_li,
        &format_arg_li,
        ExprId(2),
        &[value],
        EvalPolicy::PG
      )?),
      expected,
      "format {value:?}"
    );
  }
  Ok(())
}

#[test]
fn similar_to_matches_newline_and_keeps_bracket_class() -> Result<(), Error> {
  // `%` matches a newline because `SIMILAR TO` compiles with the dotall flag.
  let newline = [
    ExprNode::Text("a\nb"),
    ExprNode::Text("a%b"),
    similar(ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&newline, &[], ExprId(2), &[], EvalPolicy::PG)?.as_datum(),
    Datum::Bool(true)
  );
  // `.` is an ordinary character in `SIMILAR TO`, not a wildcard.
  let literal_dot = [
    ExprNode::Text("a\nb"),
    ExprNode::Text("a.b"),
    similar(ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&literal_dot, &[], ExprId(2), &[], EvalPolicy::PG)?.as_datum(),
    Datum::Bool(false)
  );

  let negated = [
    ExprNode::Text("b"),
    ExprNode::Text("[^a]"),
    similar(ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&negated, &[], ExprId(2), &[], EvalPolicy::PG)?.as_datum(),
    Datum::Bool(true)
  );
  let rejected = [
    ExprNode::Text("a"),
    ExprNode::Text("[^a]"),
    similar(ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&rejected, &[], ExprId(2), &[], EvalPolicy::PG)?.as_datum(),
    Datum::Bool(false)
  );

  // `%` and `_` inside a bracket expression are literal characters.
  let percent = [
    ExprNode::Text("%"),
    ExprNode::Text("[%]"),
    similar(ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&percent, &[], ExprId(2), &[], EvalPolicy::PG)?.as_datum(),
    Datum::Bool(true)
  );
  let underscore = [
    ExprNode::Text("_"),
    ExprNode::Text("[_]"),
    similar(ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&underscore, &[], ExprId(2), &[], EvalPolicy::PG)?.as_datum(),
    Datum::Bool(true)
  );
  Ok(())
}

#[test]
fn timetz_comparison_uses_i128_utc_offset() -> Result<(), Error> {
  let case_li = [
    // `i64::MIN - offset` overflows i64 but stays negative in i128.
    (
      Datum::TimeTz(i64::MIN, 3600),
      Datum::TimeTz(i64::MIN, 0),
      BinaryOp::Lt,
    ),
    // `i64::MAX + offset` overflows i64 but stays greater in i128.
    (
      Datum::TimeTz(i64::MAX, -3600),
      Datum::TimeTz(i64::MAX, 0),
      BinaryOp::Gt,
    ),
    // Equal UTC instants order the larger east offset first, matching
    // PostgreSQL's west-positive zone field.
    (
      Datum::TimeTz(0, 0),
      Datum::TimeTz(3_600_000_000, 3600),
      BinaryOp::Gt,
    ),
  ];
  for (left, right, op) in case_li {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::Binary {
        op,
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    let col_li = [left, right];
    assert_eq!(
      eval(&node_li, &[], ExprId(2), &col_li, EvalPolicy::PG)?.as_datum(),
      Datum::Bool(true),
      "{left:?} {op:?} {right:?}"
    );
  }
  Ok(())
}

#[test]
fn timetz_comparison_orders_equal_instants_by_offset() -> Result<(), Error> {
  let node_li = [
    ExprNode::Text("13:00:00+01"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::TimeTz,
      type_mod: -1,
    },
    ExprNode::Text("12:00:00+00"),
    ExprNode::Cast {
      arg: ExprId(2),
      to: SqlType::TimeTz,
      type_mod: -1,
    },
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: ExprId(1),
      right: ExprId(3),
    },
  ];
  assert_eq!(
    eval(&node_li, &[], ExprId(4), &[], EvalPolicy::PG)?.as_datum(),
    Datum::Bool(true)
  );
  Ok(())
}

#[test]
fn timetz_array_operators_distinguish_offsets() -> Result<(), Error> {
  let plus_one = SqlArray::parse_pg_text(SqlType::TimeTz, b"{13:00:00+01}")?;
  let utc = SqlArray::parse_pg_text(SqlType::TimeTz, b"{12:00:00+00}")?;
  let array_li = [Datum::Array(plus_one.as_ref()), Datum::Array(utc.as_ref())];

  let eq_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert_eq!(
    eval(&eq_node, &[], ExprId(2), &array_li, EvalPolicy::PG)?.as_datum(),
    Datum::Bool(false)
  );

  let contains_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    call(FuncId::ArrayContains, 2),
  ];
  let func_arg_li = [ExprId(0), ExprId(1)];
  assert_eq!(
    eval(
      &contains_node,
      &func_arg_li,
      ExprId(2),
      &array_li,
      EvalPolicy::PG
    )?
    .as_datum(),
    Datum::Bool(false)
  );

  let any_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    call(FuncId::ArrayAnyEq, 2),
  ];
  let plus_one_needle = [Datum::TimeTz(46_800_000_000, 3_600), array_li[1]];
  assert_eq!(
    eval(
      &any_node,
      &func_arg_li,
      ExprId(2),
      &plus_one_needle,
      EvalPolicy::PG
    )?
    .as_datum(),
    Datum::Bool(false)
  );
  let matching_needle = [Datum::TimeTz(46_800_000_000, 3_600), array_li[0]];
  assert_eq!(
    eval(
      &any_node,
      &func_arg_li,
      ExprId(2),
      &matching_needle,
      EvalPolicy::PG
    )?
    .as_datum(),
    Datum::Bool(true)
  );
  Ok(())
}

#[test]
fn inet_comparison_uses_postgres_network_order() -> Result<(), Error> {
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let left = Datum::Inet("10.0.0.1/8".parse().unwrap());
  let right = Datum::Inet("10.0.0.0/32".parse().unwrap());
  assert_eq!(
    eval(&node_li, &[], ExprId(2), &[left, right], EvalPolicy::PG)?,
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval(&node_li, &[], ExprId(2), &[right, left], EvalPolicy::PG)?,
    OwnedDatum::Bool(false)
  );
  Ok(())
}

fn numeric_pair(left: SqlDecimal, right: SqlDecimal, op: BinaryOp) -> Result<OwnedDatum, Error> {
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let col_li = [Datum::Numeric(&left), Datum::Numeric(&right)];
  eval(&node_li, &[], ExprId(2), &col_li, EvalPolicy::PG)
}

fn is_numeric(value: &OwnedDatum, expected: &SqlDecimal) -> bool {
  matches!(value.as_datum(), Datum::Numeric(got) if got == expected)
}

fn div(left: ExprId, right: ExprId) -> ExprNode {
  ExprNode::Binary {
    op: BinaryOp::Div,
    left,
    right,
  }
}

fn similar(left: ExprId, right: ExprId) -> ExprNode {
  ExprNode::Binary {
    op: BinaryOp::SimilarTo,
    left,
    right,
  }
}
