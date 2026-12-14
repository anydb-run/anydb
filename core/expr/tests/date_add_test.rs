//! MySQL `date_add(base, interval)` built-in.

use anydb_base::{Datum, OwnedDatum, SqlInterval};
use anydb_expr::{Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, eval_row};
use jiff::Timestamp;

type TestResult = Result<(), Error>;

fn eval(base: Datum<'_>, interval: SqlInterval) -> Result<OwnedDatum, Error> {
  eval_with(FuncId::DateAdd, base, interval)
}

fn eval_with(id: FuncId, base: Datum<'_>, interval: SqlInterval) -> Result<OwnedDatum, Error> {
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::FuncCall { id, arg_li: 0..2 },
  ];
  let ir = ExprIr::new(&node_li, &[ExprId(0), ExprId(1)]);
  let col_li = [base, Datum::Interval(interval)];
  let ctx = EvalCtx::new(&col_li, &[]);
  eval_row(&ir, ExprId(2), &ctx).map(Datum::into_owned)
}

fn stamp(text: &str) -> Timestamp {
  text.parse().expect("timestamp")
}

fn timestamp(value: OwnedDatum) -> Timestamp {
  match value.as_datum() {
    Datum::Timestamp(value) => value,
    other => panic!("expected timestamp, got {other:?}"),
  }
}

fn month_interval(month: i32) -> SqlInterval {
  SqlInterval {
    month,
    day: 0,
    micro: 0,
  }
}

#[test]
fn date_add_shifts_whole_months() -> TestResult {
  let out = eval(
    Datum::Timestamp(stamp("1997-07-01T00:00:00Z")),
    month_interval(3),
  )?;
  assert_eq!(timestamp(out), stamp("1997-10-01T00:00:00Z"));
  Ok(())
}

#[test]
fn date_add_accepts_a_date_argument() -> TestResult {
  let day = 10_055;
  let out = eval(Datum::Date(day), month_interval(1))?;
  assert_eq!(timestamp(out), stamp("1997-08-13T00:00:00Z"));
  Ok(())
}

#[test]
fn date_add_clamps_a_leap_day() -> TestResult {
  let out = eval(
    Datum::Timestamp(stamp("2024-02-29T12:34:56Z")),
    month_interval(12),
  )?;
  assert_eq!(timestamp(out), stamp("2025-02-28T12:34:56Z"));
  Ok(())
}

#[test]
fn date_add_accepts_a_negative_interval() -> TestResult {
  let out = eval(
    Datum::Timestamp(stamp("2024-03-31T00:00:00Z")),
    month_interval(-1),
  )?;
  assert_eq!(timestamp(out), stamp("2024-02-29T00:00:00Z"));
  Ok(())
}

#[test]
fn date_add_keeps_sub_day_components() -> TestResult {
  let out = eval(
    Datum::Timestamp(stamp("2024-01-01T01:02:03.000004Z")),
    SqlInterval {
      month: 0,
      day: 1,
      micro: 3_600_000_000,
    },
  )?;
  assert_eq!(timestamp(out), stamp("2024-01-02T02:02:03.000004Z"));
  Ok(())
}

#[test]
fn date_add_with_an_empty_interval_is_the_identity() -> TestResult {
  let out = eval(
    Datum::Timestamp(stamp("2024-01-01T00:00:00Z")),
    month_interval(0),
  )?;
  assert_eq!(timestamp(out), stamp("2024-01-01T00:00:00Z"));
  Ok(())
}

#[test]
fn date_add_rejects_an_out_of_range_interval() -> TestResult {
  let err = eval(
    Datum::Timestamp(stamp("2024-01-01T00:00:00Z")),
    month_interval(i32::MAX),
  )
  .expect_err("an out-of-range month count must not wrap");
  assert!(matches!(err, Error::NumericOutOfRange(_)));
  Ok(())
}

#[test]
fn date_sub_removes_whole_days() -> TestResult {
  let out = eval_with(
    FuncId::DateSub,
    Datum::Timestamp(stamp("1998-12-01T00:00:00Z")),
    SqlInterval {
      month: 0,
      day: 108,
      micro: 0,
    },
  )?;
  assert_eq!(timestamp(out), stamp("1998-08-15T00:00:00Z"));
  Ok(())
}

#[test]
fn date_sub_clamps_a_leap_day() -> TestResult {
  let out = eval_with(
    FuncId::DateSub,
    Datum::Timestamp(stamp("2024-03-31T00:00:00Z")),
    month_interval(1),
  )?;
  assert_eq!(timestamp(out), stamp("2024-02-29T00:00:00Z"));
  Ok(())
}
