//! Session-zone calendar built-ins: truncation units, full `extract` fields
//! and interval arithmetic.

use anydb_base::{Datum, OwnedDatum, SqlInterval};
use anydb_expr::{BinaryOp, Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, eval_row};
use jiff::{Timestamp, tz::TimeZone};

type TestResult = Result<(), Error>;

fn eval(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: ExprId,
  col_li: &[Datum<'_>],
  zone: Option<&TimeZone>,
) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(col_li, &[]).with_time_zone(zone);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn call(id: FuncId, arg_len: u32) -> ExprNode {
  ExprNode::FuncCall {
    id,
    arg_li: 0..arg_len,
  }
}

fn stamp(text: &str) -> Timestamp {
  text.parse().expect("timestamp")
}

fn numeric(value: &OwnedDatum) -> f64 {
  match value.as_datum() {
    Datum::Numeric(value) => value.to_f64_lossy().expect("finite numeric"),
    other => panic!("expected numeric, got {other:?}"),
  }
}

fn truncated(value: OwnedDatum) -> Timestamp {
  match value.as_datum() {
    Datum::Timestamp(value) => value,
    other => panic!("expected timestamp, got {other:?}"),
  }
}

fn extract_field(field: &'static str, source: Datum<'_>) -> Result<f64, Error> {
  let node_li = [
    ExprNode::Text(field),
    ExprNode::Column(0),
    call(FuncId::Extract, 2),
  ];
  eval(
    &node_li,
    &[ExprId(0), ExprId(1)],
    ExprId(2),
    &[source],
    None,
  )
  .map(|value| numeric(&value))
}

#[test]
fn date_trunc_units_follow_the_calendar() -> TestResult {
  let cases = [
    ("week", "2024-01-03T12:34:56Z", "2024-01-01T00:00:00Z"),
    ("days", "2024-01-03T12:34:56Z", "2024-01-03T00:00:00Z"),
    ("hours", "2024-01-03T12:34:56Z", "2024-01-03T12:00:00Z"),
    ("decade", "2024-06-01T00:00:00Z", "2020-01-01T00:00:00Z"),
    ("century", "2000-06-01T00:00:00Z", "1901-01-01T00:00:00Z"),
    ("millennium", "2000-06-01T00:00:00Z", "1001-01-01T00:00:00Z"),
  ];
  for (field, input, want) in cases {
    let node_li = [
      ExprNode::Text(field),
      ExprNode::Column(0),
      call(FuncId::DateTruncTs, 2),
    ];
    let out = eval(
      &node_li,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[Datum::Timestamp(stamp(input))],
      None,
    )?;
    assert_eq!(truncated(out), stamp(want), "{field}");
  }
  Ok(())
}

#[test]
fn date_trunc_uses_the_session_or_explicit_zone() -> TestResult {
  let instant = stamp("2024-01-01T20:30:00Z");
  // 04:30 on the next day in UTC+8.
  let node_li = [
    ExprNode::Text("day"),
    ExprNode::Column(0),
    call(FuncId::DateTrunc, 2),
  ];
  let shanghai = TimeZone::get("Asia/Shanghai").expect("zone");
  let out = eval(
    &node_li,
    &[ExprId(0), ExprId(1)],
    ExprId(2),
    &[Datum::Timestamp(instant)],
    Some(&shanghai),
  )?;
  assert_eq!(truncated(out), stamp("2024-01-01T16:00:00Z"));

  // The three-argument form takes the zone from its own argument.
  let node_li = [
    ExprNode::Text("day"),
    ExprNode::Column(0),
    ExprNode::Text("Asia/Shanghai"),
    call(FuncId::DateTruncTz, 3),
  ];
  let out = eval(
    &node_li,
    &[ExprId(0), ExprId(1), ExprId(2)],
    ExprId(3),
    &[Datum::Timestamp(instant)],
    None,
  )?;
  assert_eq!(truncated(out), stamp("2024-01-01T16:00:00Z"));
  Ok(())
}

#[test]
fn date_trunc_interval_keeps_higher_fields() -> TestResult {
  let input = SqlInterval {
    month: 14,
    day: 3,
    micro: 2 * 3_600_000_000 + 34 * 60_000_000 + 56_000_000 + 789_000,
  };
  let node_li = [
    ExprNode::Text("hour"),
    ExprNode::Column(0),
    call(FuncId::DateTruncInterval, 2),
  ];
  let out = eval(
    &node_li,
    &[ExprId(0), ExprId(1)],
    ExprId(2),
    &[Datum::Interval(input)],
    None,
  )?;
  assert_eq!(
    out.as_datum(),
    Datum::Interval(SqlInterval {
      month: 14,
      day: 3,
      micro: 2 * 3_600_000_000,
    })
  );

  let node_li = [
    ExprNode::Text("month"),
    ExprNode::Column(0),
    call(FuncId::DateTruncInterval, 2),
  ];
  let out = eval(
    &node_li,
    &[ExprId(0), ExprId(1)],
    ExprId(2),
    &[Datum::Interval(input)],
    None,
  )?;
  assert_eq!(
    out.as_datum(),
    Datum::Interval(SqlInterval {
      month: 14,
      day: 0,
      micro: 0,
    })
  );
  Ok(())
}

#[test]
fn extract_covers_every_calendar_field() -> TestResult {
  let source = Datum::Timestamp(stamp("2024-01-07T12:00:00Z"));
  for (field, want) in [
    ("dow", 0.0),
    ("isodow", 7.0),
    ("isoyear", 2024.0),
    ("decade", 202.0),
    ("century", 21.0),
    ("millennium", 3.0),
    ("epoch", 1_704_628_800.0),
    ("julian", 2_460_317.0),
    ("timezone", 0.0),
  ] {
    assert_eq!(extract_field(field, source)?, want, "{field}");
  }
  Ok(())
}

#[test]
fn extract_time_and_timetz_report_offsets() -> TestResult {
  let micro = 13 * 3_600_000_000 + 45 * 60_000_000 + 30_500_000;
  for (field, want) in [
    ("hour", 13.0),
    ("minute", 45.0),
    ("second", 30.5),
    ("timezone", 0.0),
  ] {
    assert_eq!(extract_field(field, Datum::Time(micro))?, want, "{field}");
  }
  for (field, want) in [
    ("timezone", 19_800.0),
    ("timezone_hour", 5.0),
    ("timezone_minute", 30.0),
  ] {
    assert_eq!(
      extract_field(field, Datum::TimeTz(micro, 19_800))?,
      want,
      "{field}"
    );
  }
  Ok(())
}

#[test]
fn extract_timezone_fields_follow_the_session_zone() -> TestResult {
  let shanghai = TimeZone::get("Asia/Shanghai").expect("zone");
  let source = Datum::Timestamp(stamp("2024-01-01T00:00:00Z"));
  for (field, want) in [
    ("timezone", 28_800.0),
    ("timezone_hour", 8.0),
    ("timezone_minute", 0.0),
  ] {
    let node_li = [
      ExprNode::Text(field),
      ExprNode::Column(0),
      call(FuncId::Extract, 2),
    ];
    let value = eval(
      &node_li,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[source],
      Some(&shanghai),
    )?;
    assert_eq!(numeric(&value), want, "{field}");
  }
  Ok(())
}

#[test]
fn at_time_zone_interval_offsets_an_instant() -> TestResult {
  let instant = stamp("2024-01-01T00:00:00Z");
  let offset = SqlInterval {
    month: 0,
    day: 0,
    micro: 8 * 3_600_000_000,
  };
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    call(FuncId::TimestampToTz, 2),
  ];
  let out = eval(
    &node_li,
    &[ExprId(0), ExprId(1)],
    ExprId(2),
    &[
      Datum::Interval(offset),
      Datum::Timestamp(stamp("2024-01-01T08:00:00Z")),
    ],
    None,
  )?;
  assert_eq!(out.as_datum(), Datum::Timestamp(instant));
  Ok(())
}

#[test]
fn date_subtraction_counts_days() -> TestResult {
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Sub,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let out = eval(
    &node_li,
    &[],
    ExprId(2),
    &[Datum::Date(19_723), Datum::Date(19_718)],
    None,
  )?;
  assert_eq!(out.as_datum(), Datum::Int4(5));
  Ok(())
}
