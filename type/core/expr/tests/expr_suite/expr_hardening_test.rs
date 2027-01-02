//! Regressions for expression safety and dialect policy.

use anydb_base::{Datum, OwnedDatum, SqlInterval};
use anydb_expr::{Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, datum_to_text, eval_row};
use anydb_spi_type::SqlType;

fn eval_param(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: ExprId,
  param_li: &[Datum<'_>],
) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(&[], param_li);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn decode_base64(text: &'static str) -> Result<OwnedDatum, Error> {
  let node_li = [
    ExprNode::Text(text),
    ExprNode::Text("base64"),
    ExprNode::FuncCall {
      id: FuncId::Decode,
      arg_li: 0..2,
    },
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  eval_param(&node_li, &arg_li, ExprId(2), &[])
}

#[test]
fn base64_rejects_bad_padding_and_trailing_bit() {
  for (text, expected) in [
    ("TQ==", &[0x4d][..]),
    (" T Q =\r\n= ", &[0x4d][..]),
    ("TWE=", b"Ma".as_slice()),
    ("TWFu", b"Man".as_slice()),
    ("", &[][..]),
  ] {
    assert_eq!(
      decode_base64(text).expect("valid base64").as_datum(),
      Datum::Bytea(expected),
      "{text} must decode"
    );
  }
  let enc_node = [
    ExprNode::Bytea(b"Ma"),
    ExprNode::Text("base64"),
    ExprNode::FuncCall {
      id: FuncId::Encode,
      arg_li: 0..2,
    },
  ];
  assert_eq!(
    eval_param(&enc_node, &[ExprId(0), ExprId(1)], ExprId(2), &[])
      .expect("encode base64")
      .as_datum(),
    Datum::Text("TWE=")
  );
  // Missing padding truncates the final quartet, so `TQ`/`TWE` cannot be
  // accepted; data after `=` and non-zero padding bits are also invalid.
  for bad in [
    "TQ", "TWE", "TQ=", "TWFu=", "TQ==AAAA", "TQ=A", "TR==", "T===",
  ] {
    assert!(
      matches!(decode_base64(bad), Err(Error::InvalidArgument(_))),
      "{bad} must be rejected"
    );
  }
}

#[test]
fn fill_mode_reaches_month_and_day_name() {
  let stamp = [ExprNode::Param(0), ExprNode::Param(1)];
  let ir_node = [
    stamp[0].clone(),
    stamp[1].clone(),
    ExprNode::FuncCall {
      id: FuncId::ToChar,
      arg_li: 0..2,
    },
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  let padded = eval_param(
    &ir_node,
    &arg_li,
    ExprId(2),
    &[Datum::Date(18_262), Datum::Text("Month")],
  )
  .expect("format month");
  assert_eq!(padded.as_datum().as_text(), Some("January  "));

  let filled = eval_param(
    &ir_node,
    &arg_li,
    ExprId(2),
    &[Datum::Date(18_262), Datum::Text("FMMonth")],
  )
  .expect("format FMMonth");
  assert_eq!(filled.as_datum().as_text(), Some("January"));

  let day = eval_param(
    &ir_node,
    &arg_li,
    ExprId(2),
    &[Datum::Date(18_262), Datum::Text("FMDAY")],
  )
  .expect("format FMDAY");
  assert_eq!(day.as_datum().as_text(), Some("WEDNESDAY"));
}

fn cast_timetz(text: &'static str) -> Result<OwnedDatum, Error> {
  let node_li = [
    ExprNode::Text(text),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::TimeTz,
      type_mod: -1,
    },
  ];
  eval_param(&node_li, &[], ExprId(1), &[])
}

#[test]
fn timetz_offset_rejects_out_of_range_and_extra_field() {
  assert_eq!(
    cast_timetz("12:00:00+01:02")
      .expect("valid timetz")
      .as_datum(),
    Datum::TimeTz(43_200_000_000, 3_720)
  );
  for bad in [
    "12:00:00+01:60",
    "12:00:00+25:00",
    "12:00:00+01:02:03:04",
    "12:00:00+-5:-30",
    "12:00:00++1:00",
  ] {
    assert!(
      matches!(cast_timetz(bad), Err(Error::InvalidText(_))),
      "{bad} must be rejected"
    );
  }
}

#[test]
fn timetz_alignment_accepts_z_and_compact_offsets_rejects_short_minutes() {
  assert_eq!(
    cast_timetz("12:00:00Z").expect("UTC timetz").as_datum(),
    Datum::TimeTz(43_200_000_000, 0)
  );
  assert_eq!(
    cast_timetz("12:00:00+0530")
      .expect("compact positive offset")
      .as_datum(),
    Datum::TimeTz(43_200_000_000, 19_800)
  );
  assert_eq!(
    cast_timetz("12:00:00-0530")
      .expect("compact negative offset")
      .as_datum(),
    Datum::TimeTz(43_200_000_000, -19_800)
  );
  for bad in ["12:00:00+05:3", "12:00:00-05:3", "12:00:00+053"] {
    assert!(
      matches!(cast_timetz(bad), Err(Error::InvalidText(_))),
      "{bad} must be rejected"
    );
  }
}

#[test]
fn bit_cast_uses_two_complement_width() {
  let case_li = [
    (256_i64, 1, "0"),
    (255, 1, "1"),
    (256, 8, "00000000"),
    (255, 8, "11111111"),
    (-1, 8, "11111111"),
    (-2, 4, "1110"),
  ];
  for (value, width, want) in case_li {
    let node_li = [
      ExprNode::Int8(value),
      ExprNode::Cast {
        arg: ExprId(0),
        to: SqlType::Bit,
        type_mod: width,
      },
    ];
    let actual = eval_param(&node_li, &[], ExprId(1), &[]).expect("bit cast");
    assert!(
      matches!(actual, OwnedDatum::Bit(_)),
      "{value}::bit({width}) expected native Bit, got {actual:?}"
    );
    assert_eq!(
      datum_to_text(actual.as_datum()).as_deref(),
      Some(want),
      "{value}::bit({width})"
    );
  }
}

fn extract_quarter(month: i32) -> f64 {
  let node_li = [
    ExprNode::Text("quarter"),
    ExprNode::Param(0),
    ExprNode::FuncCall {
      id: FuncId::Extract,
      arg_li: 0..2,
    },
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  let interval = SqlInterval {
    month,
    day: 0,
    micro: 0,
  };
  let value = eval_param(&node_li, &arg_li, ExprId(2), &[Datum::Interval(interval)])
    .expect("extract quarter");
  match value.as_datum() {
    Datum::Numeric(value) => value.to_f64_lossy().expect("finite numeric"),
    other => panic!("expected numeric, got {other:?}"),
  }
}

#[test]
fn interval_quarter_follows_postgres_sign() {
  assert_eq!(extract_quarter(0), 1.0);
  assert_eq!(extract_quarter(3), 2.0);
  assert_eq!(extract_quarter(-3), -2.0);
  assert_eq!(extract_quarter(-2), -1.0);
}

#[test]
fn bit_cast_rejects_float_boolean_and_date_source() {
  let float = [
    ExprNode::Float8(1.5),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Bit,
      type_mod: -1,
    },
  ];
  assert!(matches!(
    eval_param(&float, &[], ExprId(1), &[]),
    Err(Error::InvalidCast(_))
  ));

  let boolean = [
    ExprNode::Bool(true),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::VarBit,
      type_mod: -1,
    },
  ];
  assert!(matches!(
    eval_param(&boolean, &[], ExprId(1), &[]),
    Err(Error::InvalidCast(_))
  ));

  let date = [
    ExprNode::Param(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Bit,
      type_mod: -1,
    },
  ];
  assert!(matches!(
    eval_param(&date, &[], ExprId(1), &[Datum::Date(0)]),
    Err(Error::InvalidCast(_))
  ));
}

#[test]
fn manual_hex_and_binary_formatter_match_postgres() {
  let hex = |value: i64| {
    let node_li = [
      ExprNode::Int8(value),
      ExprNode::FuncCall {
        id: FuncId::ToHex,
        arg_li: 0..1,
      },
    ];
    let value = eval_param(&node_li, &[ExprId(0)], ExprId(1), &[]).expect("to_hex");
    value.as_datum().as_text().map(str::to_owned)
  };
  assert_eq!(hex(0).as_deref(), Some("0"));
  assert_eq!(hex(255).as_deref(), Some("ff"));
  assert_eq!(hex(-1).as_deref(), Some("ffffffffffffffff"));

  let bit = |value: i64, to: SqlType| {
    let node_li = [
      ExprNode::Int8(value),
      ExprNode::Cast {
        arg: ExprId(0),
        to,
        type_mod: -1,
      },
    ];
    let value = eval_param(&node_li, &[], ExprId(1), &[]).expect("bit cast");
    assert!(matches!(value.as_datum(), Datum::Bit(_)));
    datum_to_text(value.as_datum())
  };
  assert_eq!(bit(5, SqlType::VarBit).as_deref(), Some("101"));
  // `bit` without a modifier is `bit(1)`, so only the low bit survives.
  assert_eq!(bit(5, SqlType::Bit).as_deref(), Some("1"));
  assert_eq!(bit(-1, SqlType::VarBit).map(|text| text.len()), Some(64));

  let cast_text_bit = |raw: &str, to: SqlType, type_mod: i32| {
    let node_li = [
      ExprNode::Param(0),
      ExprNode::Cast {
        arg: ExprId(0),
        to,
        type_mod,
      },
    ];
    eval_param(&node_li, &[], ExprId(1), &[Datum::Text(raw)])
  };
  assert_eq!(
    datum_to_text(
      cast_text_bit("x0aF", SqlType::VarBit, -1)
        .expect("hex varbit")
        .as_datum()
    )
    .as_deref(),
    Some("000010101111")
  );
  assert_eq!(
    datum_to_text(
      cast_text_bit("  X1f ", SqlType::Bit, 8)
        .expect("hex bit(8)")
        .as_datum()
    )
    .as_deref(),
    Some("00011111")
  );
  assert_eq!(
    datum_to_text(
      cast_text_bit("x", SqlType::VarBit, -1)
        .expect("empty hex varbit")
        .as_datum()
    )
    .as_deref(),
    Some("")
  );
  assert!(matches!(
    cast_text_bit("x0g", SqlType::VarBit, -1),
    Err(Error::InvalidCast(_))
  ));
}
