//! Regressions for expression safety, dialect policy and pushdown exactness.

use anydb_base::{Datum, OwnedDatum, SqlInterval, SqlType};
use anydb_expr::{
  BinaryOp, ColumnHint, Error, EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId,
  PushdownGuard, SchemaHint, TiKvPushdownPolicy, UnaryOp, eval_row, is_tikv_pushable,
};

/// Oracle semantics: empty string is `NULL` and `||` ignores `NULL`.
const ORACLE_POLICY: EvalPolicy = EvalPolicy {
  empty_str_is_null: true,
  concat_null_propagates: false,
  concat_fn_null_propagates: false,
  div_by_zero_null: false,
  overflow_saturate: false,
};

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
      matches!(cast_timetz(bad), Err(Error::InvalidText { .. })),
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
    assert_eq!(
      eval_param(&node_li, &[], ExprId(1), &[])
        .expect("bit cast")
        .as_datum()
        .as_text(),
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

fn pushable(
  node_li: &[ExprNode],
  root: ExprId,
  hint: &SchemaHint<'_>,
  policy: EvalPolicy,
) -> TiKvPushdownPolicy {
  let ir = ExprIr::from_node_li(node_li);
  is_tikv_pushable(&ir, root, hint, policy)
}

#[test]
fn dialect_policy_blocks_non_postgres_text_rule() {
  let text_hint = [ColumnHint::new(SqlType::Text)];
  let hint = SchemaHint::new(&text_hint, &[]);
  let concat = [
    ExprNode::Column(0),
    ExprNode::Text("x"),
    ExprNode::Binary {
      op: BinaryOp::Concat,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert!(!pushable(&concat, ExprId(2), &hint, EvalPolicy::PG).is_local());
  assert!(pushable(&concat, ExprId(2), &hint, ORACLE_POLICY).is_local());

  let empty = [ExprNode::Text("")];
  assert!(pushable(&empty, ExprId(0), &hint, ORACLE_POLICY).is_local());
  assert!(!pushable(&empty, ExprId(0), &hint, EvalPolicy::PG).is_local());
}

#[test]
fn like_template_with_dangling_escape_stays_local() {
  let text_hint = [ColumnHint::new(SqlType::Text)];
  let hint = SchemaHint::new(&text_hint, &[]);
  let like = |pattern: &'static str| {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Text(pattern),
      ExprNode::Binary {
        op: BinaryOp::Like,
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    pushable(&node_li, ExprId(2), &hint, EvalPolicy::PG)
  };
  assert!(!like("abc%").is_local());
  assert!(like("abc\\").is_local());
  assert!(!like("abc\\\\").is_local());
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
    Err(Error::InvalidCast { .. })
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
    Err(Error::InvalidCast { .. })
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
    Err(Error::InvalidCast { .. })
  ));
}

#[test]
fn concatenated_like_pattern_stays_local() {
  let text_hint = [
    ColumnHint::new(SqlType::Text),
    ColumnHint::new(SqlType::Text),
  ];
  let hint = SchemaHint::new(&text_hint, &[]);
  // `col LIKE ('foo' || '\')`: the concatenation ends in a dangling escape.
  let dangling = [
    ExprNode::Column(0),
    ExprNode::Text("foo"),
    ExprNode::Text("\\"),
    ExprNode::Binary {
      op: BinaryOp::Concat,
      left: ExprId(1),
      right: ExprId(2),
    },
    ExprNode::Binary {
      op: BinaryOp::Like,
      left: ExprId(0),
      right: ExprId(3),
    },
  ];
  assert!(pushable(&dangling, ExprId(4), &hint, EvalPolicy::PG).is_local());

  // A column-built pattern is escape-unknown even when both sides are text.
  let dynamic = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Concat,
      left: ExprId(1),
      right: ExprId(1),
    },
    ExprNode::Binary {
      op: BinaryOp::Like,
      left: ExprId(0),
      right: ExprId(2),
    },
  ];
  assert!(pushable(&dynamic, ExprId(3), &hint, EvalPolicy::PG).is_local());
}

#[test]
fn narrow_unsigned_complement_stays_local() {
  let narrow = [
    ExprNode::Uint1(0),
    ExprNode::Unary {
      op: UnaryOp::BitNot,
      arg: ExprId(0),
    },
  ];
  let wide = [
    ExprNode::Uint8(0),
    ExprNode::Unary {
      op: UnaryOp::BitNot,
      arg: ExprId(0),
    },
  ];
  let hint = SchemaHint::empty();
  assert!(pushable(&narrow, ExprId(1), &hint, EvalPolicy::PG).is_local());
  assert!(!pushable(&wide, ExprId(1), &hint, EvalPolicy::PG).is_local());
}

#[test]
fn mixed_temporal_and_integer_width_is_gated() {
  let temporal_hint = [
    ColumnHint::new(SqlType::Date),
    ColumnHint::new(SqlType::Timestamp),
  ];
  let hint = SchemaHint::new(&temporal_hint, &[]);
  let cross = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert!(pushable(&cross, ExprId(2), &hint, EvalPolicy::PG).is_local());

  let exact_hint = [
    ColumnHint::new(SqlType::Int4),
    ColumnHint::new(SqlType::Float8),
  ];
  let exact = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert!(
    !pushable(
      &exact,
      ExprId(2),
      &SchemaHint::new(&exact_hint, &[]),
      EvalPolicy::PG
    )
    .is_local()
  );

  let lossy_hint = [
    ColumnHint::new(SqlType::Int8),
    ColumnHint::new(SqlType::Float8),
  ];
  assert!(
    pushable(
      &exact,
      ExprId(2),
      &SchemaHint::new(&lossy_hint, &[]),
      EvalPolicy::PG
    )
    .is_local()
  );

  let sign_hint = [
    ColumnHint::new(SqlType::Int4),
    ColumnHint::new(SqlType::Uint4),
  ];
  let mixed_sign = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert!(
    pushable(
      &mixed_sign,
      ExprId(2),
      &SchemaHint::new(&sign_hint, &[]),
      EvalPolicy::PG
    )
    .is_local()
  );
}

#[test]
fn case_null_branch_keeps_numeric_precision() {
  let hint_li = [ColumnHint::new(SqlType::Bool), ColumnHint::numeric(10, 0)];
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Null,
    ExprNode::Case {
      when_li: 0..2,
      default: ExprId(2),
    },
    ExprNode::Int4(1),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(3),
      right: ExprId(4),
    },
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  let ir = ExprIr::new(&node_li, &arg_li);
  let hint = SchemaHint::new(&hint_li, &[]);
  // Losing the column precision would clear this to `LocalOnly`.
  assert!(!is_tikv_pushable(&ir, ExprId(5), &hint, EvalPolicy::PG).is_local());
}

#[test]
fn numeric_negation_and_absolute_value_are_released() {
  let hint_li = [ColumnHint::numeric(20, 0)];
  let hint = SchemaHint::new(&hint_li, &[]);
  for op in [UnaryOp::Neg, UnaryOp::Abs] {
    let node_li = [ExprNode::Column(0), ExprNode::Unary { op, arg: ExprId(0) }];
    assert!(matches!(
      pushable(&node_li, ExprId(1), &hint, EvalPolicy::PG),
      TiKvPushdownPolicy::GuardPushable(guard) if guard.contains(PushdownGuard::SAFE_NUMERIC)
    ));
  }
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
    value.as_datum().as_text().map(str::to_owned)
  };
  assert_eq!(bit(5, SqlType::VarBit).as_deref(), Some("101"));
  // `bit` without a modifier is `bit(1)`, so only the low bit survives.
  assert_eq!(bit(5, SqlType::Bit).as_deref(), Some("1"));
  assert_eq!(bit(-1, SqlType::VarBit).map(|text| text.len()), Some(64));
}
