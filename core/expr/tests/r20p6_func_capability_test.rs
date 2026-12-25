//! Tests for `FuncId::purity` and unified temporal TiKV pushdown capability.

use anydb_base::SqlType;
use anydb_expr::{
  BinaryOp, ColumnHint, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, FuncPurity, ParamValue,
  RoutineId, SchemaHint, TiKvPushdownPolicy, date_trunc_ts_unit_micro, extract_ts_unit_spec,
  is_tikv_pushable,
};

#[test]
fn func_purity_classifies_core_categories() {
  for id in [
    FuncId::Rtrim,
    FuncId::Ltrim,
    FuncId::Btrim,
    FuncId::Trim,
    FuncId::Lower,
    FuncId::Upper,
    FuncId::Length,
    FuncId::CharLength,
    FuncId::OctetLength,
    FuncId::BitLength,
    FuncId::Substr,
    FuncId::Substring,
    FuncId::Position,
    FuncId::Strpos,
    FuncId::Reverse,
    FuncId::Left,
    FuncId::Right,
    FuncId::StartsWith,
    FuncId::Ascii,
    FuncId::Ceil,
    FuncId::Floor,
    FuncId::Sign,
  ] {
    assert_eq!(id.purity(), FuncPurity::PureTotal, "{id} must be PureTotal");
    assert!(id.is_pure_total(), "{id} must report is_pure_total");
  }

  for id in [
    FuncId::Abs,
    FuncId::Mod,
    FuncId::Sqrt,
    FuncId::Ln,
    FuncId::Log,
    FuncId::Log10,
    FuncId::SplitPart,
    FuncId::RegexpReplace,
    FuncId::Decode,
    FuncId::Encode,
    FuncId::Chr,
  ] {
    assert_eq!(
      id.purity(),
      FuncPurity::PureFallible,
      "{id} must be PureFallible"
    );
    assert!(!id.is_pure_total(), "{id} must not report is_pure_total");
  }

  for id in [
    FuncId::Now,
    FuncId::CurrentDate,
    FuncId::CurrentTimestamp,
    FuncId::DateTrunc,
    FuncId::Extract,
    FuncId::DatePart,
    FuncId::User,
    FuncId::SysContext,
  ] {
    assert_eq!(id.purity(), FuncPurity::Stable, "{id} must be Stable");
    assert!(!id.is_pure_total());
  }

  for id in [
    FuncId::Random,
    FuncId::ClockTimestamp,
    FuncId::UuidV4,
    FuncId::UuidV7,
    FuncId::GenRandomUuid,
    FuncId::Sleep,
    FuncId::Notify,
  ] {
    assert_eq!(id.purity(), FuncPurity::Volatile, "{id} must be Volatile");
    assert!(!id.is_pure_total());
  }

  assert_eq!(FuncId::ExtFunc.purity(), FuncPurity::System);
  assert!(!FuncId::ExtFunc.is_pure_total());
  if let Some(rid) = RoutineId::new(42) {
    assert_eq!(FuncId::SqlUdf(rid).purity(), FuncPurity::System);
    assert!(!FuncId::SqlUdf(rid).is_pure_total());
  }
}

#[test]
fn temporal_ts_unit_tables_match_exact_supported_units() {
  assert_eq!(date_trunc_ts_unit_micro("microsecond"), Some(1));
  assert_eq!(date_trunc_ts_unit_micro("MILLISECONDS"), Some(1_000));
  assert_eq!(date_trunc_ts_unit_micro("second"), Some(1_000_000));
  assert_eq!(date_trunc_ts_unit_micro("minute"), Some(60_000_000));
  assert_eq!(date_trunc_ts_unit_micro("hours"), Some(3_600_000_000));
  assert_eq!(date_trunc_ts_unit_micro("DAY"), Some(86_400_000_000));
  assert_eq!(date_trunc_ts_unit_micro("week"), None);
  assert_eq!(date_trunc_ts_unit_micro("month"), None);
  assert_eq!(date_trunc_ts_unit_micro("year"), None);

  assert_eq!(extract_ts_unit_spec("minute"), Some((60_000_000, 60)));
  assert_eq!(extract_ts_unit_spec("HOURS"), Some((3_600_000_000, 24)));
  assert_eq!(extract_ts_unit_spec("second"), None);
  assert_eq!(extract_ts_unit_spec("day"), None);
  assert_eq!(extract_ts_unit_spec("month"), None);
}

#[test]
fn temporal_ts_pushdown_policy_is_unified_in_anydb_expr() {
  let ts_col = [ColumnHint::new(SqlType::Timestamp)];
  let tz_col = [ColumnHint::new(SqlType::TimestampTz)];
  let arg_li = [ExprId(0), ExprId(1)];

  for unit in [
    "microsecond",
    "millisecond",
    "second",
    "minute",
    "hour",
    "day",
  ] {
    let node_li = [
      ExprNode::Text(unit),
      ExprNode::Column(0),
      ExprNode::FuncCall {
        id: FuncId::DateTruncTs,
        arg_li: 0..2,
      },
    ];
    let ir = ExprIr::new(&node_li, &arg_li);
    assert_eq!(
      is_tikv_pushable(
        &ir,
        ExprId(2),
        &SchemaHint::new(&ts_col, &[]),
        EvalPolicy::PG
      ),
      TiKvPushdownPolicy::ExactPushable,
      "DateTruncTs({unit}) on Timestamp must be ExactPushable"
    );
    assert!(
      is_tikv_pushable(
        &ir,
        ExprId(2),
        &SchemaHint::new(&tz_col, &[]),
        EvalPolicy::PG
      )
      .is_local(),
      "DateTruncTs({unit}) on TimestampTz must stay local"
    );
  }

  for unit in ["week", "month", "year"] {
    let node_li = [
      ExprNode::Text(unit),
      ExprNode::Column(0),
      ExprNode::FuncCall {
        id: FuncId::DateTruncTs,
        arg_li: 0..2,
      },
    ];
    let ir = ExprIr::new(&node_li, &arg_li);
    assert!(
      is_tikv_pushable(
        &ir,
        ExprId(2),
        &SchemaHint::new(&ts_col, &[]),
        EvalPolicy::PG
      )
      .is_local()
    );
  }

  for unit in ["minute", "hour"] {
    let node_li = [
      ExprNode::Text(unit),
      ExprNode::Column(0),
      ExprNode::FuncCall {
        id: FuncId::ExtractTs,
        arg_li: 0..2,
      },
    ];
    let ir = ExprIr::new(&node_li, &arg_li);
    assert_eq!(
      is_tikv_pushable(
        &ir,
        ExprId(2),
        &SchemaHint::new(&ts_col, &[]),
        EvalPolicy::PG
      ),
      TiKvPushdownPolicy::ExactPushable
    );
    assert!(
      is_tikv_pushable(
        &ir,
        ExprId(2),
        &SchemaHint::new(&tz_col, &[]),
        EvalPolicy::PG
      )
      .is_local()
    );
  }

  // Bound text parameter unit is accepted; unbound runtime parameter stays local.
  let param_node_li = [
    ExprNode::Param(0),
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::ExtractTs,
      arg_li: 0..2,
    },
  ];
  let ir = ExprIr::new(&param_node_li, &arg_li);
  let param_hint_li = [ColumnHint::new(SqlType::Text)];
  let bound_li = [Some(ParamValue::Text("minute"))];
  let unbound_li = [None];
  assert_eq!(
    is_tikv_pushable(
      &ir,
      ExprId(2),
      &SchemaHint::with_param_value(&ts_col, &param_hint_li, &bound_li),
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::ExactPushable
  );
  assert!(
    is_tikv_pushable(
      &ir,
      ExprId(2),
      &SchemaHint::with_param_value(&ts_col, &param_hint_li, &unbound_li),
      EvalPolicy::PG
    )
    .is_local()
  );

  // ExtractTs returns bounded DECIMAL(2, 0), so comparing against an integer is exact.
  let cmp_node_li = [
    ExprNode::Text("hour"),
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::ExtractTs,
      arg_li: 0..2,
    },
    ExprNode::Int4(12),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(2),
      right: ExprId(3),
    },
  ];
  let cmp_ir = ExprIr::new(&cmp_node_li, &arg_li);
  assert_eq!(
    is_tikv_pushable(
      &cmp_ir,
      ExprId(4),
      &SchemaHint::new(&ts_col, &[]),
      EvalPolicy::PG
    ),
    TiKvPushdownPolicy::ExactPushable
  );
}

#[test]
fn lower_and_upper_never_push_down_because_tikv_signatures_are_identity() {
  let text_col = [ColumnHint::new(SqlType::Text)];
  let arg_li = [ExprId(0)];
  for func in [FuncId::Lower, FuncId::Upper] {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::FuncCall {
        id: func,
        arg_li: 0..1,
      },
    ];
    let ir = ExprIr::new(&node_li, &arg_li);
    for policy in [EvalPolicy::PG, EvalPolicy::ORACLE] {
      assert!(
        is_tikv_pushable(&ir, ExprId(1), &SchemaHint::new(&text_col, &[]), policy).is_local(),
        "{func:?} must stay local under the C collation"
      );
    }
  }
}
