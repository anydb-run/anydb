//! r16p4: verified TiKV integer-arithmetic lowering for `DATE_TRUNC`, `EXTRACT`,
//! and integer subtraction with strict unit/type guards.

use anydb_base::SqlType;
use anydb_copr::compile_expr_ir;
use anydb_expr::{
  BinaryOp, ColumnHint, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, ParamValue, SchemaHint,
};
use anydb_kv::{KvResult, numeric_field_type, storage_field_type};
use anydb_kv_proto::tipb::{Expr, ScalarFuncSig};

fn compile(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: ExprId,
  col_hint_li: &[ColumnHint],
  param_hint_li: &[ColumnHint],
  param_value_li: &[Option<ParamValue<'_>>],
) -> KvResult<Expr> {
  let ir = ExprIr::new(node_li, arg_li);
  let schema = SchemaHint::with_param_value(col_hint_li, param_hint_li, param_value_li);
  compile_expr_ir(&ir, root, &schema, EvalPolicy::PG)
}

fn contains_sig(expr: &Expr, target: ScalarFuncSig) -> bool {
  if expr.sig == target as i32 {
    return true;
  }
  expr.child_li.iter().any(|child| contains_sig(child, target))
}

#[test]
fn date_trunc_minute_ts_lowers_to_floor_trunc_int_ops() -> KvResult<()> {
  let hint_li = [ColumnHint::new(SqlType::Timestamp)];
  let node_li = [
    ExprNode::Text("minute"),
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::DateTruncTs,
      arg_li: 0..2,
    },
  ];
  let expr = compile(&node_li, &[ExprId(0), ExprId(1)], ExprId(2), &hint_li, &[], &[])?;
  assert_eq!(expr.sig, ScalarFuncSig::MinusInt as i32);
  assert!(contains_sig(&expr, ScalarFuncSig::ModInt));
  assert!(contains_sig(&expr, ScalarFuncSig::Ltint));
  assert!(contains_sig(&expr, ScalarFuncSig::CaseWhenInt));
  assert_eq!(expr.field_type, Some(storage_field_type(SqlType::Timestamp)));
  Ok(())
}

#[test]
fn date_trunc_microsecond_is_identity_and_bound_param_unit_works() -> KvResult<()> {
  let hint_li = [ColumnHint::new(SqlType::Timestamp)];
  let micro_nodes = [
    ExprNode::Text("microseconds"),
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::DateTruncTs,
      arg_li: 0..2,
    },
  ];
  let micro = compile(
    &micro_nodes,
    &[ExprId(0), ExprId(1)],
    ExprId(2),
    &hint_li,
    &[],
    &[],
  )?;
  assert_eq!(micro.sig, 0);
  assert_eq!(micro.field_type, Some(storage_field_type(SqlType::Timestamp)));

  let param_hint_li = [ColumnHint::new(SqlType::Text)];
  let param_val_li = [Some(ParamValue::Text("MINUTE"))];
  let param_nodes = [
    ExprNode::Param(0),
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::DateTruncTs,
      arg_li: 0..2,
    },
  ];
  let from_param = compile(
    &param_nodes,
    &[ExprId(0), ExprId(1)],
    ExprId(2),
    &hint_li,
    &param_hint_li,
    &param_val_li,
  )?;
  assert_eq!(from_param.sig, ScalarFuncSig::MinusInt as i32);
  Ok(())
}

#[test]
fn extract_minute_and_hour_ts_lower_to_decimal_cast() -> KvResult<()> {
  let hint_li = [ColumnHint::new(SqlType::Timestamp)];
  for unit in ["minute", "minutes", "HOUR", "HOURS"] {
    let node_li = [
      ExprNode::Text(unit),
      ExprNode::Column(0),
      ExprNode::FuncCall {
        id: FuncId::ExtractTs,
        arg_li: 0..2,
      },
    ];
    let expr = compile(&node_li, &[ExprId(0), ExprId(1)], ExprId(2), &hint_li, &[], &[])?;
    assert_eq!(expr.sig, ScalarFuncSig::CastIntAsDecimal as i32);
    assert_eq!(expr.field_type, Some(numeric_field_type(2, 0)));
    assert!(contains_sig(&expr, ScalarFuncSig::IntDivideInt));
    assert!(contains_sig(&expr, ScalarFuncSig::ModInt));
    assert!(contains_sig(&expr, ScalarFuncSig::CaseWhenInt));
    assert!(contains_sig(&expr, ScalarFuncSig::PlusInt));
  }
  Ok(())
}

#[test]
fn nested_temporal_ts_functions_and_uppercase_plural_units_compile() -> KvResult<()> {
  let hint_li = [ColumnHint::new(SqlType::Timestamp)];
  let node_li = [
    ExprNode::Text("DAYS"),
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::DateTruncTs,
      arg_li: 0..2,
    },
    ExprNode::Text("hours"),
    ExprNode::FuncCall {
      id: FuncId::ExtractTs,
      arg_li: 2..4,
    },
  ];
  let arg_li = [ExprId(0), ExprId(1), ExprId(3), ExprId(2)];
  let expr = compile(&node_li, &arg_li, ExprId(4), &hint_li, &[], &[])?;
  assert_eq!(expr.sig, ScalarFuncSig::CastIntAsDecimal as i32);
  assert!(contains_sig(&expr, ScalarFuncSig::ModInt));
  assert!(contains_sig(&expr, ScalarFuncSig::CaseWhenInt));
  Ok(())
}

#[test]
fn unsupported_temporal_units_variants_and_types_fail_closed() {
  let ts_hint = [ColumnHint::new(SqlType::Timestamp)];
  for unit in ["week", "month", "quarter", "year", "decade", "century", "bogus"] {
    let node_li = [
      ExprNode::Text(unit),
      ExprNode::Column(0),
      ExprNode::FuncCall {
        id: FuncId::DateTruncTs,
        arg_li: 0..2,
      },
    ];
    assert!(
      compile(&node_li, &[ExprId(0), ExprId(1)], ExprId(2), &ts_hint, &[], &[]).is_err(),
      "date_trunc unit {unit} must stay local"
    );
  }
  for unit in ["second", "day", "month", "year", "epoch", "dow"] {
    let node_li = [
      ExprNode::Text(unit),
      ExprNode::Column(0),
      ExprNode::FuncCall {
        id: FuncId::ExtractTs,
        arg_li: 0..2,
      },
    ];
    assert!(
      compile(&node_li, &[ExprId(0), ExprId(1)], ExprId(2), &ts_hint, &[], &[]).is_err(),
      "extract unit {unit} must stay local"
    );
  }
  // Timezone-aware variants and non-timestamp inputs must stay local.
  for (func, col_ty) in [
    (FuncId::DateTrunc, SqlType::TimestampTz),
    (FuncId::DateTrunc, SqlType::Timestamp),
    (FuncId::DateTruncTs, SqlType::TimestampTz),
    (FuncId::DateTruncTs, SqlType::Date),
    (FuncId::DateTruncTs, SqlType::Int8),
    (FuncId::Extract, SqlType::TimestampTz),
    (FuncId::Extract, SqlType::Timestamp),
    (FuncId::ExtractTs, SqlType::TimestampTz),
    (FuncId::ExtractTs, SqlType::Int8),
  ] {
    let hint_li = [ColumnHint::new(col_ty)];
    let node_li = [
      ExprNode::Text("minute"),
      ExprNode::Column(0),
      ExprNode::FuncCall {
        id: func,
        arg_li: 0..2,
      },
    ];
    assert!(
      compile(&node_li, &[ExprId(0), ExprId(1)], ExprId(2), &hint_li, &[], &[]).is_err(),
      "{func:?} on {col_ty:?} must stay local"
    );
  }
  // Non-literal unit column must stay local.
  let hint_li = [ColumnHint::new(SqlType::Text), ColumnHint::new(SqlType::Timestamp)];
  let non_lit = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::FuncCall {
      id: FuncId::DateTruncTs,
      arg_li: 0..2,
    },
  ];
  assert!(compile(&non_lit, &[ExprId(0), ExprId(1)], ExprId(2), &hint_li, &[], &[]).is_err());
}

#[test]
fn integer_subtraction_uses_minus_int() -> KvResult<()> {
  let hint_li = [ColumnHint::new(SqlType::Int4)];
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(1),
    ExprNode::Binary {
      op: BinaryOp::Sub,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let expr = compile(&node_li, &[], ExprId(2), &hint_li, &[], &[])?;
  assert_eq!(expr.sig, ScalarFuncSig::MinusInt as i32);
  Ok(())
}
