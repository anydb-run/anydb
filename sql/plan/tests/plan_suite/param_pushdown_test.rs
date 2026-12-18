//! Bound literal slots become inline coprocessor constants.

use core::str::FromStr;
use std::error::Error;

use anydb_base::{OwnedDatum, SqlDecimal, SqlType};
use anydb_copr::compile_expr_ir;
use anydb_expr::{
  BinaryOp, ColumnHint, EvalPolicy, ExprNode, ParamValue, SchemaHint, is_tikv_pushable,
};
use anydb_plan::{
  BoundValue, ExprTy, ParamInfo, PlanIr, Slot,
  opt::{param_schema_hint, param_schema_hint_with_value},
};

#[test]
fn bound_literal_slot_is_inlined_for_pushdown() -> Result<(), Box<dyn Error>> {
  let mut plan = PlanIr::new();
  let col = plan.push_expr(
    ExprNode::Column(0),
    ExprTy {
      sql_type: SqlType::Text,
      nullable: true,
    },
  )?;
  let slot = plan.push_slot(Slot::Literal(BoundValue::Text(String::from("abc"))))?;
  let param = plan.push_expr(
    ExprNode::Param(slot),
    ExprTy {
      sql_type: SqlType::Text,
      nullable: false,
    },
  )?;
  let eq = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: col,
      right: param,
    },
    ExprTy {
      sql_type: SqlType::Bool,
      nullable: true,
    },
  )?;
  let (param_hint_li, value_li) = param_schema_hint(&plan.slot_li, &plan.param_li);
  assert_eq!(value_li, vec![Some(ParamValue::Text("abc"))]);
  let col_hint_li = [ColumnHint::new(SqlType::Text)];
  let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &value_li);
  let ir = plan.expr_ir();
  assert!(!is_tikv_pushable(&ir, eq, &hint, EvalPolicy::PG).is_local());
  compile_expr_ir(&ir, eq, &hint, EvalPolicy::PG)?;
  Ok(())
}

#[test]
fn runtime_parameter_slot_keeps_no_value() -> Result<(), Box<dyn Error>> {
  let mut plan = PlanIr::new();
  let slot = plan.push_slot(Slot::Param(0))?;
  plan.param_li.push(ParamInfo {
    id: 0,
    name_id: None,
    sql_type: SqlType::Text,
    nullable: true,
  });
  let param = plan.push_expr(
    ExprNode::Param(slot),
    ExprTy {
      sql_type: SqlType::Text,
      nullable: true,
    },
  )?;
  let (param_hint_li, value_li) = param_schema_hint(&plan.slot_li, &plan.param_li);
  assert_eq!(param_hint_li[0].kind, SqlType::Text);
  assert!(value_li[0].is_none());
  let hint = SchemaHint::with_param_value(&[], &param_hint_li, &value_li);
  assert!(is_tikv_pushable(&plan.expr_ir(), param, &hint, EvalPolicy::PG).is_local());
  Ok(())
}

#[test]
fn decimal_slot_hint_matches_the_encoder_grammar() {
  let slot_li = [Slot::Literal(BoundValue::Numeric(String::from("0.5")))];
  let (hint_li, value_li) = param_schema_hint(&slot_li, &[]);
  assert_eq!(value_li, vec![Some(ParamValue::Numeric("0.5"))]);
  assert_eq!(
    (hint_li[0].numeric_prec, hint_li[0].numeric_scale),
    (Some(1), Some(1))
  );

  // The encoder rejects a missing integer part and a leading plus, so the
  // classifier must not promise a value it cannot inline.
  for text in [".5", "+1.5"] {
    let slot_li = [Slot::Literal(BoundValue::Numeric(text.into()))];
    let (_, value_li) = param_schema_hint(&slot_li, &[]);
    assert!(value_li[0].is_none(), "{text}");
  }
}

#[test]
fn runtime_decimal_parameter_keeps_bounds_and_value_for_pushdown() {
  let slot_li = [Slot::Param(0)];
  let param_li = [ParamInfo {
    id: 0,
    name_id: None,
    sql_type: SqlType::Numeric,
    nullable: true,
  }];
  let value = SqlDecimal::from_str("24.00").unwrap();
  let value_li = [OwnedDatum::Numeric(value)];
  let (hint_li, value_li) = param_schema_hint_with_value(&slot_li, &param_li, &value_li);
  assert_eq!(
    (hint_li[0].numeric_prec, hint_li[0].numeric_scale),
    (Some(4), Some(2))
  );
  assert!(matches!(value_li[0], Some(ParamValue::NumericDecimal(_))));
}
