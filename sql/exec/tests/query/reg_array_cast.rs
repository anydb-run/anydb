//! `reg*[]` catalog casts and `reg*::text` host rendering.

use std::vec::IntoIter;

use anydb_base::{OwnedDatum, SchemaId};
use anydb_exec::{
  DataRow, Error as ExecError, EvalEnv, Result as ExecResult, SlotValue, SysEvalHost,
  SysViewHostSpi, eval_expr_env,
};
use anydb_expr::ExprNode;
use anydb_plan::{BoundValue, ExprTy, PlanIr, Slot};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::SysViewProviderSpi;

struct RegProvider;

impl SysViewProviderSpi for RegProvider {
  fn is_system_schema(schema: &str) -> bool {
    schema == "pg_catalog"
  }

  fn implicit_system_schema() -> Option<&'static str> {
    Some("pg_catalog")
  }

  fn system_schema_id() -> SchemaId {
    SchemaId::new(0)
  }

  fn system_schema_name() -> &'static str {
    "pg_catalog"
  }

  fn is_system_relation(_schema: &str, _name: &str) -> bool {
    false
  }

  fn system_schema_name_of_id(_schema_id: SchemaId) -> Option<&'static str> {
    None
  }

  fn is_billing_view(_view_id: u32) -> bool {
    false
  }

  fn is_org_scope_view(_view_id: u32) -> bool {
    false
  }

  fn is_readonly_system_id(_id: u32) -> bool {
    false
  }
}

impl SysViewHostSpi for RegProvider {
  type ScanCursor = IntoIter<DataRow>;

  fn encode_record(&self, _field_li: &[(SqlType, OwnedDatum)]) -> ExecResult<OwnedDatum> {
    Err(ExecError::Invalid("composite rows are unsupported"))
  }

  fn render_record_text(&self, _payload: &[u8]) -> ExecResult<String> {
    Err(ExecError::Invalid("composite rows are unsupported"))
  }

  fn eval_builtin(&self, _name: &str, _arg_li: &[OwnedDatum]) -> ExecResult<OwnedDatum> {
    Err(ExecError::Invalid("unsupported builtin"))
  }

  fn resolve_relation_id(&self, text: &str) -> ExecResult<u32> {
    match text {
      "pg_class" => Ok(1259),
      other => Err(ExecError::UnknownRelation(other.into())),
    }
  }

  fn resolve_namespace_id(&self, text: &str) -> ExecResult<u32> {
    match text {
      "public" => Ok(2200),
      other => Err(ExecError::UnknownRelation(other.into())),
    }
  }

  fn resolve_reg_id(&self, _target: SqlType, text: &str) -> ExecResult<u32> {
    match text {
      "pg_class" => Ok(1259),
      "pg_type" => Ok(1247),
      other => Err(ExecError::UnknownRelation(other.into())),
    }
  }

  fn render_reg_name(&self, _target: SqlType, oid: u32) -> ExecResult<String> {
    match oid {
      1259 => Ok(String::from("pg_class")),
      1247 => Ok(String::from("pg_type")),
      2200 => Ok(String::from("public")),
      other => Err(ExecError::UnknownRelation(
        other.to_string().into_boxed_str(),
      )),
    }
  }

  fn setting(&self, _name: &str) -> Option<String> {
    None
  }

  fn open_scan(&self, oid: u32, _key_opt: Option<u32>) -> ExecResult<Self::ScanCursor> {
    Err(ExecError::UnknownRelation(oid.to_string().into_boxed_str()))
  }

  fn sync_plugin_guc(&self, _name: &str, _value: &str) {}

  fn eval_typeof(&self, value: &OwnedDatum, fallback_ty: SqlType) -> ExecResult<OwnedDatum> {
    Ok(OwnedDatum::Text(
      value.sql_type().unwrap_or(fallback_ty).name().into(),
    ))
  }

  async fn wait_advisory(&self) -> ExecResult<()> {
    Ok(())
  }

  async fn refill_sequence(&self) -> ExecResult<()> {
    Err(ExecError::SequenceRefill)
  }

  fn begin_eval(&self) {}

  fn reset_eval_cursor(&self) {}

  fn finish_eval(&self) {}
}

fn text_slot(plan: &mut PlanIr, text: &str) -> anydb_expr::ExprId {
  plan
    .slot_li
    .push(Slot::Literal(BoundValue::Text(text.to_owned())));
  plan
    .push_expr(
      ExprNode::Param(u32::try_from(plan.slot_li.len() - 1).unwrap_or(0)),
      ExprTy {
        sql_type: SqlType::Text,
        nullable: false,
      },
    )
    .expect("literal")
}

fn cast(plan: &mut PlanIr, arg: anydb_expr::ExprId, to: SqlType) -> anydb_expr::ExprId {
  plan
    .push_expr(
      ExprNode::Cast {
        arg,
        to,
        type_mod: -1,
      },
      ExprTy {
        sql_type: to,
        nullable: false,
      },
    )
    .expect("cast")
}

fn eval(plan: &PlanIr, root: anydb_expr::ExprId) -> OwnedDatum {
  let host = SysEvalHost::new(RegProvider);
  let plan_ref = PlanIr::as_ref(plan);
  eval_expr_env(
    &plan_ref,
    root,
    &[],
    &SlotValue::default(),
    EvalEnv::pg().with_host(&host),
  )
  .expect("evaluated expression")
}

#[test]
fn text_array_resolves_to_regtype_array_and_renders_back() {
  let mut plan = PlanIr::new();
  let text = text_slot(&mut plan, "{pg_class,pg_type}");
  let reg = cast(&mut plan, text, SqlType::RegtypeArray);
  let rendered = cast(&mut plan, reg, SqlType::TextArray);
  let value = eval(&plan, rendered);
  let OwnedDatum::Array(arr) = value else {
    panic!("expected an array");
  };
  let view = arr.as_ref();
  assert_eq!(view.elem_type(), SqlType::Text);
  assert_eq!(view.get_str(0), Some("pg_class"));
  assert_eq!(view.get_str(1), Some("pg_type"));
}

#[test]
fn regtype_array_renders_to_text_array() {
  let mut plan = PlanIr::new();
  let text = text_slot(&mut plan, "{pg_class}");
  let reg = cast(&mut plan, text, SqlType::RegtypeArray);
  let rendered = cast(&mut plan, reg, SqlType::TextArray);
  let value = eval(&plan, rendered);
  let OwnedDatum::Array(arr) = value else {
    panic!("expected an array");
  };
  let view = arr.as_ref();
  assert_eq!(view.len(), 1);
  assert_eq!(view.get_str(0), Some("pg_class"));
}

#[test]
fn regnamespace_array_resolves_from_names() {
  let mut plan = PlanIr::new();
  let text = text_slot(&mut plan, "{public}");
  let reg = cast(&mut plan, text, SqlType::RegnamespaceArray);
  let value = eval(&plan, reg);
  let OwnedDatum::Array(arr) = value else {
    panic!("expected an array");
  };
  let view = arr.as_ref();
  assert_eq!(view.elem_type(), SqlType::Regnamespace);
  assert_eq!(view.get_owned(0), Some(OwnedDatum::Oid(2200)));
}

#[test]
fn scalar_regtype_to_text_uses_host_rendering() {
  let mut plan = PlanIr::new();
  let text = text_slot(&mut plan, "pg_class");
  let reg = cast(&mut plan, text, SqlType::Regtype);
  let rendered = cast(&mut plan, reg, SqlType::Text);
  assert_eq!(eval(&plan, rendered), OwnedDatum::Text("pg_class".into()));
}

#[test]
fn deep_sys_cast_preserves_col_slot_and_sys_flag() {
  use anydb_exec::{EvalScratch, eval_expr_with_env};
  use anydb_expr::BinaryOp;

  let mut plan = PlanIr::new();
  let text = text_slot(&mut plan, "pg_class");
  let reg = cast(&mut plan, text, SqlType::Regtype);
  let rendered = cast(&mut plan, reg, SqlType::Text);
  let expected_text = text_slot(&mut plan, "pg_class");

  plan
    .slot_li
    .push(Slot::Literal(BoundValue::Numeric(String::from("1"))));
  plan.slot_li.push(Slot::Param(0));
  let param_slot = u32::try_from(plan.slot_li.len() - 1).unwrap_or(0);
  let bool_ty = ExprTy {
    sql_type: SqlType::Bool,
    nullable: false,
  };
  let int_ty = ExprTy {
    sql_type: SqlType::Int8,
    nullable: true,
  };

  let col = plan.push_expr(ExprNode::Column(4), int_ty).expect("column");
  let param = plan
    .push_expr(ExprNode::Param(param_slot), int_ty)
    .expect("param");
  let col_match = plan
    .push_expr(
      ExprNode::IsDistinct {
        left: col,
        right: param,
        negated: true,
      },
      bool_ty,
    )
    .expect("is not distinct");
  let reg_match = plan
    .push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: rendered,
        right: expected_text,
      },
      bool_ty,
    )
    .expect("eq");
  let mut cur = plan
    .push_expr(ExprNode::And(col_match, reg_match), bool_ty)
    .expect("and");
  let true_node = plan.push_expr(ExprNode::Bool(true), bool_ty).expect("true");

  for _ in 0..530 {
    cur = plan
      .push_expr(ExprNode::And(true_node, cur), bool_ty)
      .expect("nested and");
  }

  let row = vec![
    OwnedDatum::Int8(0),
    OwnedDatum::Int8(1),
    OwnedDatum::Int8(2),
    OwnedDatum::Int8(3),
    OwnedDatum::Int8(42),
  ];
  let host = SysEvalHost::new(RegProvider);
  let plan_ref = PlanIr::as_ref(&plan);
  let mut scratch = EvalScratch::new(&plan_ref);

  let ok_slot = SlotValue {
    param_li: vec![OwnedDatum::Int8(42)],
    ..SlotValue::default()
  };
  assert_eq!(
    eval_expr_with_env(
      &plan_ref,
      cur,
      &row,
      &ok_slot,
      &mut scratch,
      EvalEnv::pg().with_host(&host),
    )
    .expect("evaluated deep sys expr"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval_expr_env(
      &plan_ref,
      cur,
      &row,
      &ok_slot,
      EvalEnv::pg().with_host(&host),
    )
    .expect("evaluated deep sys expr without scratch"),
    OwnedDatum::Bool(true)
  );

  let bad_slot = SlotValue {
    param_li: vec![OwnedDatum::Int8(99)],
    ..SlotValue::default()
  };
  assert_eq!(
    eval_expr_with_env(
      &plan_ref,
      cur,
      &row,
      &bad_slot,
      &mut scratch,
      EvalEnv::pg().with_host(&host),
    )
    .expect("evaluated mismatch deep sys expr"),
    OwnedDatum::Bool(false)
  );
}
