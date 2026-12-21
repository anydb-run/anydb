//! `RECORD_FIELD_FUNC` routing through the dialect record-field decoder.

use core::cell::Cell;
use std::vec::IntoIter;

use anydb_base::{OwnedDatum, SchemaId, SqlType};
use anydb_exec::{
  DataRow, Error as ExecError, EvalEnv, Result as ExecResult, SlotValue, SysEvalHost,
  SysViewHostSpi, eval_expr_env,
};
use anydb_expr::{ExprNode, FuncId};
use anydb_plan::{ExprTy, PlanIr, ir::RECORD_FIELD_FUNC};
use anydb_sql_dialect::SysViewProviderSpi;

/// Marks the fake wire payload understood by [`RecordHost`].
const MAGIC: u8 = 0xAC;

/// Decoder that reads one byte per field after a magic header.
struct RecordHost {
  /// Index of the last decoded field, or [`usize::MAX`] when never called.
  seen_index: Cell<usize>,
  /// Declared type of the last decoded field.
  seen_ty: Cell<Option<SqlType>>,
}

impl RecordHost {
  fn new() -> Self {
    Self {
      seen_index: Cell::new(usize::MAX),
      seen_ty: Cell::new(None),
    }
  }
}

impl SysViewProviderSpi for RecordHost {
  fn is_system_schema(_schema: &str) -> bool {
    false
  }

  fn implicit_system_schema() -> Option<&'static str> {
    None
  }

  fn system_schema_id() -> SchemaId {
    SchemaId::new(0)
  }

  fn system_schema_name() -> &'static str {
    ""
  }

  fn is_system_relation(_schema: &str, _name: &str) -> bool {
    false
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

impl SysViewHostSpi for RecordHost {
  type ScanCursor = IntoIter<DataRow>;

  fn eval_builtin(&self, _name: &str, _arg_li: &[OwnedDatum]) -> ExecResult<OwnedDatum> {
    Ok(OwnedDatum::Null)
  }

  fn resolve_relation_id(&self, _text: &str) -> ExecResult<u32> {
    Ok(0)
  }

  fn resolve_namespace_id(&self, _text: &str) -> ExecResult<u32> {
    Err(ExecError::Invalid("regnamespace resolution is unavailable"))
  }

  fn resolve_reg_id(&self, _target: SqlType, _text: &str) -> ExecResult<u32> {
    Err(ExecError::Invalid("reg* name resolution is unavailable"))
  }

  fn render_reg_name(&self, _target: SqlType, _oid: u32) -> ExecResult<String> {
    Err(ExecError::Invalid("reg* name rendering is unavailable"))
  }

  fn encode_record(&self, _field_li: &[(SqlType, OwnedDatum)]) -> ExecResult<OwnedDatum> {
    Err(ExecError::Invalid("composite rows are unsupported"))
  }

  fn render_record_text(&self, _payload: &[u8]) -> ExecResult<String> {
    Err(ExecError::Invalid("composite rows are unsupported"))
  }

  fn decode_record_field(
    &self,
    payload: &[u8],
    index: usize,
    target_ty: SqlType,
  ) -> ExecResult<OwnedDatum> {
    self.seen_index.set(index);
    self.seen_ty.set(Some(target_ty));
    if payload.first() != Some(&MAGIC) {
      return Err(ExecError::Invalid("record payload header mismatch"));
    }
    let Some(raw) = payload.get(index.saturating_add(1)) else {
      return Err(ExecError::Invalid("record field index out of range"));
    };
    match target_ty {
      SqlType::Int4 => Ok(OwnedDatum::Int4(i32::from(*raw))),
      SqlType::Text => Ok(OwnedDatum::Text(format!("f{index}").into())),
      _ => Err(ExecError::Invalid("unexpected target field type")),
    }
  }

  fn setting(&self, _name: &str) -> Option<String> {
    None
  }

  fn open_scan(&self, _view_id: u32, _key_opt: Option<u32>) -> ExecResult<Self::ScanCursor> {
    Ok(Vec::new().into_iter())
  }

  fn exec_spi(
    &self,
    _sql: &str,
    _read_only: bool,
    _max_row: u64,
  ) -> anydb_exec::PluginResult<anydb_exec::PluginSqlResult> {
    Err(anydb_exec::plugin_feature_not_supported(
      "mock provider has no SPI sink",
    ))
  }

  fn sync_plugin_guc(&self, _name: &str, _value: &str) {}

  fn eval_typeof(&self, _value: &OwnedDatum, fallback_ty: SqlType) -> ExecResult<OwnedDatum> {
    Ok(OwnedDatum::Text(fallback_ty.name().into()))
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

/// Builds a plan calling [`RECORD_FIELD_FUNC`] over a literal record and index.
fn field_plan(
  record: ExprNode,
  record_ty: SqlType,
  index: i32,
  out_ty: SqlType,
) -> (PlanIr, anydb_expr::ExprId) {
  let mut plan = PlanIr::new();
  let record_id = plan
    .push_expr(
      record,
      ExprTy {
        sql_type: record_ty,
        nullable: true,
      },
    )
    .expect("record literal");
  let index_id = plan
    .push_expr(
      ExprNode::Int4(index),
      ExprTy {
        sql_type: SqlType::Int4,
        nullable: false,
      },
    )
    .expect("field index");
  let start = u32::try_from(plan.expr_arg_li.len()).expect("start");
  plan.expr_arg_li.extend([record_id, index_id]);
  let end = u32::try_from(plan.expr_arg_li.len()).expect("end");
  let call_id = plan
    .push_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li: start..end,
      },
      ExprTy {
        sql_type: out_ty,
        nullable: true,
      },
    )
    .expect("record field call");
  plan
    .set_func_name(call_id, RECORD_FIELD_FUNC)
    .expect("function name");
  (plan, call_id)
}

fn eval_plan<'a>(
  plan: &'a anydb_plan::PlanRef<'a>,
  call: anydb_expr::ExprId,
  host: &'a SysEvalHost<RecordHost>,
) -> ExecResult<OwnedDatum> {
  eval_expr_env(
    plan,
    call,
    &[],
    &SlotValue::default(),
    EvalEnv::pg().with_host(host),
  )
}

const PAYLOAD: &[u8] = &[MAGIC, 10, 20, 30];

#[test]
fn record_field_decodes_the_declared_field_type() {
  let host = SysEvalHost::new(RecordHost::new());
  let (plan, call) = field_plan(ExprNode::Bytea(PAYLOAD), SqlType::Record, 2, SqlType::Int4);
  let plan_ref = plan.as_ref();
  assert_eq!(
    eval_plan(&plan_ref, call, &host).expect("field"),
    OwnedDatum::Int4(30)
  );
  assert_eq!(host.provider.seen_index.get(), 2);
  assert_eq!(host.provider.seen_ty.get(), Some(SqlType::Int4));
}

#[test]
fn record_field_honours_the_target_text_type() {
  let host = SysEvalHost::new(RecordHost::new());
  let (plan, call) = field_plan(ExprNode::Bytea(PAYLOAD), SqlType::Record, 1, SqlType::Text);
  let plan_ref = plan.as_ref();
  assert_eq!(
    eval_plan(&plan_ref, call, &host).expect("field"),
    OwnedDatum::Text("f1".into())
  );
}

#[test]
fn null_record_yields_null_without_decoding() {
  let host = SysEvalHost::new(RecordHost::new());
  let (plan, call) = field_plan(ExprNode::Null, SqlType::Record, 0, SqlType::Int4);
  let plan_ref = plan.as_ref();
  assert_eq!(
    eval_plan(&plan_ref, call, &host).expect("null field"),
    OwnedDatum::Null
  );
  assert_eq!(host.provider.seen_index.get(), usize::MAX);
}

#[test]
fn out_of_range_field_is_reported_by_the_host() {
  let host = SysEvalHost::new(RecordHost::new());
  let (plan, call) = field_plan(ExprNode::Bytea(PAYLOAD), SqlType::Record, 9, SqlType::Int4);
  let plan_ref = plan.as_ref();
  assert!(matches!(
    eval_plan(&plan_ref, call, &host),
    Err(ExecError::Invalid("record field index out of range"))
  ));
}

#[test]
fn negative_index_is_rejected_before_decoding() {
  let host = SysEvalHost::new(RecordHost::new());
  let (plan, call) = field_plan(ExprNode::Bytea(PAYLOAD), SqlType::Record, -1, SqlType::Int4);
  let plan_ref = plan.as_ref();
  assert!(matches!(
    eval_plan(&plan_ref, call, &host),
    Err(ExecError::Invalid("record field index is negative"))
  ));
  assert_eq!(host.provider.seen_index.get(), usize::MAX);
}
