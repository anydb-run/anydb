//! PostgreSQL implementation of the compile-time system-view provider.
//!
//! The marker half of [`SysViewProviderSpi`] answers the context-free
//! questions the planner asks. Session-dependent work such as builtin
//! evaluation and relation materialization lives on the provider value itself
//! through [`SysViewHostSpi`], so the executor never names a PostgreSQL type.

use anydb_base::{OwnedDatum, PgNumeric};
use anydb_exec::{DataRow, Error as ExecError, Result as ExecResult, SysViewHostSpi};
use anydb_sql_dialect::{SysViewLookup, SysViewProviderSpi};

use crate::{
  Error, FuncValue, Lookup, SnapshotSource, SysContext, SysFuncEval, Value, VirtualSysTableScan,
  is_billing_view, relation_by_oid, relation_in,
};

/// System-view provider carrying one session's catalog snapshot.
#[derive(Debug, Clone)]
pub struct PgSysViewProvider {
  /// Session identity, settings and metering snapshot.
  pub ctx: SysContext,
  /// Catalog snapshot of visible objects.
  pub source: SnapshotSource,
}

impl PgSysViewProvider {
  /// Builds a provider over one session and catalog snapshot.
  pub fn new(ctx: SysContext, source: SnapshotSource) -> Self {
    Self { ctx, source }
  }
}

impl SysViewProviderSpi for PgSysViewProvider {
  type Value = FuncValue;
  type Scan = ();
  type Row = Vec<Value>;

  fn is_billing_view(oid: u32) -> bool {
    is_billing_view(oid)
  }

  fn is_system_relation(schema: &str, name: &str) -> bool {
    relation_in(schema, name).is_some()
  }

  fn scan_relation(_lookup: &SysViewLookup) -> Option<Self::Scan> {
    // A scan needs the session snapshot, which only the provider value owns.
    None
  }

  fn eval_builtin(_name: &str, _arg_li: &[Self::Value]) -> Option<Self::Value> {
    // Builtins may read GUCs and metering counters, so they run through the
    // instance method below.
    None
  }

  fn resolve_regclass(_text: &str) -> Option<u32> {
    None
  }

  fn get_setting(_name: &str) -> Option<String> {
    None
  }
}

impl SysViewHostSpi for PgSysViewProvider {
  fn eval_builtin(&self, name: &str, arg_li: &[OwnedDatum]) -> ExecResult<OwnedDatum> {
    let func_arg_li: Vec<FuncValue> = arg_li.iter().map(to_func_value).collect();
    let mut eval = SysFuncEval::new(&self.ctx, &self.source);
    eval
      .eval(name, &func_arg_li)
      .map(from_func_value)
      .map_err(to_exec_error)
  }

  fn regclass_oid(&self, text: &str) -> ExecResult<u32> {
    let eval = SysFuncEval::new(&self.ctx, &self.source);
    eval
      .regclass_oid(text)
      .ok_or_else(|| ExecError::UnknownRelation(text.to_owned()))
  }

  fn setting(&self, name: &str) -> Option<String> {
    self
      .ctx
      .setting_li
      .iter()
      .find(|(key, _)| key.eq_ignore_ascii_case(name))
      .map(|(_, value)| value.clone())
  }

  fn scan_row_li(&self, oid: u32, attrelid: Option<u32>) -> ExecResult<Vec<DataRow>> {
    let spec = relation_by_oid(oid).ok_or_else(|| ExecError::UnknownRelation(oid.to_string()))?;
    let lookup = attrelid.map_or_else(Lookup::none, Lookup::by_attrelid);
    let mut scan = VirtualSysTableScan::new(spec, &self.source, &self.ctx, lookup);
    Ok(
      scan
        .collect()
        .into_iter()
        .map(|row| row.into_iter().map(from_value).collect())
        .collect(),
    )
  }

  fn wait_advisory(&self) -> impl Future<Output = ExecResult<()>> {
    let notify = self.ctx.advisory_wait.borrow_mut().take();
    async move {
      if let Some(notify) = notify {
        notify.notified().await;
      }
      Ok(())
    }
  }
}

/// Maps a system-view failure into the executor diagnostic carrier.
fn to_exec_error(err: crate::Error) -> ExecError {
  match err {
    Error::LockNotAvailable(_) => ExecError::AdvisoryLockWait,
    _ => ExecError::SysView {
      sqlstate: err.sqlstate(),
      message: err.to_string(),
    },
  }
}

fn to_func_value(value: &OwnedDatum) -> FuncValue {
  match value {
    OwnedDatum::Null => FuncValue::Null,
    OwnedDatum::Bool(value) => FuncValue::Bool(*value),
    OwnedDatum::Int1(value) => FuncValue::Int(i64::from(*value)),
    OwnedDatum::Int2(value) => FuncValue::Int(i64::from(*value)),
    OwnedDatum::Int4(value) => FuncValue::Int(i64::from(*value)),
    OwnedDatum::Int8(value) => FuncValue::Int(*value),
    OwnedDatum::Uint1(value) => FuncValue::Int(i64::from(*value)),
    OwnedDatum::Uint2(value) => FuncValue::Int(i64::from(*value)),
    OwnedDatum::Uint4(value) => FuncValue::Int(i64::from(*value)),
    OwnedDatum::Uint8(value) => FuncValue::Int(i64::try_from(*value).unwrap_or(i64::MAX)),
    OwnedDatum::Oid(value) => FuncValue::Int(i64::from(*value)),
    OwnedDatum::Float4(value) => FuncValue::Float(f64::from(*value)),
    OwnedDatum::Float8(value) => FuncValue::Float(*value),
    OwnedDatum::Text(value) => FuncValue::Text(value.to_string()),
    OwnedDatum::Numeric(value) => FuncValue::Numeric(value.to_string()),
    OwnedDatum::Array(value) => FuncValue::Array(value.clone()),
    own => FuncValue::Text(format!("{own:?}")),
  }
}

fn from_func_value(value: FuncValue) -> OwnedDatum {
  match value {
    FuncValue::Null => OwnedDatum::Null,
    FuncValue::Bool(value) => OwnedDatum::Bool(value),
    FuncValue::Int(value) => OwnedDatum::Int8(value),
    FuncValue::Float(value) => OwnedDatum::Float8(value),
    FuncValue::Text(value) => OwnedDatum::Text(value.into()),
    FuncValue::Array(value) => OwnedDatum::Array(value),
    FuncValue::Numeric(value) => match value.parse::<bigdecimal::BigDecimal>() {
      Ok(decimal) => OwnedDatum::Numeric(PgNumeric::finite(decimal)),
      Err(_) => OwnedDatum::Text(value.into()),
    },
  }
}

fn from_value(value: Value) -> OwnedDatum {
  match value {
    Value::Null => OwnedDatum::Null,
    Value::Bool(value) => OwnedDatum::Bool(value),
    Value::Int(value) => OwnedDatum::Int8(value),
    Value::Float(value) => OwnedDatum::Float8(value),
    Value::Text(value) => OwnedDatum::Text(value.into()),
    Value::Numeric(value) => match value.parse::<bigdecimal::BigDecimal>() {
      Ok(decimal) => OwnedDatum::Numeric(PgNumeric::finite(decimal)),
      Err(_) => OwnedDatum::Text(value.into()),
    },
  }
}
