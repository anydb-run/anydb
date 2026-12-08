//! Synchronous invocation of a lowered routine on the shared procedural VM.
//!
//! The host contract is `!Send` and every host future completes on its first
//! poll, so the owning core can drive `RoutineVm` without an executor. This
//! module only bridges the crate's historical synchronous host seam to
//! `RoutineHostSpi`; control flow, scoping and exception dispatch stay in
//! `anydb_sql_vm`.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_base::{OwnedDatum, SqlArray, SqlType};
use anydb_pg_err::OidMap;
use anydb_sql_dialect::PgDialect;
use anydb_sql_vm::{
  Error as VmError, RecordValue, RoutineHostSpi, RoutineOutput, RoutineVm, VarValue,
};
use hipstr::LocalHipStr;

use crate::{
  ast::{FunctionKind, ParamMode},
  call::{CallCfg, CallResult, Record},
  compile::{ARG_CNT_VAR, TXN_ALLOWED_VAR},
  error::{Error, Result},
  host::PlSqlHost,
  ir::{CompiledFunction, RetKind},
  run_host::{VmHost, map_vm_error},
};

/// Runs one routine through the shared VM.
pub fn invoke<H: PlSqlHost>(
  func: &CompiledFunction,
  host: &mut H,
  arg_li: &[OwnedDatum],
  cfg: CallCfg,
) -> Result<CallResult> {
  check_arg_cnt(func, arg_li)?;
  let mut vm = build_vm(func, host, arg_li, cfg, None, None)?;
  let output = block_on(vm.run(&func.block))?.map_err(map_vm_error)?;
  Ok(finish(func, &vm, output))
}

/// Invokes a compiled `RETURNS trigger` routine with optional `OLD` and `NEW`.
pub fn invoke_trigger<H: PlSqlHost>(
  func: &CompiledFunction,
  host: &mut H,
  old: Option<Record>,
  new: Option<Record>,
  cfg: CallCfg,
) -> Result<CallResult> {
  let mut vm = build_vm(func, host, &[], cfg, old.as_ref(), new.as_ref())?;
  let output = block_on(vm.run(&func.block))?.map_err(map_vm_error)?;
  Ok(finish(func, &vm, output))
}

/// Invokes an anonymous `DO` block.
pub fn invoke_do<H: PlSqlHost>(func: &CompiledFunction, host: &mut H) -> Result<CallResult> {
  invoke(func, host, &[], CallCfg::default())
}

fn check_arg_cnt(func: &CompiledFunction, arg_li: &[OwnedDatum]) -> Result<()> {
  let variadic = func
    .param_li
    .iter()
    .any(|param| param.mode == ParamMode::Variadic);
  let mut input_cnt = 0usize;
  let mut required_missing = None;
  let mut supplied = 0usize;
  for param in &func.param_li {
    if !param.mode.is_input() {
      continue;
    }
    input_cnt += 1;
    if param.mode == ParamMode::Variadic {
      break;
    }
    if supplied >= arg_li.len() {
      if !param.has_default && required_missing.is_none() {
        required_missing = Some(());
      }
    } else {
      supplied += 1;
    }
  }
  if required_missing.is_some() {
    return Err(Error::InvalidParam(format!(
      "too few arguments for function \"{}\"",
      func.name
    )));
  }
  if !variadic && arg_li.len() > input_cnt {
    return Err(Error::InvalidParam(format!(
      "too many arguments for function \"{}\"",
      func.name
    )));
  }
  Ok(())
}

fn build_vm<'h, H: PlSqlHost>(
  func: &CompiledFunction,
  host: &'h mut H,
  arg_li: &[OwnedDatum],
  cfg: CallCfg,
  old: Option<&Record>,
  new: Option<&Record>,
) -> Result<RoutineVm<VmHost<'h, H>, PgDialect>> {
  let mut vm = RoutineVm::<VmHost<'h, H>, PgDialect>::with_dialect(VmHost::new(host));
  let argc = i32::try_from(arg_li.len()).unwrap_or(i32::MAX);
  declare(
    &mut vm,
    ARG_CNT_VAR,
    VarValue::Scalar(OwnedDatum::Int4(argc)),
  )?;
  let txn_allowed = cfg.top_level
    && !cfg.explicit_txn
    && !cfg.trigger
    && matches!(func.kind, FunctionKind::Procedure | FunctionKind::Do)
    && !func.security_definer
    && !func.set_guc;
  declare(
    &mut vm,
    TXN_ALLOWED_VAR,
    VarValue::Scalar(OwnedDatum::Bool(txn_allowed)),
  )?;
  let mut arg_idx = 0usize;
  for param in &func.param_li {
    let value = match param.mode {
      ParamMode::Variadic => {
        let rest = arg_li.get(arg_idx..).unwrap_or(&[]);
        arg_idx = arg_li.len();
        let elem_ty = array_elem_type(&param.type_name, rest);
        VarValue::Scalar(pack_array(elem_ty, rest)?)
      }
      ParamMode::In | ParamMode::InOut => {
        let value = match arg_li.get(arg_idx) {
          Some(value) => {
            arg_idx += 1;
            value.clone()
          }
          None => OwnedDatum::Null,
        };
        VarValue::Scalar(value)
      }
      ParamMode::Out => VarValue::Scalar(OwnedDatum::Null),
    };
    declare(&mut vm, param.var.as_str(), value)?;
  }
  for col in &func.out_col_li {
    if vm.scope().contains(col.var.as_str()) {
      continue;
    }
    declare(
      &mut vm,
      col.var.as_str(),
      VarValue::Scalar(OwnedDatum::Null),
    )?;
  }
  if func.ret == RetKind::Trigger {
    declare(&mut vm, "new", record_var(new))?;
    declare(&mut vm, "old", record_var(old))?;
  }
  Ok(vm)
}

fn declare<H: RoutineHostSpi, D: anydb_sql_dialect::SqlDialect>(
  vm: &mut RoutineVm<H, D>,
  name: &str,
  value: VarValue,
) -> Result<()> {
  vm.scope_mut()
    .declare(LocalHipStr::from(name.to_owned()), value, false, false)
    .map(|_| ())
    .map_err(|err| {
      Error::Internal(match err {
        VmError::DuplicateVar(_) => "duplicate routine binding",
        _ => "cannot bind routine variable",
      })
    })
}

/// Packs routine array elements into the engine's flat array representation.
fn pack_array(elem_ty: SqlType, item_li: &[OwnedDatum]) -> Result<OwnedDatum> {
  SqlArray::from_owned_slice(elem_ty, item_li)
    .map(OwnedDatum::Array)
    .map_err(|_| Error::raise("42804", "cannot build array value"))
}

/// Projects the declared `VARIADIC` type text onto an element type.
fn array_elem_type(type_name: &str, item_li: &[OwnedDatum]) -> SqlType {
  let base = type_name
    .trim()
    .trim_end_matches("[]")
    .trim_end_matches("array")
    .trim()
    .to_ascii_lowercase();
  match OidMap::sql_type_from_name(&base) {
    Some(SqlType::Char | SqlType::Varchar | SqlType::Bpchar | SqlType::Name | SqlType::Cstring) => {
      SqlType::Text
    }
    Some(ty) => ty.array_element().unwrap_or(ty),
    None => item_li
      .iter()
      .find_map(OwnedDatum::sql_type)
      .unwrap_or(SqlType::Text),
  }
}

fn record_var(record: Option<&Record>) -> VarValue {
  let Some(record) = record else {
    return VarValue::Record(RecordValue {
      name_li: Vec::new(),
      item_li: Vec::new(),
    });
  };
  VarValue::Record(RecordValue {
    name_li: record
      .col_li
      .iter()
      .map(|name| LocalHipStr::from(name.clone()))
      .collect(),
    item_li: record.val_li.clone(),
  })
}

fn finish<H: RoutineHostSpi, D: anydb_sql_dialect::SqlDialect>(
  func: &CompiledFunction,
  vm: &RoutineVm<H, D>,
  output: RoutineOutput,
) -> CallResult {
  if func.ret == RetKind::Trigger {
    let record = match output {
      RoutineOutput::TriggerNew => trigger_record(vm, "new"),
      RoutineOutput::TriggerOld => trigger_record(vm, "old"),
      _ => None,
    };
    return CallResult {
      record,
      ..CallResult::default()
    };
  }
  let out_row = if func.out_col_li.is_empty() {
    None
  } else {
    Some(
      func
        .out_col_li
        .iter()
        .map(|col| scalar_of(vm, col.var.as_str()))
        .collect::<Vec<_>>(),
    )
  };
  let mut col_li = func
    .out_col_li
    .iter()
    .map(|col| col.name.clone())
    .collect::<Vec<_>>();
  let mut scalar = None;
  let mut row_li = Vec::new();
  match output {
    RoutineOutput::Void => {}
    RoutineOutput::Scalar(value) => scalar = Some(value),
    RoutineOutput::Record(value_li) => row_li.push(value_li),
    RoutineOutput::Set(mut set_li) => {
      if func.ret == RetKind::SetOfScalar {
        for row in &mut set_li {
          let first = row.first().cloned().unwrap_or(OwnedDatum::Null);
          *row = vec![first];
        }
        if col_li.is_empty() {
          col_li.push(String::from("?column?"));
        }
      }
      row_li = set_li;
    }
    RoutineOutput::TriggerNew | RoutineOutput::TriggerOld => {}
  }
  match func.ret {
    RetKind::Void => {
      if let Some(row) = out_row {
        row_li.push(row);
      }
    }
    RetKind::Scalar => {
      if scalar.is_none()
        && let Some(row) = out_row
      {
        scalar = row.into_iter().next();
      }
    }
    RetKind::Record => {
      if row_li.is_empty()
        && let Some(row) = out_row
      {
        row_li.push(row);
      }
    }
    RetKind::SetOfScalar => {
      if col_li.is_empty() {
        col_li.push(String::from("?column?"));
      }
    }
    RetKind::Table | RetKind::Trigger => {}
  }
  CallResult {
    scalar,
    record: None,
    row_li,
    col_li,
  }
}

fn trigger_record<H: RoutineHostSpi, D: anydb_sql_dialect::SqlDialect>(
  vm: &RoutineVm<H, D>,
  name: &str,
) -> Option<Record> {
  match vm.scope().lookup(name) {
    Some(VarValue::Record(record)) => Some(Record {
      col_li: Rc::new(
        record
          .name_li
          .iter()
          .map(|name| name.as_str().to_owned())
          .collect(),
      ),
      val_li: record.item_li.clone(),
    }),
    _ => None,
  }
}

fn scalar_of<H: RoutineHostSpi, D: anydb_sql_dialect::SqlDialect>(
  vm: &RoutineVm<H, D>,
  name: &str,
) -> OwnedDatum {
  match vm.scope().lookup(name) {
    Some(VarValue::Scalar(value)) => value.clone(),
    Some(VarValue::Null) | None => OwnedDatum::Null,
    Some(VarValue::Array(item_li)) => {
      let elem_ty = item_li
        .iter()
        .find_map(OwnedDatum::sql_type)
        .unwrap_or(SqlType::Text);
      SqlArray::from_owned_slice(elem_ty, item_li)
        .map(OwnedDatum::Array)
        .unwrap_or(OwnedDatum::Null)
    }
    Some(VarValue::Record(_)) => OwnedDatum::Null,
  }
}

/// Drives a future whose host never returns `Pending`; a pending poll is an
/// internal error instead of a busy wait.
fn block_on<F: Future>(future: F) -> Result<F::Output> {
  let mut future = pin!(future);
  let mut context = Context::from_waker(Waker::noop());
  match future.as_mut().poll(&mut context) {
    Poll::Ready(value) => Ok(value),
    Poll::Pending => Err(Error::Internal("PL/pgSQL host future stayed pending")),
  }
}
