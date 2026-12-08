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
use anydb_sql_dialect::PgDialect;
use anydb_sql_vm::{
  Diagnostic, Error as VmError, HostExpr, RecordValue, Result as VmResult, RoutineCursorSpi,
  RoutineHostSpi, RoutineOutput, RoutineVm, SqlState, VarValue,
};
use hipstr::LocalHipStr;

use crate::{
  ast::{FunctionKind, ParamMode},
  call::{CallCfg, CallResult, Record},
  compile::{ARG_CNT_VAR, TXN_ALLOWED_VAR},
  error::{Diag, Error, Result},
  host::{Notice, NoticeLevel, PlSqlHost, SqlOutcome},
  ir::{CompiledFunction, EXPR_MARKER, RETURN_NEW_MARKER, RETURN_OLD_MARKER, RetKind},
  value::{format_datum, like},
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
  let output = block_on(vm.run(&func.block)).map_err(map_vm_error)?;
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
  let output = block_on(vm.run(&func.block)).map_err(map_vm_error)?;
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
  let mut vm = RoutineVm::<VmHost<'h, H>, PgDialect>::with_dialect(VmHost { inner: host });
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
  match base.as_str() {
    "int" | "int4" | "integer" => SqlType::Int4,
    "int2" | "smallint" => SqlType::Int2,
    "int8" | "bigint" => SqlType::Int8,
    "text" | "varchar" | "character" | "character varying" | "char" => SqlType::Text,
    "bool" | "boolean" => SqlType::Bool,
    "float4" | "real" => SqlType::Float4,
    "float8" | "double precision" => SqlType::Float8,
    "numeric" | "decimal" => SqlType::Numeric,
    _ => item_li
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
      RoutineOutput::Scalar(OwnedDatum::Text(text)) if text.as_str() == RETURN_NEW_MARKER => {
        trigger_record(vm, "new")
      }
      RoutineOutput::Scalar(OwnedDatum::Text(text)) if text.as_str() == RETURN_OLD_MARKER => {
        trigger_record(vm, "old")
      }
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

/// Upper bound on one PL/pgSQL array subscript.
///
/// The VM cannot know the declared array bound, but an unbounded subscript
/// would let one statement allocate an arbitrary vector on the worker core.
const ARRAY_ELEM_CAP: usize = 1_048_576;

/// Drives a future whose host never returns `Pending`.
///
/// The `!Send` host contract guarantees readiness on the first poll, so a
/// pending poll is a violated invariant instead of a busy wait.
fn block_on<F: Future>(future: F) -> F::Output {
  let mut future = pin!(future);
  let mut context = Context::from_waker(Waker::noop());
  match future.as_mut().poll(&mut context) {
    Poll::Ready(value) => value,
    Poll::Pending => unreachable!("PL/pgSQL host futures always complete on the first poll"),
  }
}

// ------------------------------------------------------------------- adapter

struct VmHost<'h, H: PlSqlHost> {
  inner: &'h mut H,
}

impl<H: PlSqlHost> RoutineHostSpi for VmHost<'_, H> {
  type Cursor = MemCursor;
  type Plan = H::Plan;

  async fn prepare(&mut self, sql: &str, _arg_li: &[OwnedDatum]) -> VmResult<Self::Plan> {
    self.inner.prepare(sql).map_err(vm_error)
  }

  async fn exec_plan(&mut self, plan: &Self::Plan) -> VmResult<u64> {
    self
      .inner
      .execute(*plan, &[])
      .map(|outcome| u64::try_from(outcome.row_count()).unwrap_or(u64::MAX))
      .map_err(vm_error)
  }

  async fn open_cursor_plan(&mut self, plan: Self::Plan) -> VmResult<Self::Cursor> {
    self
      .inner
      .execute(plan, &[])
      .map(MemCursor::from_outcome)
      .map_err(vm_error)
  }

  async fn exec_sql(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> VmResult<u64> {
    self
      .inner
      .execute_sql(sql, arg_li)
      .map(|outcome| u64::try_from(outcome.row_count()).unwrap_or(u64::MAX))
      .map_err(vm_error)
  }

  async fn open_cursor(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> VmResult<Self::Cursor> {
    if sql.starts_with(&format!("{EXPR_MARKER}r:")) {
      let Some(OwnedDatum::Bool(true)) = arg_li.first() else {
        return Err(VmError::raised(Diagnostic::new(
          "42703",
          "record variable is not assigned",
        )));
      };
      return Ok(MemCursor::one(
        arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null),
      ));
    }
    if let Some(rest) = sql.strip_prefix(&format!("{EXPR_MARKER}a:")) {
      let value = match rest {
        "get" => eval_array_get(arg_li)?,
        "set" => eval_array_set(arg_li)?,
        _ => {
          return Err(VmError::raised(Diagnostic::new(
            "XX000",
            "unknown array marker",
          )));
        }
      };
      return Ok(MemCursor::one(value));
    }
    if sql.starts_with(&format!("{EXPR_MARKER}f:")) {
      let value = eval_format(arg_li)?;
      return Ok(MemCursor::one(value));
    }
    if sql.starts_with(&format!("{EXPR_MARKER}c:")) {
      let value = eval_concat(arg_li)?;
      return Ok(MemCursor::one(value));
    }
    if let Some(rest) = sql.strip_prefix(&format!("{EXPR_MARKER}h:")) {
      let value = self.inner.eval_expr(rest, arg_li).map_err(vm_error)?;
      return Ok(MemCursor::one(value));
    }
    if let Some(rest) = sql.strip_prefix(&format!("{EXPR_MARKER}l:")) {
      let value = eval_like(rest, arg_li)?;
      return Ok(MemCursor::one(value));
    }
    self
      .inner
      .execute_sql(sql, arg_li)
      .map(MemCursor::from_outcome)
      .map_err(vm_error)
  }

  async fn close_cursor(&mut self, _cursor: Self::Cursor) -> VmResult<()> {
    Ok(())
  }

  async fn eval_expr(&mut self, expr: &HostExpr) -> VmResult<OwnedDatum> {
    self
      .inner
      .eval_expr(expr.sql.as_str(), &[])
      .map_err(vm_error)
  }

  async fn push_savepoint(&mut self) -> VmResult<()> {
    self.inner.push_savepoint().map_err(vm_error)
  }

  async fn release_savepoint(&mut self) -> VmResult<()> {
    self.inner.release_savepoint().map_err(vm_error)
  }

  async fn rollback_savepoint(&mut self) -> VmResult<()> {
    self.inner.rollback_savepoint().map_err(vm_error)
  }

  fn savepoint_depth(&self) -> usize {
    usize::try_from(self.inner.savepoint_depth()).unwrap_or(usize::MAX)
  }

  async fn commit(&mut self) -> VmResult<()> {
    self.inner.commit().map_err(vm_error)
  }

  async fn rollback(&mut self) -> VmResult<()> {
    self.inner.rollback_txn().map_err(vm_error)
  }

  async fn emit_notice(&mut self, diagnostic: Diagnostic) -> VmResult<()> {
    let level = notice_level(diagnostic.sqlstate);
    let notice = Notice {
      level,
      message: diagnostic.message.as_str(),
      detail: diagnostic.detail.as_deref(),
      hint: diagnostic.hint.as_deref(),
    };
    self.inner.notice(&notice);
    Ok(())
  }

  async fn checkpoint(&mut self) -> VmResult<()> {
    Ok(())
  }
}

/// Expands the `%` placeholders of one runtime `RAISE` format.
fn eval_format(arg_li: &[OwnedDatum]) -> VmResult<OwnedDatum> {
  let template = match arg_li.first() {
    Some(OwnedDatum::Text(text)) => text.as_str().to_owned(),
    _ => String::from("raised condition"),
  };
  let value_li = arg_li.get(1..).unwrap_or(&[]);
  let mut out = String::new();
  let mut rest = template.as_str();
  let mut index = 0usize;
  while let Some(position) = rest.find('%') {
    out.push_str(&rest[..position]);
    let tail = &rest[position + 1..];
    if let Some(tail) = tail.strip_prefix('%') {
      out.push('%');
      rest = tail;
    } else if let Some(value) = value_li.get(index) {
      if value.is_null() {
        out.push_str("<NULL>");
      } else {
        out.push_str(&format_datum(value));
      }
      index += 1;
      rest = tail;
    } else {
      out.push('%');
      rest = tail;
    }
  }
  out.push_str(rest);
  Ok(OwnedDatum::Text(LocalHipStr::from(out)))
}

/// Reads one one-based array element, returning `NULL` outside the bounds.
fn eval_array_get(arg_li: &[OwnedDatum]) -> VmResult<OwnedDatum> {
  let array = arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
  let index = arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null);
  if array.is_null() || index.is_null() {
    return Ok(OwnedDatum::Null);
  }
  let OwnedDatum::Array(array) = array else {
    return Err(VmError::raised(Diagnostic::new(
      "42804",
      "cannot subscript a non-array value",
    )));
  };
  let Some(position) = scalar_i64(&index) else {
    return Err(VmError::raised(Diagnostic::new(
      "42804",
      "array subscript must be an integer",
    )));
  };
  if position < 1 {
    return Ok(OwnedDatum::Null);
  }
  let Ok(position) = usize::try_from(position - 1) else {
    return Ok(OwnedDatum::Null);
  };
  Ok(
    array
      .as_ref()
      .get_owned(position)
      .unwrap_or(OwnedDatum::Null),
  )
}

/// Rebuilds one array with a single element replaced, extending with `NULL`s.
fn eval_array_set(arg_li: &[OwnedDatum]) -> VmResult<OwnedDatum> {
  let array = arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
  let index = arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null);
  let value = arg_li.get(2).cloned().unwrap_or(OwnedDatum::Null);
  let (mut item_li, elem_ty) = match &array {
    OwnedDatum::Null => (Vec::new(), value.sql_type().unwrap_or(SqlType::Text)),
    OwnedDatum::Array(array) => {
      let reader = array.as_ref();
      let item_li = (0..reader.len())
        .map(|idx| reader.get_owned(idx).unwrap_or(OwnedDatum::Null))
        .collect();
      (item_li, reader.elem_type())
    }
    _ => {
      return Err(VmError::raised(Diagnostic::new(
        "42804",
        "cannot subscript a non-array value",
      )));
    }
  };
  let Some(position) = scalar_i64(&index) else {
    return Err(VmError::raised(Diagnostic::new(
      "42804",
      "array subscript must be an integer",
    )));
  };
  if position < 1 {
    return Err(VmError::raised(Diagnostic::new(
      "2202E",
      "array subscript out of range",
    )));
  }
  let position = usize::try_from(position - 1)
    .map_err(|_| VmError::raised(Diagnostic::new("2202E", "array subscript out of range")))?;
  if position >= ARRAY_ELEM_CAP {
    return Err(VmError::raised(Diagnostic::new(
      "2202E",
      "array subscript out of range",
    )));
  }
  if item_li.len() <= position {
    item_li.resize(position + 1, OwnedDatum::Null);
  }
  item_li[position] = value;
  SqlArray::from_owned_slice(elem_ty, &item_li)
    .map(OwnedDatum::Array)
    .map_err(|_| VmError::raised(Diagnostic::new("42804", "cannot build array value")))
}

/// Converts one integer datum into an `i64` subscript.
fn scalar_i64(value: &OwnedDatum) -> Option<i64> {
  match value {
    OwnedDatum::Int1(inner) => Some(i64::from(*inner)),
    OwnedDatum::Int2(inner) => Some(i64::from(*inner)),
    OwnedDatum::Int4(inner) => Some(i64::from(*inner)),
    OwnedDatum::Int8(inner) => Some(*inner),
    OwnedDatum::Uint1(inner) => Some(i64::from(*inner)),
    OwnedDatum::Uint2(inner) => Some(i64::from(*inner)),
    OwnedDatum::Uint4(inner) => Some(i64::from(*inner)),
    OwnedDatum::Uint8(inner) => i64::try_from(*inner).ok(),
    OwnedDatum::Int128(inner) => i64::try_from(*inner).ok(),
    OwnedDatum::Uint128(inner) => i64::try_from(*inner).ok(),
    _ => None,
  }
}

fn eval_concat(arg_li: &[OwnedDatum]) -> VmResult<OwnedDatum> {
  let left = arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
  let right = arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null);
  if left.is_null() || right.is_null() {
    return Ok(OwnedDatum::Null);
  }
  let array = matches!(left, OwnedDatum::Array(_)) || matches!(right, OwnedDatum::Array(_));
  let text = matches!(left, OwnedDatum::Text(_)) || matches!(right, OwnedDatum::Text(_));
  if array || !text {
    return Err(VmError::raised(Diagnostic::new(
      "42804",
      "cannot concatenate these types",
    )));
  }
  let mut out = format_datum(&left);
  out.push_str(&format_datum(&right));
  Ok(OwnedDatum::Text(LocalHipStr::from(out)))
}

fn eval_like(rest: &str, arg_li: &[OwnedDatum]) -> VmResult<OwnedDatum> {
  let mut part_iter = rest.split(':');
  let case_insensitive = part_iter.next() == Some("1");
  let negated = part_iter.next() == Some("1");
  let value = arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
  let pattern = arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null);
  if value.is_null() || pattern.is_null() {
    return Ok(OwnedDatum::Null);
  }
  let text = format_datum(&value);
  let pattern = format_datum(&pattern);
  Ok(OwnedDatum::Bool(
    like(&text, &pattern, case_insensitive) != negated,
  ))
}

fn notice_level(state: SqlState) -> NoticeLevel {
  match state.to_string().as_bytes().first() {
    Some(b'W') => NoticeLevel::Warning,
    Some(b'I') => NoticeLevel::Info,
    Some(b'L') => NoticeLevel::Log,
    Some(b'D') => NoticeLevel::Debug,
    _ => NoticeLevel::Notice,
  }
}

struct MemCursor {
  col_li: Vec<LocalHipStr<'static>>,
  row_li: Vec<Vec<OwnedDatum>>,
  index: usize,
}

impl MemCursor {
  fn one(value: OwnedDatum) -> Self {
    Self {
      col_li: vec![LocalHipStr::from("?column?")],
      row_li: vec![vec![value]],
      index: 0,
    }
  }

  fn from_outcome(outcome: SqlOutcome) -> Self {
    Self {
      col_li: outcome
        .column_li
        .iter()
        .map(|col| LocalHipStr::from(col.name.clone()))
        .collect(),
      row_li: outcome.row_li,
      index: 0,
    }
  }
}

impl RoutineCursorSpi for MemCursor {
  fn col_name_li(&self) -> &[LocalHipStr<'static>] {
    &self.col_li
  }

  async fn next_row(&mut self) -> VmResult<Option<Vec<OwnedDatum>>> {
    let row = self.row_li.get(self.index).cloned();
    if row.is_some() {
      self.index += 1;
    }
    Ok(row)
  }

  fn row_count(&self) -> u64 {
    u64::try_from(self.index).unwrap_or(u64::MAX)
  }
}

// -------------------------------------------------------------------- errors

fn vm_error(error: Error) -> VmError {
  match error {
    Error::SequenceRefill => VmError::raised(Diagnostic::new("25P04", "sequence refill required")),
    Error::Diag(diag) => VmError::raised(diagnostic_from_diag(&diag)),
    other => VmError::raised(Diagnostic::new(
      other.sqlstate(),
      LocalHipStr::from(other.to_string()),
    )),
  }
}

fn diagnostic_from_diag(diag: &Diag) -> Diagnostic {
  let mut out = Diagnostic::new(&diag.sqlstate, LocalHipStr::from(diag.message.clone()));
  out.detail = diag.detail.clone().map(LocalHipStr::from);
  out.hint = diag.hint.clone().map(LocalHipStr::from);
  out.context = diag.context.clone().map(LocalHipStr::from);
  out.schema_name = diag.schema.clone().map(LocalHipStr::from);
  out.table_name = diag.table.clone().map(LocalHipStr::from);
  out.column_name = diag.column.clone().map(LocalHipStr::from);
  out.constraint_name = diag.constraint.clone().map(LocalHipStr::from);
  out.datatype_name = diag.datatype.clone().map(LocalHipStr::from);
  out
}

fn diag_from_vm(diag: Diagnostic) -> Diag {
  let mut out = Diag::new(diag.sqlstate.to_string(), diag.message.as_str().to_owned());
  out.detail = diag.detail.as_deref().map(str::to_owned);
  out.hint = diag.hint.as_deref().map(str::to_owned);
  out.context = diag.context.as_deref().map(str::to_owned);
  out.schema = diag.schema_name.as_deref().map(str::to_owned);
  out.table = diag.table_name.as_deref().map(str::to_owned);
  out.column = diag.column_name.as_deref().map(str::to_owned);
  out.constraint = diag.constraint_name.as_deref().map(str::to_owned);
  out.datatype = diag.datatype_name.as_deref().map(str::to_owned);
  out
}

fn map_vm_error(error: VmError) -> Error {
  match error {
    VmError::Raised(diag) | VmError::Host(diag) => {
      let code = diag.sqlstate.to_string();
      if code == "25P04" && diag.message.as_str() == "sequence refill required" {
        return Error::SequenceRefill;
      }
      if code == "XX000" && diag.message.as_str() == "no stacked diagnostic to re-raise" {
        return Error::raise("P0001", "no exception to re-raise");
      }
      Error::from_diag(diag_from_vm(*diag))
    }
    other => {
      let code = other.sqlstate().unwrap_or(SqlState::UNKNOWN).to_string();
      Error::raise(code, other.to_string())
    }
  }
}
