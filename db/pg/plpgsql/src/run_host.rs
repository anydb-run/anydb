//! Host adapter bridging PL/pgSQL lowering to the synchronous `PlSqlHost`.
//!
//! Every host future completes on its first poll, so the owning core drives
//! the VM without an executor. Typed [`HostOp`] values carry the operation
//! kind, while the VM evaluates their arguments before this adapter runs.

use anydb_base::{OwnedDatum, SqlArray, SqlType};
use anydb_sql_vm::{
  Diagnostic, Error as VmError, HostOp, Result as VmResult, RoutineCursorSpi, RoutineHostSpi,
  SqlState,
};
use hipstr::LocalHipStr;

use crate::{
  error::{Diag, Error},
  host::{Notice, NoticeLevel, PlSqlHost, SqlOutcome},
  value::{format_datum, like},
};

/// Host adapter borrowing the caller's synchronous host.
pub(crate) struct VmHost<'h, H: PlSqlHost> {
  inner: &'h mut H,
}

impl<'h, H: PlSqlHost> VmHost<'h, H> {
  /// Borrows `inner` for one routine invocation.
  pub(crate) const fn new(inner: &'h mut H) -> Self {
    Self { inner }
  }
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
    self
      .inner
      .execute_sql(sql, arg_li)
      .map(MemCursor::from_outcome)
      .map_err(vm_error)
  }

  async fn close_cursor(&mut self, _cursor: Self::Cursor) -> VmResult<()> {
    Ok(())
  }

  async fn eval_host_op(&mut self, op: &HostOp, arg_li: &[OwnedDatum]) -> VmResult<OwnedDatum> {
    match op {
      HostOp::Sql(sql) => self.inner.eval_expr(sql.as_str(), arg_li).map_err(vm_error),
      HostOp::Like {
        case_insensitive,
        negated,
      } => eval_like(*case_insensitive, *negated, arg_li),
      HostOp::Concat => eval_concat(arg_li),
      HostOp::Format => eval_format(arg_li),
      HostOp::CollectionGet => eval_array_get(arg_li),
      HostOp::CollectionSet => eval_array_set(arg_li),
      HostOp::RecordGet(field) => {
        if let Some(OwnedDatum::Bool(true)) = arg_li.first() {
          Ok(arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null))
        } else {
          Err(VmError::raised(Diagnostic::new(
            "42703",
            LocalHipStr::from(format!("record variable is not assigned: {field}")),
          )))
        }
      }
      _ => Err(unsupported_op(op)),
    }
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

fn unsupported_op(op: &HostOp) -> VmError {
  VmError::raised(Diagnostic::new(
    "XX000",
    LocalHipStr::from(format!("unsupported host operation: {op:?}")),
  ))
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

/// Upper bound on one PL/pgSQL array subscript.
///
/// The VM cannot know the declared array bound, but an unbounded subscript
/// would let one statement allocate an arbitrary vector on the worker core.
const ARRAY_ELEM_CAP: usize = 1_048_576;

/// Reads one one-based array element, returning `NULL` outside the bounds.
///
/// A single-argument call returns the 1-D array length (`0` when `NULL`).
fn eval_array_get(arg_li: &[OwnedDatum]) -> VmResult<OwnedDatum> {
  let array = arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
  if arg_li.len() == 1 {
    return match array {
      OwnedDatum::Null => Ok(OwnedDatum::Int4(0)),
      OwnedDatum::Array(array) => Ok(OwnedDatum::Int4(
        i32::try_from(array.as_ref().len()).unwrap_or(i32::MAX),
      )),
      _ => Err(VmError::raised(Diagnostic::new(
        "42804",
        "cannot iterate over non-array value",
      ))),
    };
  }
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
    OwnedDatum::Int128(inner) => i64::try_from(inner.get()).ok(),
    OwnedDatum::Uint128(inner) => i64::try_from(inner.get()).ok(),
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

fn eval_like(case_insensitive: bool, negated: bool, arg_li: &[OwnedDatum]) -> VmResult<OwnedDatum> {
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

pub(crate) struct MemCursor {
  col_li: Vec<LocalHipStr<'static>>,
  row_li: Vec<Vec<OwnedDatum>>,
  index: usize,
}

impl MemCursor {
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

pub(crate) fn map_vm_error(error: VmError) -> Error {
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
