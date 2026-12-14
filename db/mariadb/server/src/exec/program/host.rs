//! Routine VM host over the MariaDB executor.

use core::{cell::Cell, fmt::Display, mem::take, str::from_utf8};
use std::collections::VecDeque;

use anydb_base::{OwnedDatum, SqlType};
use anydb_kv::KvClient;
use anydb_mariadb_parser::parse_native;
use anydb_mariadb_psm::{compile_routine, routine_vm};
use anydb_sql_ir::{CallStmt, IrExpr, IrStmt, RoutineDef, TriggerDef};
use anydb_sql_vm::{
  CallCfg, Diagnostic, Error as VmError, HostOp, RoutineBlock, RoutineCursorSpi, RoutineExpr,
  RoutineHostSpi, RoutineOutput, SqlState,
};
use hio_sync::AbortToken;
use hipstr::{LocalHipByt, LocalHipStr};

use super::{ProgramKind, find};
use crate::{
  engine::{SqlErr, object_name_tail},
  error::{Error, Result},
  exec::{Outcome, run as exec_run},
  session::MariaDbSession,
};

/// One prepared statement retained by the routine host.
struct RoutinePlan {
  /// Lowered statement.
  stmt: IrStmt,
  /// SQL text of the statement.
  text: String,
}

/// Forward-only row stream of one routine query.
struct RoutineCursor {
  /// Result column names.
  col_name_li: Vec<LocalHipStr<'static>>,
  /// Rows not fetched yet.
  row_li: VecDeque<Vec<OwnedDatum>>,
  /// Rows fetched so far.
  row_count: u64,
}

impl RoutineCursorSpi for RoutineCursor {
  fn col_name_li(&self) -> &[LocalHipStr<'static>] {
    &self.col_name_li
  }

  async fn next_row(&mut self) -> anydb_sql_vm::Result<Option<Vec<OwnedDatum>>> {
    let Some(row) = self.row_li.pop_front() else {
      return Ok(None);
    };
    self.row_count = self.row_count.saturating_add(1);
    Ok(Some(row))
  }

  fn row_count(&self) -> u64 {
    self.row_count
  }
}

/// Routine host bridging the shared VM onto the MariaDB executor.
struct ServerHost<'a, B: KvClient> {
  /// Owning session.
  session: &'a mut MariaDbSession<B>,
  /// Statement cancellation token.
  abort: &'a AbortToken,
  /// Prepared statements of this routine.
  plan_li: Vec<RoutinePlan>,
  /// Result sets produced by standalone `SELECT` statements.
  result_li: Vec<Outcome>,
  /// Savepoint counter.
  savepoint_cnt: Cell<u32>,
}

impl<'a, B: KvClient> ServerHost<'a, B> {
  /// Builds one host over a session.
  fn new(session: &'a mut MariaDbSession<B>, abort: &'a AbortToken) -> Self {
    Self {
      session,
      abort,
      plan_li: Vec::new(),
      result_li: Vec::new(),
      savepoint_cnt: Cell::new(0),
    }
  }

  /// Parses one statement without executing it.
  fn plan(&mut self, sql: &str) -> Result<usize> {
    let stmt_li = parse_native(sql).map_err(Error::Parse)?;
    let Some(stmt) = stmt_li.first().cloned() else {
      return Err(Error::Protocol("empty routine statement"));
    };
    self.plan_li.push(RoutinePlan {
      stmt,
      text: sql.to_owned(),
    });
    Ok(self.plan_li.len() - 1)
  }

  /// Runs one prepared statement.
  async fn run_plan(&mut self, plan: usize) -> anydb_sql_vm::Result<Outcome> {
    let Some(entry) = self.plan_li.get(plan) else {
      return Err(vm_err(Error::Protocol("unknown routine plan")));
    };
    let (stmt, text) = (entry.stmt.clone(), entry.text.clone());
    Box::pin(exec_run(self.session, &stmt, &text, self.abort))
      .await
      .map_err(vm_err)
  }

  /// Converts one outcome into a cursor.
  fn cursor(outcome: Outcome) -> Result<RoutineCursor> {
    let mut row_li = VecDeque::with_capacity(outcome.row_li.len());
    for row in &outcome.row_li {
      let mut value_li = Vec::with_capacity(row.len());
      for (index, value) in row.iter().enumerate() {
        let ty = outcome
          .col_type_li
          .get(index)
          .copied()
          .unwrap_or(SqlType::Text);
        value_li.push(datum_of(ty, value.as_deref())?);
      }
      row_li.push_back(value_li);
    }
    let col_name_li = outcome
      .col_name_li
      .iter()
      .map(|name| LocalHipStr::from(name.clone()))
      .collect();
    Ok(RoutineCursor {
      col_name_li,
      row_li,
      row_count: 0,
    })
  }
}

impl<B: KvClient> RoutineHostSpi for ServerHost<'_, B> {
  type Cursor = RoutineCursor;
  type Plan = usize;

  async fn prepare(
    &mut self,
    sql: &str,
    _arg_li: &[OwnedDatum],
  ) -> anydb_sql_vm::Result<Self::Plan> {
    self.plan(sql).map_err(vm_err)
  }

  async fn exec_plan(&mut self, plan: &Self::Plan) -> anydb_sql_vm::Result<u64> {
    let outcome = self.run_plan(*plan).await?;
    Ok(u64::try_from(outcome.row_li.len()).unwrap_or(u64::MAX))
  }

  async fn open_cursor_plan(&mut self, plan: Self::Plan) -> anydb_sql_vm::Result<Self::Cursor> {
    let outcome = self.run_plan(plan).await?;
    Self::cursor(outcome).map_err(vm_err)
  }

  async fn exec_sql(&mut self, sql: &str, _arg_li: &[OwnedDatum]) -> anydb_sql_vm::Result<u64> {
    let plan = self.plan(sql).map_err(vm_err)?;
    let outcome = self.run_plan(plan).await?;
    if outcome.has_row_set {
      let rows = u64::try_from(outcome.row_li.len()).unwrap_or(u64::MAX);
      self.result_li.push(outcome);
      return Ok(rows);
    }
    Ok(outcome.affected_row_cnt)
  }

  async fn open_cursor(
    &mut self,
    sql: &str,
    _arg_li: &[OwnedDatum],
  ) -> anydb_sql_vm::Result<Self::Cursor> {
    let plan = self.plan(sql).map_err(vm_err)?;
    self.open_cursor_plan(plan).await
  }

  async fn close_cursor(&mut self, _cursor: Self::Cursor) -> anydb_sql_vm::Result<()> {
    Ok(())
  }

  async fn eval_host_op(
    &mut self,
    op: &HostOp,
    arg_li: &[OwnedDatum],
  ) -> anydb_sql_vm::Result<OwnedDatum> {
    match op {
      HostOp::Sql(text) => {
        let plan = self.plan(text.as_str()).map_err(vm_err)?;
        let outcome = self.run_plan(plan).await?;
        Ok(
          outcome
            .row_li
            .first()
            .and_then(|row| row.first())
            .and_then(|value| datum_of(SqlType::Text, value.as_deref()).ok())
            .unwrap_or(OwnedDatum::Null),
        )
      }
      HostOp::Concat => {
        let mut out = String::new();
        for value in arg_li {
          out.push_str(&datum_text(value));
        }
        Ok(OwnedDatum::Text(LocalHipStr::from(out)))
      }
      HostOp::Like {
        case_insensitive,
        negated,
      } => {
        let (Some(left), Some(right)) = (arg_li.first(), arg_li.get(1)) else {
          return Err(vm_err(Error::Protocol("LIKE needs two operands")));
        };
        let (left, right) = (datum_text(left), datum_text(right));
        let matched = if *case_insensitive {
          left.eq_ignore_ascii_case(&right)
        } else {
          left == right
        };
        Ok(OwnedDatum::Bool(matched != *negated))
      }
      HostOp::TriggerEvent(_) => Err(vm_err(Error::Unsupported(
        "trigger events are not dispatched by this host",
      ))),
      _ => Err(vm_err(Error::Unsupported(
        "host operation is not available for MariaDB routines",
      ))),
    }
  }

  async fn push_savepoint(&mut self) -> anydb_sql_vm::Result<()> {
    let Some(txn) = self.session.txn.as_ref().map(|txn| txn.clone()) else {
      return Ok(());
    };
    let name = format!("psm_{}", self.savepoint_cnt.get() + 1);
    self.savepoint_cnt.set(self.savepoint_cnt.get() + 1);
    txn.lock().await.savepoint(&name).map_err(savepoint_err)?;
    Ok(())
  }

  async fn release_savepoint(&mut self) -> anydb_sql_vm::Result<()> {
    let Some(txn) = self.session.txn.as_ref().map(|txn| txn.clone()) else {
      return Ok(());
    };
    let depth = self.savepoint_cnt.get();
    if depth == 0 {
      return Ok(());
    }
    let name = format!("psm_{depth}");
    self.savepoint_cnt.set(depth - 1);
    txn
      .lock()
      .await
      .release_savepoint(&name)
      .map_err(savepoint_err)
  }

  async fn rollback_savepoint(&mut self) -> anydb_sql_vm::Result<()> {
    let Some(txn) = self.session.txn.as_ref().map(|txn| txn.clone()) else {
      return Ok(());
    };
    let depth = self.savepoint_cnt.get();
    if depth == 0 {
      return Ok(());
    }
    let name = format!("psm_{depth}");
    self.savepoint_cnt.set(depth - 1);
    txn
      .lock()
      .await
      .rollback_to_savepoint(&name)
      .await
      .map_err(savepoint_err)?;
    Ok(())
  }

  fn savepoint_depth(&self) -> usize {
    usize::try_from(self.savepoint_cnt.get()).unwrap_or(usize::MAX)
  }

  async fn commit(&mut self) -> anydb_sql_vm::Result<()> {
    if let Some(txn) = self.session.txn.as_ref().map(|txn| txn.clone()) {
      txn.lock().await.commit().await.map_err(commit_err)?;
    }
    Ok(())
  }

  async fn rollback(&mut self) -> anydb_sql_vm::Result<()> {
    if let Some(txn) = self.session.txn.as_ref().map(|txn| txn.clone()) {
      txn.lock().await.rollback().await.map_err(commit_err)?;
    }
    Ok(())
  }

  async fn emit_notice(&mut self, _diagnostic: Diagnostic) -> anydb_sql_vm::Result<()> {
    Ok(())
  }

  async fn checkpoint(&mut self) -> anydb_sql_vm::Result<()> {
    if self.abort.is_aborted() {
      return Err(vm_err(Error::Canceled));
    }
    Ok(())
  }
}

/// Runs one `CALL` and returns its result sets.
pub(crate) async fn run_call<B: KvClient>(
  session: &mut MariaDbSession<B>,
  call: &CallStmt,
  abort: &AbortToken,
) -> Result<Vec<Outcome>> {
  let plain = object_name_tail(&call.name);
  let procedure = find(session, ProgramKind::Procedure, plain).await?;
  let function = find(session, ProgramKind::Function, plain).await?;
  let Some(program) = procedure.or(function) else {
    return Err(Error::from(SqlErr::new(
      1305,
      "42000",
      format!("PROCEDURE {plain} does not exist"),
    )));
  };
  let stmt_li = super::parse_statement(&program.raw)?;
  let Some(IrStmt::CreateRoutine(def)) = stmt_li.first() else {
    return Err(Error::from(SqlErr::internal(
      "stored routine definition no longer parses",
    )));
  };
  let mut block = compile_routine(def)
    .map_err(|err| Error::from(SqlErr::internal(format!("routine compile failed: {err}"))))?;
  bind_arguments(&mut block, def, &call.arg_li)?;
  let host = ServerHost::new(session, abort);
  let vm = routine_vm(host).with_abort(abort.clone());
  let mut vm = vm.with_call_cfg(CallCfg::default());
  let output = vm.run(&block).await.map_err(vm_to_server)?;
  let result_li = take(&mut vm.host_mut().result_li);
  if result_li.is_empty()
    && let Some(value) = returned_value(output)
  {
    return Ok(vec![Outcome {
      col_name_li: vec![String::from(plain)],
      col_type_li: vec![value.sql_type().unwrap_or(SqlType::Text)],
      row_li: vec![vec![datum_raw(&value)]],
      has_row_set: true,
      affected_row_cnt: 0,
      last_insert_id: 0,
    }]);
  }
  Ok(result_li)
}

/// Persists one `CREATE TRIGGER`.
pub(crate) async fn create_trigger<B: KvClient>(
  session: &MariaDbSession<B>,
  def: &TriggerDef,
  raw: &str,
) -> Result<()> {
  let table = def.table.to_dotted();
  super::put(
    session,
    ProgramKind::Trigger,
    &def.name,
    raw,
    &table,
    super::CreateMode {
      replace: false,
      if_not_exists: false,
    },
  )
  .await
}

/// Drops triggers by name.
pub(crate) async fn drop_trigger<B: KvClient>(
  session: &MariaDbSession<B>,
  name_li: &[anydb_sql_ir::ObjectName],
  if_exists: bool,
) -> Result<()> {
  for name in name_li {
    super::drop_one(session, ProgramKind::Trigger, name, if_exists).await?;
  }
  Ok(())
}

/// Binds `CALL` arguments to the leading routine parameters.
fn bind_arguments(block: &mut RoutineBlock, def: &RoutineDef, arg_li: &[IrExpr]) -> Result<()> {
  if arg_li.len() != def.param_li.len() {
    return Err(Error::from(SqlErr::new(
      1318,
      "42000",
      format!(
        "Incorrect number of arguments for PROCEDURE {}; expected {}, got {}",
        def.name.to_dotted(),
        def.param_li.len(),
        arg_li.len()
      ),
    )));
  }
  for (slot, arg) in block.decl_li.iter_mut().zip(arg_li) {
    slot.value = Some(RoutineExpr::Constant(expr_datum(arg)?));
  }
  Ok(())
}

/// Converts one `CALL` argument into a typed datum.
fn expr_datum(expr: &IrExpr) -> Result<OwnedDatum> {
  match expr {
    IrExpr::Null => Ok(OwnedDatum::Null),
    IrExpr::Bool(value) => Ok(OwnedDatum::Bool(*value)),
    IrExpr::Int(value) => i64::try_from(*value)
      .map(OwnedDatum::Int8)
      .map_err(|_| Error::Protocol("CALL argument exceeds the signed range")),
    IrExpr::Uint(value) => u64::try_from(*value)
      .map(OwnedDatum::Uint8)
      .map_err(|_| Error::Protocol("CALL argument exceeds the unsigned range")),
    IrExpr::Float(value) => Ok(OwnedDatum::Float8(*value)),
    IrExpr::Numeric(text) | IrExpr::Text(text) => {
      Ok(OwnedDatum::Text(LocalHipStr::from(text.clone())))
    }
    IrExpr::Bytea(value) => Ok(OwnedDatum::Bytea(LocalHipByt::from(value.as_slice()))),
    _ => Err(Error::from(SqlErr::new(
      1235,
      "42000",
      "CALL argument expression is not supported",
    ))),
  }
}

/// Renders one datum into the raw result-set form.
fn datum_raw(value: &OwnedDatum) -> Option<Vec<u8>> {
  match value {
    OwnedDatum::Null => None,
    other => Some(datum_text(other).into_bytes()),
  }
}

/// Renders one datum as text for host expressions.
fn datum_text(value: &OwnedDatum) -> String {
  match value {
    OwnedDatum::Null => String::new(),
    OwnedDatum::Bool(flag) => String::from(if *flag { "1" } else { "0" }),
    OwnedDatum::Int1(v) => v.to_string(),
    OwnedDatum::Uint1(v) => v.to_string(),
    OwnedDatum::Int2(v) => v.to_string(),
    OwnedDatum::Uint2(v) => v.to_string(),
    OwnedDatum::Int4(v) => v.to_string(),
    OwnedDatum::Uint4(v) => v.to_string(),
    OwnedDatum::Int8(v) => v.to_string(),
    OwnedDatum::Uint8(v) => v.to_string(),
    OwnedDatum::Float4(v) => v.to_string(),
    OwnedDatum::Float8(v) => v.to_string(),
    OwnedDatum::Text(text) => text.to_string(),
    OwnedDatum::Bytea(raw) => String::from_utf8_lossy(raw).into_owned(),
    _ => String::new(),
  }
}

/// Converts one raw cell into a typed datum.
fn datum_of(ty: SqlType, raw: Option<&[u8]>) -> Result<OwnedDatum> {
  let Some(raw) = raw else {
    return Ok(OwnedDatum::Null);
  };
  let text = from_utf8(raw).map_err(|_| Error::Protocol("result cell is not UTF-8"))?;
  let bad = || {
    Error::from(SqlErr::internal(
      "routine result cell does not match its type",
    ))
  };
  Ok(match ty {
    SqlType::Bool => OwnedDatum::Bool(matches!(text, "1" | "t" | "true")),
    SqlType::Int2 => OwnedDatum::Int2(text.parse().map_err(|_| bad())?),
    SqlType::Int4 => OwnedDatum::Int4(text.parse().map_err(|_| bad())?),
    SqlType::Int8 => OwnedDatum::Int8(text.parse().map_err(|_| bad())?),
    SqlType::Uint1 => OwnedDatum::Uint1(text.parse().map_err(|_| bad())?),
    SqlType::Uint2 => OwnedDatum::Uint2(text.parse().map_err(|_| bad())?),
    SqlType::Uint4 => OwnedDatum::Uint4(text.parse().map_err(|_| bad())?),
    SqlType::Uint8 => OwnedDatum::Uint8(text.parse().map_err(|_| bad())?),
    SqlType::Float4 => OwnedDatum::Float4(text.parse().map_err(|_| bad())?),
    SqlType::Float8 => OwnedDatum::Float8(text.parse().map_err(|_| bad())?),
    _ => OwnedDatum::Text(LocalHipStr::from(text.to_owned())),
  })
}

/// Takes one scalar routine return value.
fn returned_value(output: anydb_sql_vm::RoutineOutput) -> Option<OwnedDatum> {
  match output {
    RoutineOutput::Scalar(value) => Some(value),
    RoutineOutput::Set(row_li) => row_li
      .into_iter()
      .next()
      .and_then(|row| row.into_iter().next()),
    RoutineOutput::Void
    | RoutineOutput::Record(_)
    | RoutineOutput::TriggerNew
    | RoutineOutput::TriggerOld => None,
  }
}

/// Maps one server failure onto the VM host failure.
fn vm_err(err: Error) -> VmError {
  let diag = err.diag();
  let state = SqlState::new(diag.sqlstate).unwrap_or(SqlState::UNKNOWN);
  VmError::Host(Box::new(Diagnostic::new(state, diag.message)))
}

/// Maps one VM failure onto a server failure.
fn vm_to_server(err: VmError) -> Error {
  match err {
    VmError::Host(diag) => {
      let state = diag.sqlstate.to_string();
      Error::from(SqlErr::new(
        1105,
        sqlstate_static(&state),
        diag.message.to_string(),
      ))
    }
    other => Error::from(SqlErr::internal(format!("routine failed: {other}"))),
  }
}

/// Returns a static SQLSTATE for a diagnostic, falling back to `HY000`.
fn sqlstate_static(state: &str) -> &'static str {
  match state {
    "02000" => "02000",
    "0A000" => "0A000",
    "22003" => "22003",
    "22012" => "22012",
    "23000" => "23000",
    "42000" => "42000",
    "42S01" => "42S01",
    "42S02" => "42S02",
    _ => "HY000",
  }
}

/// Maps one savepoint failure onto the VM host failure.
fn savepoint_err(err: impl Display) -> VmError {
  vm_err(Error::from(SqlErr::internal(format!(
    "savepoint failed: {err}"
  ))))
}

/// Maps one commit or rollback failure onto the VM host failure.
fn commit_err(err: impl Display) -> VmError {
  vm_err(Error::from(SqlErr::internal(format!(
    "routine transaction failed: {err}"
  ))))
}
