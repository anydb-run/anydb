//! IR interpreter.
//!
//! One [`ExecState`] owns the `O(1)` slot vector, the frame stack used by
//! `EXCEPTION`, materialized cursors and the collected result. The host only
//! sees prepared SQL, savepoints and transaction control.

use core::cmp::Ordering;
use std::rc::Rc;

use anydb_base::OwnedDatum;
use anydb_pg_err::{
  SQLSTATE_NULL_VALUE_NOT_ALLOWED, SQLSTATE_RAISE_EXCEPTION, SQLSTATE_TOO_MANY_ROWS,
  SQLSTATE_UNDEFINED_COLUMN,
};

use crate::{
  ast::{DiagItem, FunctionKind, ParamMode, RaiseLevel, RaiseOption},
  error::{Diag, Error, Result, condition_sqlstate},
  host::{Notice, NoticeLevel, PlSqlHost, SqlOutcome, format_raise},
  ir::{CompiledFunction, ExprId, ExprNode, Instr, Place, RaiseInstr, RetKind, SqlSpec},
  value::{BinOp, as_text, binary, bool3, compare, format_datum, like, to_i64, truth, unary},
};

/// Where a PL/pgSQL call was entered from.
#[derive(Debug, Clone, Copy)]
pub struct CallCfg {
  /// Direct call from the client, not nested inside another routine.
  pub top_level: bool,
  /// Inside an explicit `BEGIN` transaction block.
  pub explicit_txn: bool,
  /// Fired as a trigger body.
  pub trigger: bool,
}

impl Default for CallCfg {
  fn default() -> Self {
    Self {
      top_level: true,
      explicit_txn: false,
      trigger: false,
    }
  }
}

impl CallCfg {
  /// A function called from inside a statement.
  pub const fn nested() -> Self {
    Self {
      top_level: false,
      explicit_txn: false,
      trigger: false,
    }
  }

  /// A top-level `CALL`, optionally inside an explicit transaction.
  pub const fn top_level_call(explicit_txn: bool) -> Self {
    Self {
      top_level: true,
      explicit_txn,
      trigger: false,
    }
  }
}

/// Result of one routine call.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CallResult {
  /// Scalar return value.
  pub scalar: Option<OwnedDatum>,
  /// Trigger record return value (`NEW`/`OLD` or `None` for `RETURN NULL`).
  pub record: Option<Record>,
  /// `SETOF`, `TABLE` or `OUT` rows.
  pub row_li: Vec<Vec<OwnedDatum>>,
  /// Result column names.
  pub col_li: Vec<String>,
}

/// One materialized record variable.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Record {
  /// Lowercased column names.
  pub col_li: Rc<Vec<String>>,
  /// Values aligned with [`Self::col_li`].
  pub val_li: Vec<OwnedDatum>,
}

/// One materialized cursor.
#[derive(Debug, Clone, Default)]
struct Cursor {
  row_li: Vec<Vec<OwnedDatum>>,
  col_li: Rc<Vec<String>>,
  pos: usize,
}

/// One active exception handler and the frame depth it started at.
struct HandlerCtx {
  diag: Diag,
  frame_len: usize,
}

/// One open block at runtime.
#[derive(Debug, Clone, Copy)]
struct Frame {
  has_savepoint: bool,
  handler_pc: Option<u32>,
  cursor_base: u16,
}

/// Interpreter state for one call.
struct ExecState {
  scalar_li: Vec<OwnedDatum>,
  record_li: Vec<Option<Record>>,
  array_li: Vec<Option<Vec<OwnedDatum>>>,
  frame_li: Vec<Frame>,
  cursor_li: Vec<Option<Cursor>>,
  handler_li: Vec<HandlerCtx>,
  row_count: i64,
  ret_row_li: Vec<Vec<OwnedDatum>>,
  ret_scalar: Option<OwnedDatum>,
  ret_record: Option<Option<Record>>,
  returned: bool,
  cfg: CallCfg,
}

/// Control flow after one instruction.
enum Flow {
  Next,
  Jump(u32),
  Return,
}

/// Invokes a compiled function or procedure.
pub fn invoke<H: PlSqlHost>(
  func: &CompiledFunction,
  host: &mut H,
  arg_li: &[OwnedDatum],
  cfg: CallCfg,
) -> Result<CallResult> {
  let mut state = ExecState::new(func, cfg);
  bind_param(func, &mut state, host, arg_li)?;
  if func.strict && strict_input_null(func, &state) {
    return Ok(match func.ret {
      RetKind::Scalar => CallResult {
        scalar: Some(OwnedDatum::Null),
        ..CallResult::default()
      },
      _ => CallResult::default(),
    });
  }
  run_state(func, state, host)
}

/// Invokes a compiled `RETURNS trigger` routine with optional `OLD` and `NEW` records.
pub fn invoke_trigger<H: PlSqlHost>(
  func: &CompiledFunction,
  host: &mut H,
  old: Option<Record>,
  new: Option<Record>,
  cfg: CallCfg,
) -> Result<CallResult> {
  let mut state = ExecState::new(func, cfg);
  if let Some(slot) = func.trigger_old_slot
    && let Some(target) = state.record_li.get_mut(slot as usize)
  {
    *target = old;
  }
  if let Some(slot) = func.trigger_new_slot
    && let Some(target) = state.record_li.get_mut(slot as usize)
  {
    *target = new;
  }
  run_state(func, state, host)
}

fn run_state<H: PlSqlHost>(
  func: &CompiledFunction,
  mut state: ExecState,
  host: &mut H,
) -> Result<CallResult> {
  let end = func.instr_li.len() as u32;
  let mut pc = 0u32;
  while pc < end {
    match exec_instr(func, &mut state, host, pc) {
      Ok(Flow::Next) => pc += 1,
      Ok(Flow::Jump(target)) => pc = target,
      Ok(Flow::Return) => {
        state.unwind_all(host, true)?;
        check_fallthrough(func, &state)?;
        return Ok(finish(func, state));
      }
      Err(error) => match catch_error(func, &mut state, host, &error)? {
        Some(target) => pc = target,
        None => return Err(error),
      },
    }
  }
  state.unwind_all(host, true)?;
  check_fallthrough(func, &state)?;
  Ok(finish(func, state))
}

/// Invokes an anonymous `DO` block.
pub fn invoke_do<H: PlSqlHost>(func: &CompiledFunction, host: &mut H) -> Result<CallResult> {
  invoke(func, host, &[], CallCfg::default())
}

impl ExecState {
  fn new(func: &CompiledFunction, cfg: CallCfg) -> Self {
    let slot_cnt = func.slot_li.len();
    Self {
      scalar_li: vec![OwnedDatum::Null; slot_cnt],
      record_li: vec![None; slot_cnt],
      array_li: vec![None; slot_cnt],
      frame_li: Vec::new(),
      cursor_li: vec![None; usize::from(func.cursor_cnt)],
      handler_li: Vec::new(),
      row_count: 0,
      ret_row_li: Vec::new(),
      ret_scalar: None,
      ret_record: None,
      returned: false,
      cfg,
    }
  }

  fn out_row(&self, func: &CompiledFunction) -> Vec<OwnedDatum> {
    func
      .out_col_li
      .iter()
      .map(|col| {
        self
          .scalar_li
          .get(col.slot as usize)
          .cloned()
          .unwrap_or(OwnedDatum::Null)
      })
      .collect()
  }

  fn close_cursor_since(&mut self, base: u16) {
    for id in base..self.cursor_li.len() as u16 {
      if let Some(slot) = self.cursor_li.get_mut(id as usize) {
        *slot = None;
      }
    }
  }

  fn unwind_all<H: PlSqlHost>(&mut self, host: &mut H, release: bool) -> Result<()> {
    let mut first_err = None;
    while let Some(frame) = self.frame_li.pop() {
      if frame.has_savepoint {
        let outcome = if release {
          host.release_savepoint()
        } else {
          host.rollback_savepoint()
        };
        if let Err(err) = outcome {
          first_err.get_or_insert(err);
        }
      }
      self.close_cursor_since(frame.cursor_base);
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }
}

/// Whether a `STRICT` function saw a null input after defaults were applied.
fn strict_input_null(func: &CompiledFunction, state: &ExecState) -> bool {
  func.param_li.iter().any(|param| {
    param.mode.is_input()
      && param.mode != ParamMode::Variadic
      && state
        .scalar_li
        .get(param.slot as usize)
        .is_none_or(OwnedDatum::is_null)
  })
}

/// Binds caller arguments and default expressions in declaration order.
fn bind_param<H: PlSqlHost>(
  func: &CompiledFunction,
  state: &mut ExecState,
  host: &mut H,
  arg_li: &[OwnedDatum],
) -> Result<()> {
  let mut arg_idx = 0usize;
  for param in &func.param_li {
    let slot = param.slot as usize;
    match param.mode {
      ParamMode::Variadic => {
        let rest = arg_li.get(arg_idx..).unwrap_or(&[]);
        if let Some(array) = state.array_li.get_mut(slot) {
          *array = Some(rest.to_vec());
        }
        arg_idx = arg_li.len();
      }
      ParamMode::In | ParamMode::InOut => {
        if let Some(value) = arg_li.get(arg_idx) {
          if let Some(target) = state.scalar_li.get_mut(slot) {
            *target = value.clone();
          }
          arg_idx += 1;
        } else if let Some(default) = param.default {
          let value = eval_expr(func, state, host, default)?;
          if let Some(target) = state.scalar_li.get_mut(slot) {
            *target = value;
          }
        } else {
          return Err(Error::InvalidParam(format!(
            "too few arguments for function \"{}\"",
            func.name
          )));
        }
      }
      ParamMode::Out => {}
    }
  }
  if arg_idx < arg_li.len() {
    return Err(Error::InvalidParam(format!(
      "too many arguments for function \"{}\"",
      func.name
    )));
  }
  Ok(())
}

/// Executes one instruction.
fn exec_instr<H: PlSqlHost>(
  func: &CompiledFunction,
  state: &mut ExecState,
  host: &mut H,
  pc: u32,
) -> Result<Flow> {
  let Some(instr) = func.instr_li.get(pc as usize) else {
    return Err(Error::Internal("instruction pointer out of range"));
  };
  match instr {
    Instr::Assign { target, expr } => {
      let value = eval_expr(func, state, host, *expr)?;
      assign_place(func, state, host, target, value)?;
      Ok(Flow::Next)
    }
    Instr::BlockEnter {
      handler,
      savepoint,
      cursor_base,
    } => {
      if *savepoint {
        host.push_savepoint()?;
      }
      state.frame_li.push(Frame {
        has_savepoint: *savepoint,
        handler_pc: *handler,
        cursor_base: *cursor_base,
      });
      Ok(Flow::Next)
    }
    Instr::BlockLeave => {
      let Some(frame) = state.frame_li.last() else {
        return Ok(Flow::Next);
      };
      let has_savepoint = frame.has_savepoint;
      let cursor_base = frame.cursor_base;
      if has_savepoint {
        // Keep the frame until the savepoint releases, so a failure here can
        // still be rolled back by the enclosing exception handler.
        host.release_savepoint()?;
      }
      state.frame_li.pop();
      state.close_cursor_since(cursor_base);
      Ok(Flow::Next)
    }
    Instr::SlotReset(slot) => {
      let idx = *slot as usize;
      if let Some(target) = state.scalar_li.get_mut(idx) {
        *target = OwnedDatum::Null;
      }
      if let Some(target) = state.record_li.get_mut(idx) {
        *target = None;
      }
      if let Some(target) = state.array_li.get_mut(idx) {
        *target = None;
      }
      Ok(Flow::Next)
    }
    Instr::Jump(target) => Ok(Flow::Jump(*target)),
    Instr::JumpIf {
      expr,
      target,
      when_true,
    } => {
      let value = eval_expr(func, state, host, *expr)?;
      if truth(&value)? == *when_true {
        Ok(Flow::Jump(*target))
      } else {
        Ok(Flow::Next)
      }
    }
    Instr::JumpFrame {
      target,
      frame_keep,
      handler_keep,
    } => {
      unwind_frame_to(state, host, *frame_keep, *handler_keep)?;
      Ok(Flow::Jump(*target))
    }
    Instr::JumpFrameIf {
      expr,
      target,
      frame_keep,
      handler_keep,
      when_true,
    } => {
      let value = eval_expr(func, state, host, *expr)?;
      if truth(&value)? == *when_true {
        unwind_frame_to(state, host, *frame_keep, *handler_keep)?;
        Ok(Flow::Jump(*target))
      } else {
        Ok(Flow::Next)
      }
    }
    Instr::ForRangeInit {
      slot,
      lo,
      hi,
      step,
      reverse,
    } => {
      let lo_value = eval_expr(func, state, host, *lo)?;
      let bound_value = state
        .scalar_li
        .get(*hi as usize)
        .cloned()
        .unwrap_or(OwnedDatum::Null);
      let (start_value, bound_value) = if *reverse {
        (bound_value, lo_value)
      } else {
        (lo_value, bound_value)
      };
      let step_value = state
        .scalar_li
        .get(*step as usize)
        .cloned()
        .unwrap_or(OwnedDatum::Null);
      let mut step_num = if step_value.is_null() {
        1
      } else {
        to_i64(&step_value)?
      };
      if step_num <= 0 {
        return Err(Error::raise(
          "22012",
          "BY value of FOR loop must be greater than zero",
        ));
      }
      if *reverse {
        step_num = -step_num;
      }
      if let Some(target) = state.scalar_li.get_mut(*step as usize) {
        *target = OwnedDatum::Int8(step_num);
      }
      if let Some(target) = state.scalar_li.get_mut(*hi as usize) {
        *target = bound_value.clone();
      }
      let start = if start_value.is_null() {
        OwnedDatum::Null
      } else {
        loop_int(to_i64(&start_value)?)
      };
      if let Some(target) = state.scalar_li.get_mut(*slot as usize) {
        *target = start;
      }
      Ok(Flow::Next)
    }
    Instr::ForRangeCheck {
      slot,
      hi,
      step,
      target,
    } => {
      let value = state
        .scalar_li
        .get(*slot as usize)
        .cloned()
        .unwrap_or(OwnedDatum::Null);
      let bound = state
        .scalar_li
        .get(*hi as usize)
        .cloned()
        .unwrap_or(OwnedDatum::Null);
      if value.is_null() || bound.is_null() {
        return Ok(Flow::Jump(*target));
      }
      let value = to_i64(&value)?;
      let bound = to_i64(&bound)?;
      let step_value = state
        .scalar_li
        .get(*step as usize)
        .cloned()
        .unwrap_or(OwnedDatum::Null);
      let step_num = to_i64(&step_value)?;
      let done = if step_num > 0 {
        value > bound
      } else {
        value < bound
      };
      Ok(if done {
        Flow::Jump(*target)
      } else {
        Flow::Next
      })
    }
    Instr::ForRangeNext { slot, step } => {
      let value = state
        .scalar_li
        .get(*slot as usize)
        .cloned()
        .unwrap_or(OwnedDatum::Null);
      let step_value = state
        .scalar_li
        .get(*step as usize)
        .cloned()
        .unwrap_or(OwnedDatum::Null);
      let next = to_i64(&value)?
        .checked_add(to_i64(&step_value)?)
        .ok_or_else(|| Error::raise("22003", "integer out of range"))?;
      if let Some(target) = state.scalar_li.get_mut(*slot as usize) {
        *target = loop_int(next);
      }
      Ok(Flow::Next)
    }
    Instr::CursorOpen { id, rec, spec } => {
      let _ = rec;
      let outcome = run_static(func, state, host, *spec)?;
      open_cursor(state, *id, outcome);
      Ok(Flow::Next)
    }
    Instr::CursorOpenExecute {
      id,
      rec,
      sql,
      using_li,
    } => {
      let _ = rec;
      let outcome = run_dynamic(func, state, host, *sql, using_li)?;
      open_cursor(state, *id, outcome);
      Ok(Flow::Next)
    }
    Instr::CursorNext { id, rec, target } => {
      let fetched = {
        let Some(cursor) = state
          .cursor_li
          .get_mut(*id as usize)
          .and_then(Option::as_mut)
        else {
          return Ok(Flow::Jump(*target));
        };
        if cursor.pos < cursor.row_li.len() {
          let row = cursor.row_li[cursor.pos].clone();
          let col_li = Rc::clone(&cursor.col_li);
          cursor.pos += 1;
          Some((col_li, row))
        } else {
          None
        }
      };
      match fetched {
        Some((col_li, val_li)) => {
          if let Some(slot) = state.record_li.get_mut(*rec as usize) {
            *slot = Some(Record { col_li, val_li });
          }
          Ok(Flow::Next)
        }
        None => {
          if let Some(slot) = state.cursor_li.get_mut(*id as usize) {
            *slot = None;
          }
          Ok(Flow::Jump(*target))
        }
      }
    }
    Instr::CursorClose { id } => {
      if let Some(slot) = state.cursor_li.get_mut(*id as usize) {
        *slot = None;
      }
      Ok(Flow::Next)
    }
    Instr::ExecSql { spec, into, strict } => {
      let outcome = run_static(func, state, host, *spec)?;
      state.row_count = outcome.row_count() as i64;
      assign_outcome(func, state, host, into, *strict, &outcome)?;
      Ok(Flow::Next)
    }
    Instr::ExecDynamic {
      sql,
      using_li,
      into,
      strict,
    } => {
      let outcome = run_dynamic(func, state, host, *sql, using_li)?;
      state.row_count = outcome.row_count() as i64;
      assign_outcome(func, state, host, into, *strict, &outcome)?;
      Ok(Flow::Next)
    }
    Instr::Perform { spec } => {
      let outcome = run_static(func, state, host, *spec)?;
      state.row_count = outcome.row_count() as i64;
      Ok(Flow::Next)
    }
    Instr::ReturnValue { expr } => {
      if let Some(expr) = expr {
        state.ret_scalar = Some(eval_expr(func, state, host, *expr)?);
      }
      state.returned = true;
      Ok(Flow::Return)
    }
    Instr::ReturnNext { expr } => {
      let row = if let Some(expr) = expr {
        vec![eval_expr(func, state, host, *expr)?]
      } else {
        state.out_row(func)
      };
      state.ret_row_li.push(row);
      Ok(Flow::Next)
    }
    Instr::ReturnQuery { spec } => {
      let outcome = run_static(func, state, host, *spec)?;
      state.row_count = outcome.row_count() as i64;
      append_row(func, state, outcome.row_li);
      Ok(Flow::Next)
    }
    Instr::ReturnRecord { slot } => {
      let record = slot.and_then(|s| state.record_li.get(s as usize).and_then(Clone::clone));
      state.ret_record = Some(record);
      state.returned = true;
      Ok(Flow::Return)
    }
    Instr::ReturnQueryExecute { sql, using_li } => {
      let outcome = run_dynamic(func, state, host, *sql, using_li)?;
      state.row_count = outcome.row_count() as i64;
      append_row(func, state, outcome.row_li);
      Ok(Flow::Next)
    }
    Instr::Raise(raise) => exec_raise(func, state, host, raise),
    Instr::GetDiag { stacked, assign_li } => {
      if *stacked && state.handler_li.is_empty() {
        return Err(Error::raise(
          "0Z002",
          "stacked diagnostics accessed without an active exception handler",
        ));
      }
      for (place, item) in assign_li {
        let value = diag_value(state, *item);
        assign_place(func, state, host, place, value)?;
      }
      Ok(Flow::Next)
    }
    Instr::Commit => {
      if !txn_allowed(func, state, host) {
        return Err(Error::InvalidTxnTermination);
      }
      host.commit()?;
      Ok(Flow::Next)
    }
    Instr::Rollback => {
      if !txn_allowed(func, state, host) {
        return Err(Error::InvalidTxnTermination);
      }
      host.rollback_txn()?;
      Ok(Flow::Next)
    }
    Instr::HandlerMatch { cond_li, target } => {
      let matched = state.handler_li.last().is_some_and(|ctx| {
        cond_li
          .iter()
          .any(|cond| cond.is_match(ctx.diag.sqlstate.as_str()))
      });
      Ok(if matched {
        Flow::Next
      } else {
        Flow::Jump(*target)
      })
    }
    Instr::HandlerLeave => {
      state.handler_li.pop();
      Ok(Flow::Next)
    }
  }
}

/// Releases block frames above `frame_keep` during an `EXIT` or `CONTINUE`.
fn unwind_frame_to<H: PlSqlHost>(
  state: &mut ExecState,
  host: &mut H,
  frame_keep: u16,
  handler_keep: u16,
) -> Result<()> {
  while state.handler_li.len() > usize::from(handler_keep) {
    state.handler_li.pop();
  }
  let mut first_err = None;
  while state.frame_li.len() > usize::from(frame_keep) {
    let Some(frame) = state.frame_li.pop() else {
      break;
    };
    if frame.has_savepoint
      && let Err(err) = host.release_savepoint()
    {
      first_err.get_or_insert(err);
    }
    state.close_cursor_since(frame.cursor_base);
  }
  match first_err {
    Some(err) => Err(err),
    None => Ok(()),
  }
}

/// Rejects falling off the end of a scalar function without `RETURN`.
fn check_fallthrough(func: &CompiledFunction, state: &ExecState) -> Result<()> {
  // A function with OUT parameters returns their row on fallthrough.
  if func.kind == FunctionKind::Function
    && matches!(func.ret, RetKind::Scalar | RetKind::Trigger)
    && func.out_col_li.is_empty()
    && !state.returned
  {
    return Err(Error::raise(
      "2F005",
      "control reached end of function without RETURN",
    ));
  }
  Ok(())
}

/// Narrows a loop counter to `int4` when it fits, matching PostgreSQL.
fn loop_int(value: i64) -> OwnedDatum {
  match i32::try_from(value) {
    Ok(value) => OwnedDatum::Int4(value),
    Err(_) => OwnedDatum::Int8(value),
  }
}

/// Whether transaction control is legal at this point.
fn txn_allowed<H: PlSqlHost>(func: &CompiledFunction, state: &ExecState, host: &H) -> bool {
  matches!(func.kind, FunctionKind::Procedure | FunctionKind::Do)
    && !func.security_definer
    && !func.set_guc
    && state.cfg.top_level
    && !state.cfg.explicit_txn
    && !state.cfg.trigger
    && state.handler_li.is_empty()
    && host.savepoint_depth() == 0
}

fn open_cursor(state: &mut ExecState, id: u16, outcome: SqlOutcome) {
  let col_li = Rc::new(
    outcome
      .column_li
      .iter()
      .map(|col| col.name.clone())
      .collect(),
  );
  if let Some(slot) = state.cursor_li.get_mut(id as usize) {
    *slot = Some(Cursor {
      row_li: outcome.row_li,
      col_li,
      pos: 0,
    });
  }
}

/// Executes one embedded statement with evaluated parameters.
fn run_static<H: PlSqlHost>(
  func: &CompiledFunction,
  state: &mut ExecState,
  host: &mut H,
  spec: u16,
) -> Result<SqlOutcome> {
  let Some(spec) = func.sql_li.get(spec as usize) else {
    return Err(Error::Internal("SQL spec out of range"));
  };
  let mut param_li = Vec::with_capacity(spec.param_li.len());
  for expr in &spec.param_li {
    param_li.push(eval_expr(func, state, host, *expr)?);
  }
  execute_spec(host, spec, &param_li)
}

fn execute_spec<H: PlSqlHost>(
  host: &mut H,
  spec: &SqlSpec,
  param_li: &[OwnedDatum],
) -> Result<SqlOutcome> {
  let plan = host.prepare(&spec.sql)?;
  host.execute(plan, param_li)
}

/// Evaluates an `EXECUTE` statement's text and `USING` parameters.
fn run_dynamic<H: PlSqlHost>(
  func: &CompiledFunction,
  state: &mut ExecState,
  host: &mut H,
  sql: ExprId,
  using_li: &[ExprId],
) -> Result<SqlOutcome> {
  let sql_value = eval_expr(func, state, host, sql)?;
  let sql_text = as_text(&sql_value)?;
  let mut param_li = Vec::with_capacity(using_li.len());
  for expr in using_li {
    param_li.push(eval_expr(func, state, host, *expr)?);
  }
  host.execute_sql(sql_text, &param_li)
}

/// Appends query rows to the collected set result.
fn append_row(func: &CompiledFunction, state: &mut ExecState, row_li: Vec<Vec<OwnedDatum>>) {
  match func.ret {
    RetKind::SetOfScalar => {
      for row in row_li {
        state
          .ret_row_li
          .push(vec![row.into_iter().next().unwrap_or(OwnedDatum::Null)]);
      }
    }
    RetKind::Table | RetKind::Record => {
      state.ret_row_li.extend(row_li);
    }
    RetKind::Scalar | RetKind::Void | RetKind::Trigger => {}
  }
}

/// Assigns the first row of an outcome to `INTO` targets.
fn assign_outcome<H: PlSqlHost>(
  func: &CompiledFunction,
  state: &mut ExecState,
  host: &mut H,
  place_li: &[Place],
  strict: bool,
  outcome: &SqlOutcome,
) -> Result<()> {
  if place_li.is_empty() {
    return Ok(());
  }
  if strict {
    if outcome.row_li.is_empty() {
      return Err(Error::raise(
        "P0002",
        "query returned no rows for SELECT INTO STRICT",
      ));
    }
    if outcome.row_li.len() > 1 {
      return Err(Error::raise(
        SQLSTATE_TOO_MANY_ROWS,
        "query returned more than one row for SELECT INTO STRICT",
      ));
    }
  }
  if place_li.len() == 1
    && let Some(Place::Record(slot)) = place_li.first()
  {
    let col_li = Rc::new(
      outcome
        .column_li
        .iter()
        .map(|col| col.name.clone())
        .collect::<Vec<_>>(),
    );
    let val_li = outcome
      .row_li
      .first()
      .cloned()
      .unwrap_or_else(|| vec![OwnedDatum::Null; col_li.len()]);
    if let Some(record) = state.record_li.get_mut(*slot as usize) {
      *record = Some(Record { col_li, val_li });
    }
    let _ = func;
    return Ok(());
  }
  let row = outcome.row_li.first();
  for (idx, place) in place_li.iter().enumerate() {
    let value = row
      .and_then(|row| row.get(idx))
      .cloned()
      .unwrap_or(OwnedDatum::Null);
    assign_place(func, state, host, place, value)?;
  }
  Ok(())
}

/// Writes one value into a scalar, record field or array element.
fn assign_place<H: PlSqlHost>(
  func: &CompiledFunction,
  state: &mut ExecState,
  host: &mut H,
  place: &Place,
  value: OwnedDatum,
) -> Result<()> {
  match place {
    Place::Slot(slot) => {
      if value.is_null()
        && func
          .slot_li
          .get(*slot as usize)
          .is_some_and(|def| def.not_null)
      {
        let name = func
          .slot_li
          .get(*slot as usize)
          .and_then(|def| def.name.as_deref())
          .unwrap_or("?");
        return Err(Error::raise(
          SQLSTATE_NULL_VALUE_NOT_ALLOWED,
          format!("null value cannot be assigned to variable \"{name}\" declared NOT NULL"),
        ));
      }
      if let Some(target) = state.scalar_li.get_mut(*slot as usize) {
        *target = value;
      }
      Ok(())
    }
    Place::Field { slot, field } => {
      let Some(Some(record)) = state.record_li.get_mut(*slot as usize) else {
        return Err(Error::raise(
          SQLSTATE_UNDEFINED_COLUMN,
          "record variable is not assigned",
        ));
      };
      match record
        .col_li
        .iter()
        .position(|name| name.eq_ignore_ascii_case(field))
      {
        Some(idx) => {
          if let Some(target) = record.val_li.get_mut(idx) {
            *target = value;
          } else {
            record.val_li.push(value);
          }
          Ok(())
        }
        None => Err(Error::raise(
          SQLSTATE_UNDEFINED_COLUMN,
          format!("record has no field \"{field}\""),
        )),
      }
    }
    Place::Index { slot, index } => {
      let index_value = eval_expr(func, state, host, *index)?;
      let Some(Some(array)) = state.array_li.get_mut(*slot as usize) else {
        return Err(Error::raise("2202E", "array variable is not assigned"));
      };
      let idx = to_i64(&index_value)?;
      if idx < 1 || idx as usize > array.len() {
        return Err(Error::raise("2202E", "array subscript out of range"));
      }
      if let Some(target) = array.get_mut(idx as usize - 1) {
        *target = value;
      }
      Ok(())
    }
    Place::Record(_) => Err(Error::TypeMismatch(
      "a whole record can only be assigned by INTO".to_owned(),
    )),
  }
}

/// Evaluates one expression node.
fn eval_expr<H: PlSqlHost>(
  func: &CompiledFunction,
  state: &mut ExecState,
  host: &mut H,
  id: ExprId,
) -> Result<OwnedDatum> {
  let Some(node) = func.expr_li.get(id as usize) else {
    return Err(Error::Internal("expression id out of range"));
  };
  match node {
    ExprNode::Const(value) => Ok(value.clone()),
    ExprNode::Slot(slot) => Ok(
      state
        .scalar_li
        .get(*slot as usize)
        .cloned()
        .unwrap_or(OwnedDatum::Null),
    ),
    ExprNode::Field { slot, field } => {
      let Some(Some(record)) = state.record_li.get(*slot as usize) else {
        return Err(Error::raise(
          SQLSTATE_UNDEFINED_COLUMN,
          "record variable is not assigned",
        ));
      };
      match record
        .col_li
        .iter()
        .position(|name| name.eq_ignore_ascii_case(field))
      {
        Some(idx) => Ok(record.val_li.get(idx).cloned().unwrap_or(OwnedDatum::Null)),
        None => Err(Error::raise(
          SQLSTATE_UNDEFINED_COLUMN,
          format!("record has no field \"{field}\""),
        )),
      }
    }
    ExprNode::Index { slot, index } => {
      let idx_value = eval_expr(func, state, host, *index)?;
      let Some(Some(array)) = state.array_li.get(*slot as usize) else {
        return Ok(OwnedDatum::Null);
      };
      let idx = to_i64(&idx_value)?;
      if idx < 1 || idx as usize > array.len() {
        return Ok(OwnedDatum::Null);
      }
      Ok(
        array
          .get(idx as usize - 1)
          .cloned()
          .unwrap_or(OwnedDatum::Null),
      )
    }
    ExprNode::Unary(op, inner) => {
      let value = eval_expr(func, state, host, *inner)?;
      match unary(*op, &value) {
        Ok(value) => Ok(value),
        Err(Error::TypeMismatch(_)) => {
          let sql = format!("{} $1", op.sql_text());
          host.eval_expr(&sql, &[value])
        }
        Err(error) => Err(error),
      }
    }
    ExprNode::Binary(op, lhs, rhs) => {
      let left = eval_expr(func, state, host, *lhs)?;
      // SQL short-circuit: `false AND x` and `true OR x` skip the right side.
      if matches!(op, BinOp::And | BinOp::Or) {
        match bool3(&left) {
          Ok(Some(false)) if *op == BinOp::And => return Ok(OwnedDatum::Bool(false)),
          Ok(Some(true)) if *op == BinOp::Or => return Ok(OwnedDatum::Bool(true)),
          Ok(None) => {
            let right = eval_expr(func, state, host, *rhs)?;
            match (*op, bool3(&right)) {
              (BinOp::And, Ok(Some(false))) => return Ok(OwnedDatum::Bool(false)),
              (BinOp::Or, Ok(Some(true))) => return Ok(OwnedDatum::Bool(true)),
              (BinOp::And | BinOp::Or, Ok(_)) => return Ok(OwnedDatum::Null),
              _ => return bin_fallback(host, *op, left, right),
            }
          }
          _ => {}
        }
      }
      let right = eval_expr(func, state, host, *rhs)?;
      match binary(*op, &left, &right) {
        Ok(value) => Ok(value),
        Err(Error::TypeMismatch(_)) => bin_fallback(host, *op, left, right),
        Err(error) => Err(error),
      }
    }
    ExprNode::IsNull(inner, negated) => {
      let value = eval_expr(func, state, host, *inner)?;
      Ok(OwnedDatum::Bool(value.is_null() != *negated))
    }
    ExprNode::IsTruth(inner, expected, negated) => {
      let value = eval_expr(func, state, host, *inner)?;
      let matched = bool3(&value)? == Some(*expected);
      Ok(OwnedDatum::Bool(matched != *negated))
    }
    ExprNode::InList {
      expr,
      list,
      negated,
    } => {
      let value = eval_expr(func, state, host, *expr)?;
      let mut value_li = Vec::with_capacity(list.len() + 1);
      value_li.push(value.clone());
      let mut saw_null = value.is_null();
      let mut found = false;
      let mut unsupported = false;
      for candidate in list {
        let candidate = eval_expr(func, state, host, *candidate)?;
        match compare(&value, &candidate) {
          Ok(Some(Ordering::Equal)) => {
            found = true;
            value_li.push(candidate);
            break;
          }
          Ok(Some(_)) => {}
          Ok(None) => saw_null = true,
          Err(Error::TypeMismatch(_)) => unsupported = true,
          Err(error) => return Err(error),
        }
        value_li.push(candidate);
      }
      if unsupported && !found && !list.is_empty() {
        let mut sql = String::from(if *negated { "$1 NOT IN (" } else { "$1 IN (" });
        for idx in 2..=value_li.len() {
          if idx != 2 {
            sql.push(',');
          }
          sql.push('$');
          sql.push_str(&idx.to_string());
        }
        sql.push(')');
        return host.eval_expr(&sql, &value_li);
      }
      Ok(if found {
        OwnedDatum::Bool(!*negated)
      } else if saw_null {
        OwnedDatum::Null
      } else {
        OwnedDatum::Bool(*negated)
      })
    }
    ExprNode::Between {
      expr,
      lo,
      hi,
      negated,
    } => {
      let value = eval_expr(func, state, host, *expr)?;
      let low = eval_expr(func, state, host, *lo)?;
      let high = eval_expr(func, state, host, *hi)?;
      let lower = match compare(&value, &low) {
        Ok(ordering) => ordering,
        Err(Error::TypeMismatch(_)) => {
          let sql = format!("$1 {}BETWEEN $2 AND $3", if *negated { "NOT " } else { "" });
          return host.eval_expr(&sql, &[value, low, high]);
        }
        Err(error) => return Err(error),
      };
      let upper = match compare(&value, &high) {
        Ok(ordering) => ordering,
        Err(Error::TypeMismatch(_)) => {
          let sql = format!("$1 {}BETWEEN $2 AND $3", if *negated { "NOT " } else { "" });
          return host.eval_expr(&sql, &[value, low, high]);
        }
        Err(error) => return Err(error),
      };
      let inside = match (lower, upper) {
        (Some(Ordering::Less), _) => Some(false),
        (_, Some(Ordering::Greater)) => Some(false),
        (Some(_), Some(_)) => Some(true),
        _ => None,
      };
      Ok(match inside {
        Some(value) => OwnedDatum::Bool(value != *negated),
        None => OwnedDatum::Null,
      })
    }
    ExprNode::Like {
      expr,
      pattern,
      negated,
      case_insensitive,
    } => {
      let value = eval_expr(func, state, host, *expr)?;
      let pattern = eval_expr(func, state, host, *pattern)?;
      if value.is_null() || pattern.is_null() {
        return Ok(OwnedDatum::Null);
      }
      let text = format_datum(&value);
      let pattern = format_datum(&pattern);
      let matched = like(&text, &pattern, *case_insensitive);
      Ok(OwnedDatum::Bool(matched != *negated))
    }
    ExprNode::Host { sql, param_li } => {
      let mut value_li = Vec::with_capacity(param_li.len());
      for param in param_li {
        value_li.push(eval_expr(func, state, host, *param)?);
      }
      host.eval_expr(sql, &value_li)
    }
    ExprNode::Case {
      operand,
      when_li,
      else_expr,
    } => {
      let operand_value = match operand {
        Some(operand) => Some(eval_expr(func, state, host, *operand)?),
        None => None,
      };
      for (cond, result) in when_li {
        let candidate = eval_expr(func, state, host, *cond)?;
        let matched = match &operand_value {
          Some(operand_value) => compare(operand_value, &candidate)? == Some(Ordering::Equal),
          None => truth(&candidate)?,
        };
        if matched {
          return eval_expr(func, state, host, *result);
        }
      }
      match else_expr {
        Some(else_expr) => eval_expr(func, state, host, *else_expr),
        None => Ok(OwnedDatum::Null),
      }
    }
  }
}

/// Delegates an operator the local evaluator cannot handle to the host.
fn bin_fallback<H: PlSqlHost>(
  host: &mut H,
  op: BinOp,
  lhs: OwnedDatum,
  rhs: OwnedDatum,
) -> Result<OwnedDatum> {
  let sql = format!("$1 {} $2", op.sql_text());
  host.eval_expr(&sql, &[lhs, rhs])
}

/// Executes `RAISE`.
fn exec_raise<H: PlSqlHost>(
  func: &CompiledFunction,
  state: &mut ExecState,
  host: &mut H,
  raise: &RaiseInstr,
) -> Result<Flow> {
  if raise.rethrow {
    let Some(diag) = state.handler_li.last().map(|ctx| ctx.diag.clone()) else {
      return Err(Error::raise(
        SQLSTATE_RAISE_EXCEPTION,
        "no exception to re-raise",
      ));
    };
    return Err(Error::from_diag(diag));
  }
  let format = match raise.format {
    Some(expr) => {
      let value = eval_expr(func, state, host, expr)?;
      if value.is_null() {
        String::new()
      } else {
        format_datum(&value)
      }
    }
    None => String::new(),
  };
  let mut arg_li = Vec::with_capacity(raise.arg_li.len());
  for expr in &raise.arg_li {
    arg_li.push(eval_expr(func, state, host, *expr)?);
  }
  let mut diag = Diag::new(
    raise
      .sqlstate
      .clone()
      .unwrap_or_else(|| SQLSTATE_RAISE_EXCEPTION.to_owned()),
    format_raise(&format, &arg_li),
  );
  for (option, expr) in &raise.option_li {
    let value = eval_expr(func, state, host, *expr)?;
    let text = if value.is_null() {
      None
    } else {
      Some(format_datum(&value))
    };
    match option {
      RaiseOption::Message => {
        if let Some(text) = text {
          diag.message = text;
        }
      }
      RaiseOption::Detail => diag.detail = text,
      RaiseOption::Hint => diag.hint = text,
      RaiseOption::Errcode => {
        if let Some(code) = text {
          let upper = code.to_ascii_uppercase();
          if upper.len() == 5 && upper.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
            diag.sqlstate = upper;
          } else if let Some(sqlstate) = condition_sqlstate(&code) {
            diag.sqlstate = sqlstate.to_owned();
          } else {
            return Err(Error::InvalidParam(format!("invalid SQLSTATE \"{code}\"")));
          }
        }
      }
      RaiseOption::Column => diag.column = text,
      RaiseOption::Constraint => diag.constraint = text,
      RaiseOption::Datatype => diag.datatype = text,
      RaiseOption::Table => diag.table = text,
      RaiseOption::Schema => diag.schema = text,
    }
  }
  match raise.level {
    RaiseLevel::Exception => Err(Error::from_diag(diag)),
    level => {
      host.notice(&Notice {
        level: notice_level(level),
        message: &diag.message,
        detail: diag.detail.as_deref(),
        hint: diag.hint.as_deref(),
      });
      Ok(Flow::Next)
    }
  }
}

fn notice_level(level: RaiseLevel) -> NoticeLevel {
  match level {
    RaiseLevel::Debug => NoticeLevel::Debug,
    RaiseLevel::Log => NoticeLevel::Log,
    RaiseLevel::Info => NoticeLevel::Info,
    RaiseLevel::Notice => NoticeLevel::Notice,
    RaiseLevel::Warning => NoticeLevel::Warning,
    RaiseLevel::Exception => NoticeLevel::Notice,
  }
}

/// Builds one `GET DIAGNOSTICS` value.
fn diag_value(state: &ExecState, item: DiagItem) -> OwnedDatum {
  if item == DiagItem::RowCount {
    return OwnedDatum::Int8(state.row_count);
  }
  let Some(ctx) = state.handler_li.last() else {
    return OwnedDatum::Null;
  };
  let diag = &ctx.diag;
  let text = match item {
    DiagItem::ReturnedSqlstate => Some(diag.sqlstate.clone()),
    DiagItem::MessageText => Some(diag.message.clone()),
    DiagItem::ExceptionDetail => diag.detail.clone(),
    DiagItem::ExceptionHint => diag.hint.clone(),
    DiagItem::ExceptionContext => diag.context.clone(),
    DiagItem::ColumnName => diag.column.clone(),
    DiagItem::ConstraintName => diag.constraint.clone(),
    DiagItem::DatatypeName => diag.datatype.clone(),
    DiagItem::TableName => diag.table.clone(),
    DiagItem::SchemaName => diag.schema.clone(),
    DiagItem::RowCount => None,
  };
  match text {
    Some(text) => OwnedDatum::Text(text.into()),
    None => OwnedDatum::Null,
  }
}

/// Hands control to the innermost matching handler, or propagates the error.
fn catch_error<H: PlSqlHost>(
  func: &CompiledFunction,
  state: &mut ExecState,
  host: &mut H,
  error: &Error,
) -> Result<Option<u32>> {
  // A sequence refill is a cooperative retry signal, not a condition a
  // PL/pgSQL `EXCEPTION` handler may intercept: the async caller reserves the
  // value and reruns the routine from its start.
  if matches!(error, Error::SequenceRefill) {
    state.unwind_all(host, false)?;
    state.handler_li.clear();
    return Ok(None);
  }
  let mut diag = error.to_diag();
  if diag.context.is_none() {
    let name = if func.name.is_empty() {
      "DO block"
    } else {
      func.name.as_str()
    };
    diag.context = Some(format!("PL/pgSQL function {name}"));
  }
  let Some(pos) = state
    .frame_li
    .iter()
    .rposition(|frame| frame.handler_pc.is_some())
  else {
    state.unwind_all(host, false)?;
    state.handler_li.clear();
    return Ok(None);
  };
  while state.frame_li.len() > pos + 1 {
    if let Some(frame) = state.frame_li.pop() {
      if frame.has_savepoint {
        host.rollback_savepoint()?;
      }
      state.close_cursor_since(frame.cursor_base);
    }
  }
  let Some(frame) = state.frame_li.pop() else {
    state.handler_li.clear();
    return Ok(None);
  };
  if frame.has_savepoint {
    host.rollback_savepoint()?;
  }
  state.close_cursor_since(frame.cursor_base);
  let frame_len = state.frame_li.len();
  while state
    .handler_li
    .last()
    .is_some_and(|ctx| ctx.frame_len > frame_len)
  {
    state.handler_li.pop();
  }
  state.handler_li.push(HandlerCtx { diag, frame_len });
  Ok(frame.handler_pc)
}

/// Builds the final call result from collected state.
fn finish(func: &CompiledFunction, state: ExecState) -> CallResult {
  let out_row = if func.out_col_li.is_empty() {
    None
  } else {
    Some(state.out_row(func))
  };
  let mut row_li = state.ret_row_li;
  let mut scalar = state.ret_scalar;
  let mut col_li = func
    .out_col_li
    .iter()
    .map(|col| col.name.clone())
    .collect::<Vec<_>>();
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
    RetKind::Table | RetKind::Trigger => {}
    RetKind::SetOfScalar => {
      if col_li.is_empty() {
        col_li.push("?column?".to_owned());
      }
    }
  }
  CallResult {
    scalar,
    record: state.ret_record.flatten(),
    row_li,
    col_li,
  }
}
