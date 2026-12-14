//! MariaDB command dispatch: text queries, prepared statements and the
//! session surface built on the shared parser.

mod binary;
mod cursor;
mod result;
mod star;

use core::{str::from_utf8, time::Duration};
use std::time::Instant;

use anydb_base::TimeoutKind;
use anydb_kv::KvClient;
use anydb_mariadb_err::MariaDbDiag;
use anydb_mariadb_proto::{
  COM_STMT_EXECUTE, CURSOR_TYPE_READ_ONLY, Command, Error as ProtoError, SERVER_VERSION,
  StmtExecute, text_column,
};
use anydb_mariadb_sysview::MariaDbSysView;
use anydb_sql_ir::{Ident, IrExpr, IrStmt, QueryStmt, SetExpr, SetScope, ShowStmt};
use binary::param_literal;
use exec::show::run;
use hio::{Either, select, sync::AbortToken, time::sleep};
use result::{
  Reply, ResultBatch, send_error, send_ok, send_outcome, send_outcome_li, send_prepare_ok,
  send_rows, status,
};
use star::result_column_cnt;

use crate::{
  error::{Error, Result},
  exec::{self, parse_statement, placeholder_pos_li, substitute_param_li},
  module::repl::handle_slave_sql,
  session::{MariaDbSession, Prepared, binlog, store},
  wire::{MariaDbWire, result_terminator},
};

/// One result row, with `None` marking SQL NULL.
type Row = Vec<Option<Vec<u8>>>;
/// Column names paired with one result row.
type ResultSet = (Vec<String>, Row);

/// Outcome of one dispatched command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Control {
  /// The session keeps running.
  Continue,
  /// The peer asked to close the connection.
  Close,
}

/// Dispatches one decoded command payload.
pub(crate) async fn dispatch<B: KvClient>(
  wire: &mut MariaDbWire,
  session: &mut MariaDbSession<B>,
  seq: u8,
  payload: &[u8],
  abort: &AbortToken,
) -> Result<Control> {
  if payload.first() == Some(&COM_STMT_EXECUTE) {
    let known = payload.get(1..5).is_some_and(|raw| {
      session
        .prepared(u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]))
        .is_some()
    });
    if !known {
      send_error(wire, seq, &unknown_stmt_diag()).await?;
      return Ok(Control::Continue);
    }
  }
  let param_cnt = stmt_param_count(payload, session);
  let cmd = match Command::decode(payload, param_cnt) {
    Ok(cmd) => cmd,
    Err(err) => {
      let diag = match err {
        ProtoError::UnknownCommand(_) => MariaDbDiag::new(1047, "08S01", "Unknown command"),
        other => Error::Proto(other).diag(),
      };
      send_error(wire, seq, &diag).await?;
      return Ok(Control::Continue);
    }
  };
  match cmd {
    Command::Quit => Ok(Control::Close),
    Command::Ping => {
      send_ok(wire, seq, session).await?;
      Ok(Control::Continue)
    }
    Command::InitDb(name) => {
      match exec::use_database(session, name).await {
        Ok(()) => send_ok(wire, seq, session).await?,
        Err(err) => send_error(wire, seq, &err.diag()).await?,
      }
      Ok(Control::Continue)
    }
    Command::ResetConnection => {
      session.reset();
      send_ok(wire, seq, session).await?;
      Ok(Control::Continue)
    }
    Command::FieldList(_) => {
      let terminator = result_terminator(status(session), session.client_deprecate_eof);
      wire.write_packet(&terminator, seq.wrapping_add(1)).await?;
      Ok(Control::Continue)
    }
    Command::Query(sql) => handle_query(wire, session, seq, sql, abort).await,
    Command::StmtPrepare(sql) => handle_prepare(wire, session, seq, sql).await,
    Command::StmtExecute(exec) => handle_execute(wire, session, seq, exec, abort).await,
    Command::StmtClose(id) => {
      session.remove_prepared(id);
      Ok(Control::Continue)
    }
    Command::StmtFetch(fetch) => cursor::fetch(wire, session, seq, fetch).await,
    Command::StmtReset(id) => {
      if session.prepared(id).is_none() {
        send_error(wire, seq, &unknown_stmt_diag()).await?;
      } else {
        session.reset_prepared(id);
        send_ok(wire, seq, session).await?;
      }
      Ok(Control::Continue)
    }
    Command::RegisterSlave(slave) => {
      match binlog::register(session, &slave).await {
        Ok(()) => send_ok(wire, seq, session).await?,
        Err(err) => send_error(wire, seq, &err.diag()).await?,
      }
      Ok(Control::Continue)
    }
    Command::BinlogDump(dump) => {
      match binlog::dump(wire, session, seq.wrapping_add(1), &dump).await {
        Ok(()) => Ok(Control::Close),
        Err(err) => {
          send_error(wire, seq, &err.diag()).await?;
          Ok(Control::Continue)
        }
      }
    }
  }
}

/// Number of parameters the server bound for the statement of an execute frame.
fn stmt_param_count<B: KvClient>(payload: &[u8], session: &MariaDbSession<B>) -> u16 {
  if payload.first() != Some(&COM_STMT_EXECUTE) {
    return 0;
  }
  let Some(raw) = payload.get(1..5) else {
    return 0;
  };
  let id = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
  session
    .prepared(id)
    .map_or(0, |prepared| prepared.param_cnt)
}

/// Serves one `COM_QUERY` frame.
async fn handle_query<B: KvClient>(
  wire: &mut MariaDbWire,
  session: &mut MariaDbSession<B>,
  seq: u8,
  sql: &[u8],
  abort: &AbortToken,
) -> Result<Control> {
  let Ok(text) = from_utf8(sql) else {
    send_error(wire, seq, &Error::Protocol("query is not UTF-8").diag()).await?;
    return Ok(Control::Continue);
  };
  if let Some(result) = handle_slave_sql(session, text).await {
    match result {
      Ok(()) => send_ok(wire, seq, session).await?,
      Err(err) => send_error(wire, seq, &err.diag()).await?,
    }
    return Ok(Control::Continue);
  }
  let stmt_li = match parse_statement(text) {
    Ok(stmt_li) => stmt_li,
    Err(err) => {
      send_error(wire, seq, &err.diag()).await?;
      return Ok(Control::Continue);
    }
  };
  let Some(stmt) = stmt_li.first() else {
    send_error(wire, seq, &Error::Protocol("empty statement").diag()).await?;
    return Ok(Control::Continue);
  };
  if let IrStmt::Call(call) = stmt {
    return serve_call(wire, session, seq, call, false, abort).await;
  }
  if let IrStmt::Show(show) = stmt {
    return serve_show(wire, session, seq, show, None).await;
  }
  if let IrStmt::Select(query) = stmt
    && is_cooperative_query(query)
  {
    if let Some(engine) = session.engine.as_ref() {
      engine.status().record_select();
    }
    let (col_name_li, row) = evaluate_query(session, &query.body, abort).await?;
    let column_li: Vec<_> = col_name_li
      .iter()
      .map(|name| text_column(name.as_bytes(), b"", b""))
      .collect();
    let batch = ResultBatch {
      column_li: &column_li,
      row_li: vec![row],
      binary: false,
      status_extra: 0,
      stmt_cursor: None,
    };
    send_rows(wire, seq, session, batch).await?;
    return Ok(Control::Continue);
  }
  match exec::run(session, stmt, text, abort).await {
    Ok(outcome) => {
      let reply = Reply {
        binary: false,
        status_extra: 0,
      };
      send_outcome(wire, seq, session, outcome, reply, None).await?
    }
    Err(err) => send_error(wire, seq, &err.diag()).await?,
  }
  Ok(Control::Continue)
}

/// Whether a query is served by the cooperative session-scalar evaluator.
///
/// A query with a `FROM` clause always goes through the shared planner; only a
/// source-less projection whose expressions are literals, session variables or
/// the whitelisted scalar functions is evaluated here.
fn is_cooperative_query(query: &QueryStmt) -> bool {
  let SetExpr::Select(core) = &query.body else {
    return false;
  };
  if !core.from_li.is_empty() {
    return false;
  }
  core
    .item_li
    .iter()
    .any(|item| expr_has_call(&item.expr, "sleep") || is_session_expr(&item.expr))
}

/// Whether `expr` contains a call to `name`.
fn expr_has_call(expr: &IrExpr, name: &str) -> bool {
  match expr {
    IrExpr::FuncCall(call) => {
      call
        .name
        .last()
        .is_some_and(|ident| ident.as_str().eq_ignore_ascii_case(name))
        || call.arg_li.iter().any(|arg| expr_has_call(arg, name))
    }
    IrExpr::Unary { expr, .. }
    | IrExpr::Cast { expr, .. }
    | IrExpr::IsNull { expr, .. }
    | IrExpr::Prior { expr }
    | IrExpr::OuterMark { expr } => expr_has_call(expr, name),
    IrExpr::Binary { left, right, .. } => expr_has_call(left, name) || expr_has_call(right, name),
    IrExpr::Like {
      expr,
      pattern,
      escape,
      ..
    } => {
      expr_has_call(expr, name)
        || expr_has_call(pattern, name)
        || escape
          .as_deref()
          .is_some_and(|escape| expr_has_call(escape, name))
    }
    IrExpr::Between {
      expr, low, high, ..
    } => expr_has_call(expr, name) || expr_has_call(low, name) || expr_has_call(high, name),
    IrExpr::InList { expr, item_li, .. } => {
      expr_has_call(expr, name) || item_li.iter().any(|item| expr_has_call(item, name))
    }
    IrExpr::Case {
      operand,
      when_li,
      else_expr,
    } => {
      operand
        .as_deref()
        .is_some_and(|operand| expr_has_call(operand, name))
        || when_li
          .iter()
          .any(|arm| expr_has_call(&arm.when, name) || expr_has_call(&arm.then, name))
        || else_expr
          .as_deref()
          .is_some_and(|else_expr| expr_has_call(else_expr, name))
    }
    _ => false,
  }
}

/// Whether `expr` reads session state through a variable or whitelisted call.
fn is_session_expr(expr: &IrExpr) -> bool {
  match expr {
    IrExpr::SystemVar { .. } | IrExpr::UserVar(_) => true,
    IrExpr::FuncCall(call) => {
      call
        .name
        .last()
        .is_some_and(|ident| is_session_fn(ident.as_str()))
        || call.arg_li.iter().any(is_session_expr)
    }
    IrExpr::Unary { expr, .. } | IrExpr::Cast { expr, .. } | IrExpr::IsNull { expr, .. } => {
      is_session_expr(expr)
    }
    IrExpr::Binary { left, right, .. } => is_session_expr(left) || is_session_expr(right),
    IrExpr::Like {
      expr,
      pattern,
      escape,
      ..
    } => {
      is_session_expr(expr)
        || is_session_expr(pattern)
        || escape.as_deref().is_some_and(is_session_expr)
    }
    _ => false,
  }
}

/// Whether `name` is a session-only scalar function.
fn is_session_fn(name: &str) -> bool {
  matches!(
    name.to_ascii_lowercase().as_str(),
    "database" | "version" | "last_insert_id" | "current_user" | "user" | "connection_id"
  )
}

/// Renders one scoped system variable reference as its store key.
fn system_var_key(scope: Option<SetScope>, name: &Ident) -> String {
  match scope {
    Some(SetScope::Global) => format!("@@global.{}", name.as_str()),
    Some(SetScope::Session | SetScope::Local) => {
      format!("@@session.{}", name.as_str())
    }
    None => name.as_str().to_owned(),
  }
}

/// Loads the tenant and the current database namespace from the catalog.
///
/// A peer may have created the database or table this session names, so a cold
/// core reads the resident rows once before the name lookups run.
async fn load_session_namespace<B: KvClient>(session: &MariaDbSession<B>) -> Result<()> {
  let engine = session.engine()?;
  let tenant_id = session.identity.tenant_id;
  let budget = session.statement_budget(Instant::now());
  engine.ensure_tenant(tenant_id, budget).await?;
  let name = session.database();
  if name.is_empty() || MariaDbSysView::is_system_schema(name) {
    return Ok(());
  }
  let Some(db) = engine.database(tenant_id, name) else {
    return Ok(());
  };
  engine.ensure_namespace(tenant_id, &db, budget).await?;
  Ok(())
}

/// Serves one `SHOW` statement.
async fn serve_show<B: KvClient>(
  wire: &mut MariaDbWire,
  session: &mut MariaDbSession<B>,
  seq: u8,
  show: &ShowStmt,
  stmt_cursor: Option<u32>,
) -> Result<Control> {
  load_session_namespace(session).await?;
  match run(session, show).await {
    Ok(outcome) => {
      let reply = Reply {
        binary: false,
        status_extra: 0,
      };
      send_outcome(wire, seq, session, outcome, reply, stmt_cursor).await?
    }
    Err(err) => send_error(wire, seq, &err.diag()).await?,
  }
  Ok(Control::Continue)
}

/// Serves one `CALL` and streams every result set it produced.
async fn serve_call<B: KvClient>(
  wire: &mut MariaDbWire,
  session: &mut MariaDbSession<B>,
  seq: u8,
  call: &anydb_sql_ir::CallStmt,
  binary: bool,
  abort: &AbortToken,
) -> Result<Control> {
  match exec::run_call(session, call, abort).await {
    Ok(outcome_li) => {
      send_outcome_li(wire, seq, session, outcome_li, binary).await?;
    }
    Err(err) => send_error(wire, seq, &err.diag()).await?,
  }
  Ok(Control::Continue)
}

/// Serves one `COM_STMT_PREPARE` frame.
async fn handle_prepare<B: KvClient>(
  wire: &mut MariaDbWire,
  session: &mut MariaDbSession<B>,
  seq: u8,
  sql: &[u8],
) -> Result<Control> {
  let Ok(text) = from_utf8(sql) else {
    send_error(wire, seq, &Error::Protocol("statement is not UTF-8").diag()).await?;
    return Ok(Control::Continue);
  };
  let stmt_li = match parse_statement(text) {
    Ok(stmt_li) => stmt_li,
    Err(err) => {
      send_error(wire, seq, &err.diag()).await?;
      return Ok(Control::Continue);
    }
  };
  load_session_namespace(session).await?;
  let column_cnt = match stmt_li.first() {
    Some(IrStmt::Select(query)) => match result_column_cnt(session, &query.body) {
      Ok(cnt) => cnt,
      Err(err) => {
        send_error(wire, seq, &err.diag()).await?;
        return Ok(Control::Continue);
      }
    },
    _ => 0,
  };
  let param_cnt = u16::try_from(placeholder_pos_li(sql).len()).unwrap_or(u16::MAX);
  let stmt_id = session.take_stmt_id();
  session.insert_prepared(
    stmt_id,
    Prepared {
      sql: sql.to_vec(),
      param_cnt,
      param_type: Vec::new(),
    },
  );
  send_prepare_ok(wire, session, seq, stmt_id, param_cnt, column_cnt).await?;
  Ok(Control::Continue)
}

/// Serves one `COM_STMT_EXECUTE` frame.
async fn handle_execute<B: KvClient>(
  wire: &mut MariaDbWire,
  session: &mut MariaDbSession<B>,
  seq: u8,
  exec: StmtExecute<'_>,
  abort: &AbortToken,
) -> Result<Control> {
  let Some(prepared) = session.prepared(exec.stmt_id).cloned() else {
    send_error(wire, seq, &unknown_stmt_diag()).await?;
    return Ok(Control::Continue);
  };
  // A new execution supersedes any cursor the previous one left open.
  session.cursor.remove(&exec.stmt_id);
  let stmt_cursor = (exec.cursor_flag == CURSOR_TYPE_READ_ONLY).then_some(exec.stmt_id);
  let literal_li = if exec.param_count == 0 {
    Vec::new()
  } else {
    let type_li = if exec.new_params_bound {
      exec.param_type
    } else {
      prepared.param_type.as_slice()
    };
    let param_iter = match exec.param_iter(type_li) {
      Ok(param_iter) => param_iter,
      Err(err) => {
        send_error(wire, seq, &Error::Proto(err).diag()).await?;
        return Ok(Control::Continue);
      }
    };
    let mut out = Vec::with_capacity(usize::from(exec.param_count));
    for value in param_iter {
      match value {
        Ok(value) => match param_literal(&value) {
          Ok(literal) => out.push(literal),
          Err(err) => {
            send_error(wire, seq, &err.diag()).await?;
            return Ok(Control::Continue);
          }
        },
        Err(err) => {
          send_error(wire, seq, &Error::Proto(err).diag()).await?;
          return Ok(Control::Continue);
        }
      }
    }
    if exec.new_params_bound
      && let Some(entry) = session.prepared_mut(exec.stmt_id)
    {
      entry.param_type = exec.param_type.to_vec();
    }
    out
  };
  let Ok(raw) = from_utf8(&prepared.sql) else {
    send_error(wire, seq, &Error::Protocol("statement is not UTF-8").diag()).await?;
    return Ok(Control::Continue);
  };
  let text = match substitute_param_li(raw, &literal_li) {
    Ok(text) => text,
    Err(err) => {
      send_error(wire, seq, &err.diag()).await?;
      return Ok(Control::Continue);
    }
  };
  let stmt_li = match parse_statement(&text) {
    Ok(stmt_li) => stmt_li,
    Err(err) => {
      send_error(wire, seq, &err.diag()).await?;
      return Ok(Control::Continue);
    }
  };
  let Some(stmt) = stmt_li.first() else {
    send_error(wire, seq, &Error::Protocol("empty statement").diag()).await?;
    return Ok(Control::Continue);
  };
  if let IrStmt::Call(call) = stmt {
    return serve_call(wire, session, seq, call, true, abort).await;
  }
  if let IrStmt::Show(show) = stmt {
    return serve_show(wire, session, seq, show, stmt_cursor).await;
  }
  if let IrStmt::Select(query) = stmt
    && is_cooperative_query(query)
  {
    if let Some(engine) = session.engine.as_ref() {
      engine.status().record_select();
    }
    let (col_name_li, row) = evaluate_query(session, &query.body, abort).await?;
    let column_li: Vec<_> = col_name_li
      .iter()
      .map(|name| text_column(name.as_bytes(), b"", b""))
      .collect();
    let batch = ResultBatch {
      column_li: &column_li,
      row_li: vec![row],
      binary: true,
      status_extra: 0,
      stmt_cursor,
    };
    send_rows(wire, seq, session, batch).await?;
    return Ok(Control::Continue);
  }
  match exec::run(session, stmt, &text, abort).await {
    Ok(outcome) => {
      let reply = Reply {
        binary: true,
        status_extra: 0,
      };
      send_outcome(wire, seq, session, outcome, reply, stmt_cursor).await?
    }
    Err(err) => send_error(wire, seq, &err.diag()).await?,
  }
  Ok(Control::Continue)
}

/// Evaluates one query body into column names and one row.
async fn evaluate_query<B: KvClient>(
  session: &MariaDbSession<B>,
  body: &SetExpr,
  abort: &AbortToken,
) -> Result<ResultSet> {
  let item_li: Vec<(Option<&Ident>, &IrExpr)> = match body {
    SetExpr::Select(core) => core
      .item_li
      .iter()
      .map(|item| (item.alias.as_ref(), &item.expr))
      .collect(),
    SetExpr::Values(value_li) => value_li.first().map_or_else(Vec::new, |row| {
      row.iter().map(|expr| (None, expr)).collect()
    }),
    SetExpr::SetOp { left, .. } => return Box::pin(evaluate_query(session, left, abort)).await,
  };
  let mut col_name_li = Vec::with_capacity(item_li.len());
  let mut row = Vec::with_capacity(item_li.len());
  for (alias, expr) in item_li {
    col_name_li.push(expr_column_name(alias, expr));
    row.push(
      eval_expr(expr, session, abort)
        .await?
        .map(String::into_bytes),
    );
  }
  Ok((col_name_li, row))
}

/// Derives the wire column name for one scalar `SELECT` projection item.
fn expr_column_name(alias: Option<&Ident>, expr: &IrExpr) -> String {
  if let Some(ident) = alias {
    return ident.as_str().to_owned();
  }
  match expr {
    IrExpr::SystemVar { scope, name } => match scope {
      Some(SetScope::Global) => format!("@@global.{}", name.as_str()),
      Some(SetScope::Session) => format!("@@session.{}", name.as_str()),
      Some(SetScope::Local) => format!("@@local.{}", name.as_str()),
      None => format!("@@{}", name.as_str()),
    },
    IrExpr::UserVar(name) => format!("@{}", name.as_str()),
    IrExpr::Column { name, .. } => name.as_str().to_owned(),
    IrExpr::FuncCall(call) => {
      let name = call.name.last().map_or("result", Ident::as_str);
      if call.arg_li.is_empty() {
        format!("{name}()")
      } else {
        name.to_owned()
      }
    }
    _ => String::from("result"),
  }
}

/// Evaluates one scalar expression.
async fn eval_expr<B: KvClient>(
  expr: &IrExpr,
  session: &MariaDbSession<B>,
  abort: &AbortToken,
) -> Result<Option<String>> {
  match expr {
    IrExpr::Null => Ok(None),
    IrExpr::Bool(value) => Ok(Some(if *value {
      String::from("1")
    } else {
      String::from("0")
    })),
    IrExpr::Int(value) => Ok(Some(value.to_string())),
    IrExpr::Uint(value) => Ok(Some(value.to_string())),
    IrExpr::Float(value) => Ok(Some(value.to_string())),
    IrExpr::Numeric(value) => Ok(Some(value.to_string())),
    IrExpr::Text(value) => Ok(Some(value.to_string())),
    IrExpr::Bytea(value) => Ok(Some(String::from_utf8_lossy(value).into_owned())),
    IrExpr::Column { name, .. } => Ok(store::var_text(&session.var, name.as_str())),
    IrExpr::SystemVar { scope, name } => {
      let key = system_var_key(*scope, name);
      Ok(store::var_text(&session.var, &key))
    }
    IrExpr::UserVar(name) => {
      let key = format!("@{}", name.as_str().to_ascii_lowercase());
      Ok(session.var.get(&key).map(store::value_text))
    }
    IrExpr::FuncCall(call) => {
      let name = call.name.last().map_or("", Ident::as_str);
      if name.eq_ignore_ascii_case("sleep") {
        return sleep_call(session, call.arg_li.first(), abort).await;
      }
      if name.eq_ignore_ascii_case("database") {
        return Ok(Some(session.database().to_owned()));
      }
      if name.eq_ignore_ascii_case("version") {
        return Ok(Some(SERVER_VERSION.to_owned()));
      }
      if name.eq_ignore_ascii_case("last_insert_id") {
        return Ok(Some(session.last_insert_id.to_string()));
      }
      if name.eq_ignore_ascii_case("user")
        || name.eq_ignore_ascii_case("current_user")
        || name.eq_ignore_ascii_case("session_user")
        || name.eq_ignore_ascii_case("system_user")
      {
        return Ok(Some(format!(
          "{}@{}",
          session.identity.role_name,
          session.peer_host.as_deref().unwrap_or("%")
        )));
      }
      if name.eq_ignore_ascii_case("current_role") {
        return Ok(None);
      }
      Ok(Some(String::from("0")))
    }
    _ => Ok(Some(String::from("0"))),
  }
}

/// Evaluates `SLEEP(n)` under the effective statement deadline.
async fn sleep_call<B: KvClient>(
  session: &MariaDbSession<B>,
  arg: Option<&IrExpr>,
  abort: &AbortToken,
) -> Result<Option<String>> {
  let sec_cnt = arg.map_or(0.0, seconds_of);
  let duration = Duration::from_secs_f64(sec_cnt.max(0.0));
  let budget = session.statement_budget(Instant::now());
  if let Some(remaining) = budget.remaining_dur(Instant::now())
    && remaining < duration
  {
    sleep_or_abort(remaining, abort).await?;
    return Err(Error::Timeout(TimeoutKind::Statement));
  }
  sleep_or_abort(duration, abort).await?;
  Ok(Some(String::from("0")))
}

/// Reads the seconds argument of `SLEEP`.
fn seconds_of(expr: &IrExpr) -> f64 {
  match expr {
    IrExpr::Int(value) => *value as f64,
    IrExpr::Uint(value) => *value as f64,
    IrExpr::Float(value) => *value,
    IrExpr::Numeric(value) => value.parse::<f64>().unwrap_or(0.0),
    _ => 0.0,
  }
}

/// Sleeps `duration`, aborting as soon as the driver token fires.
async fn sleep_or_abort(duration: Duration, abort: &AbortToken) -> Result<()> {
  if duration.is_zero() {
    return Ok(());
  }
  match select(abort.aborted(), sleep(duration)).await {
    Either::Left(()) => Err(Error::Canceled),
    Either::Right(()) => Ok(()),
  }
}

/// Diagnostic of an execute or reset frame naming an unknown statement.
fn unknown_stmt_diag() -> MariaDbDiag {
  MariaDbDiag::new(
    1243,
    "HY000",
    "Unknown prepared statement handler given to mysqld_stmt_execute",
  )
}
