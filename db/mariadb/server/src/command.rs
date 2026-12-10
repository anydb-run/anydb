//! MariaDB command dispatch: text queries, prepared statements and the
//! session surface built on the shared parser.

use core::{str::from_utf8, time::Duration};
use std::time::Instant;

use anydb_base::{SchemaId, TimeoutKind};
use anydb_kv::KvClient;
use anydb_mariadb_err::MariaDbDiag;
use anydb_mariadb_parser::parse_native;
use anydb_mariadb_proto::{
  BinaryValue, COM_STMT_EXECUTE, ColumnDefinition41, Command, Error as ProtoError,
  SERVER_STATUS_AUTOCOMMIT, SERVER_STATUS_IN_TRANS, SERVER_VERSION, StmtExecute, encode_binary_row,
  encode_text_row, text_column,
};
use anydb_sql_ir::{FromItem, IrExpr, IrStmt, SelectCore, SetExpr, ShowStmt};
use exec::show::run;
use hio::{Either, select, sync::AbortToken, time::sleep};

use crate::{
  engine::SqlErr,
  error::{Error, Result},
  exec::{self, Outcome, placeholder_pos_li, substitute_param_li},
  session::{MariaDbSession, Prepared},
  wire::{
    MariaDbWire, column_count_payload, eof_payload, err_payload, ok_payload, ok_payload_result,
    result_terminator,
  },
};

/// One result row, with `None` marking SQL NULL.
type Row = Vec<Option<Vec<u8>>>;
/// Column metadata paired with one result row.
type ResultSet = (Vec<ColumnDefinition41<'static>>, Row);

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
    Command::StmtReset(id) => {
      if session.prepared(id).is_none() {
        send_error(wire, seq, &unknown_stmt_diag()).await?;
      } else {
        session.reset_prepared(id);
        send_ok(wire, seq, session).await?;
      }
      Ok(Control::Continue)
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
  if let Some(name) = parse_use(text) {
    match exec::use_database(session, &name).await {
      Ok(()) => send_ok(wire, seq, session).await?,
      Err(err) => send_error(wire, seq, &err.diag()).await?,
    }
    return Ok(Control::Continue);
  }
  let stmt_li = match parse_native(text) {
    Ok(stmt_li) => stmt_li,
    Err(err) => {
      send_error(wire, seq, &Error::Parse(err).diag()).await?;
      return Ok(Control::Continue);
    }
  };
  let Some(stmt) = stmt_li.first() else {
    if let Err(err) = session.apply_set(text) {
      send_error(wire, seq, &err.diag()).await?;
      return Ok(Control::Continue);
    }
    send_ok(wire, seq, session).await?;
    return Ok(Control::Continue);
  };
  if let IrStmt::Show(show) = stmt {
    return serve_show(wire, session, seq, show).await;
  }
  if let IrStmt::Select(query) = stmt
    && (is_sleep_query(text) || is_session_function_query(text))
  {
    let (column_li, row) = evaluate_query(session, &query.body, abort).await?;
    send_result_set(wire, seq, &column_li, &[row], false, session).await?;
    return Ok(Control::Continue);
  }
  match exec::run(session, stmt, text, abort).await {
    Ok(outcome) => send_outcome(wire, seq, session, &outcome, false).await?,
    Err(err) => send_error(wire, seq, &err.diag()).await?,
  }
  Ok(Control::Continue)
}

/// Number of result columns a `SELECT` body advertises at prepare time.
fn result_column_cnt<B: KvClient>(session: &MariaDbSession<B>, body: &SetExpr) -> usize {
  match body {
    SetExpr::Select(core) => core
      .item_li
      .iter()
      .map(|item| match item.expr {
        IrExpr::Star | IrExpr::QualifiedStar { .. } => star_column_cnt(session, core),
        _ => 1,
      })
      .sum(),
    SetExpr::Values(row_li) => row_li.first().map_or(0, Vec::len),
    SetExpr::SetOp { left, .. } => result_column_cnt(session, left),
  }
}

/// Number of columns a `*` expansion of the first target table produces.
fn star_column_cnt<B: KvClient>(session: &MariaDbSession<B>, core: &SelectCore) -> usize {
  let Some(FromItem::Table { name, .. }) = core.from_li.first() else {
    return 1;
  };
  let Some(engine) = session.engine.as_ref() else {
    return 1;
  };
  let Some(db) = engine.database(session.identity.tenant_id, session.database()) else {
    return 1;
  };
  let dir = engine.directory_snapshot();
  let table_name = name.part_li.last().map_or("", |ident| ident.as_str());
  dir
    .table(SchemaId::new(db.db_id.get()), table_name)
    .map_or(1, |table| table.active_col_li().count())
}

/// Whether the statement calls the cooperative `SLEEP` function.
fn is_sleep_query(text: &str) -> bool {
  text.to_ascii_lowercase().contains("sleep(")
}

/// Whether the statement evaluates only session-level scalar functions.
fn is_session_function_query(text: &str) -> bool {
  let lowered = text.to_ascii_lowercase();
  !lowered.contains(" from ")
    && (lowered.contains("database()")
      || lowered.contains("version()")
      || lowered.contains("last_insert_id()")
      || lowered.contains("@@"))
}

/// Parses one `USE <database>` statement.
fn parse_use(text: &str) -> Option<String> {
  let trimmed = text.trim().trim_end_matches(';').trim();
  let rest = trimmed.get(..3)?;
  if !rest.eq_ignore_ascii_case("USE") {
    return None;
  }
  let name = trimmed.get(3..)?.trim_start();
  if !trimmed
    .as_bytes()
    .get(3)
    .is_some_and(u8::is_ascii_whitespace)
  {
    return None;
  }
  let name = name.trim_matches(|ch| ch == '`' || ch == '"' || ch == '\'');
  (!name.is_empty()).then(|| name.to_owned())
}

/// Sends one execution outcome over the wire.
async fn send_outcome<B: KvClient>(
  wire: &mut MariaDbWire,
  seq: u8,
  session: &mut MariaDbSession<B>,
  outcome: &Outcome,
  binary: bool,
) -> Result<()> {
  // The OK packet reports the identifier generated by this statement, which
  // stays zero for a statement that inserted no generated row. The session
  // value retained for `LAST_INSERT_ID()` only advances on a generated insert.
  let wire_insert_id = outcome.last_insert_id;
  if wire_insert_id != 0 {
    session.last_insert_id = wire_insert_id;
  }
  session.affected_row_cnt = outcome.affected_row_cnt;
  if outcome.has_row_set {
    let column_li = outcome
      .col_name_li
      .iter()
      .map(|name| text_column(name.as_bytes(), b"", b""))
      .collect::<Vec<_>>();
    send_result_set(wire, seq, &column_li, &outcome.row_li, binary, session).await
  } else {
    wire
      .write_packet(
        &ok_payload_result(status(session), outcome.affected_row_cnt, wire_insert_id),
        seq.wrapping_add(1),
      )
      .await
  }
}

/// Serves one `SHOW` statement.
async fn serve_show<B: KvClient>(
  wire: &mut MariaDbWire,
  session: &mut MariaDbSession<B>,
  seq: u8,
  show: &ShowStmt,
) -> Result<Control> {
  match run(session, show) {
    Ok(outcome) => send_outcome(wire, seq, session, &outcome, false).await?,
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
  let stmt_li = match parse_native(text) {
    Ok(stmt_li) => stmt_li,
    Err(err) => {
      send_error(wire, seq, &Error::Parse(err).diag()).await?;
      return Ok(Control::Continue);
    }
  };
  let column_cnt = match stmt_li.first() {
    Some(IrStmt::Select(query)) => result_column_cnt(session, &query.body),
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
  let stmt_li = match parse_native(&text) {
    Ok(stmt_li) => stmt_li,
    Err(err) => {
      send_error(wire, seq, &Error::Parse(err).diag()).await?;
      return Ok(Control::Continue);
    }
  };
  let Some(stmt) = stmt_li.first() else {
    if let Err(err) = session.apply_set(&text) {
      send_error(wire, seq, &err.diag()).await?;
      return Ok(Control::Continue);
    }
    send_ok(wire, seq, session).await?;
    return Ok(Control::Continue);
  };
  if let IrStmt::Show(show) = stmt {
    return serve_show(wire, session, seq, show).await;
  }
  if let IrStmt::Select(query) = stmt
    && (is_sleep_query(&text) || is_session_function_query(&text))
  {
    let (column_li, row) = evaluate_query(session, &query.body, abort).await?;
    send_result_set(wire, seq, &column_li, &[row], true, session).await?;
    return Ok(Control::Continue);
  }
  match exec::run(session, stmt, &text, abort).await {
    Ok(outcome) => send_outcome(wire, seq, session, &outcome, true).await?,
    Err(err) => send_error(wire, seq, &err.diag()).await?,
  }
  Ok(Control::Continue)
}

/// Renders one binary parameter as the SQL literal it substitutes.
///
/// Numeric parameters stay unquoted so a bound primary key, `WHERE` comparison
/// or `LIMIT` keeps its numeric type; strings, bytes and temporal values are
/// quoted, and `NULL` renders as the SQL keyword.
fn param_literal(value: &BinaryValue<'_>) -> Result<Vec<u8>> {
  match value {
    BinaryValue::Null => Ok(b"NULL".to_vec()),
    BinaryValue::Int(int) => Ok(int.to_string().into_bytes()),
    BinaryValue::Uint(int) => Ok(int.to_string().into_bytes()),
    BinaryValue::Float(float) => Ok(finite_literal(f64::from(*float))?.into_bytes()),
    BinaryValue::Double(float) => Ok(finite_literal(*float)?.into_bytes()),
    BinaryValue::Raw(raw) => Ok(quoted_literal(raw)),
    BinaryValue::Date(date) => {
      Ok(format!("'{:04}-{:02}-{:02}'", date.year, date.month, date.day).into_bytes())
    }
    BinaryValue::DateTime(temporal) => {
      let mut out = format!(
        "'{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
        temporal.year,
        temporal.month,
        temporal.day,
        temporal.hour,
        temporal.minute,
        temporal.second
      );
      append_micro(&mut out, temporal.micro);
      out.push('\'');
      Ok(out.into_bytes())
    }
    BinaryValue::Time(time) => {
      let hour_cnt = u64::from(time.day)
        .saturating_mul(24)
        .saturating_add(u64::from(time.hour));
      let sign = if time.negative { "-" } else { "" };
      let mut out = format!("'{sign}{hour_cnt:02}:{:02}:{:02}", time.minute, time.second);
      append_micro(&mut out, time.micro);
      out.push('\'');
      Ok(out.into_bytes())
    }
  }
}

/// Renders one finite floating-point value as an unquoted SQL literal.
fn finite_literal(value: f64) -> Result<String> {
  if value.is_finite() {
    Ok(value.to_string())
  } else {
    Err(Error::from(SqlErr::new(
      1210,
      "HY000",
      "Incorrect arguments to mysqld_stmt_execute",
    )))
  }
}

/// Appends an optional six-digit fractional part.
fn append_micro(out: &mut String, micro: u32) {
  if micro != 0 {
    out.push_str(&format!(".{micro:06}"));
  }
}

/// Quotes one string or byte parameter with MariaDB escape rules.
fn quoted_literal(raw: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(raw.len().saturating_add(2));
  out.push(b'\'');
  for byte in raw {
    if *byte == b'\'' || *byte == b'\\' {
      out.push(b'\\');
    }
    out.push(*byte);
  }
  out.push(b'\'');
  out
}

/// Evaluates one query body into a column set and one row.
async fn evaluate_query<B: KvClient>(
  session: &MariaDbSession<B>,
  body: &SetExpr,
  abort: &AbortToken,
) -> Result<ResultSet> {
  let item_li: Vec<&IrExpr> = match body {
    SetExpr::Select(core) => core.item_li.iter().map(|item| &item.expr).collect(),
    SetExpr::Values(value_li) => value_li
      .first()
      .map_or_else(Vec::new, |row| row.iter().collect()),
    SetExpr::SetOp { left, .. } => return Box::pin(evaluate_query(session, left, abort)).await,
  };
  let mut column_li = Vec::with_capacity(item_li.len());
  let mut row = Vec::with_capacity(item_li.len());
  for expr in item_li {
    column_li.push(text_column(b"result", b"", b""));
    row.push(
      eval_expr(expr, session, abort)
        .await?
        .map(String::into_bytes),
    );
  }
  Ok((column_li, row))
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
    IrExpr::Column { qualifier_li, name } => {
      // `@@GLOBAL.VERSION` arrives as qualifier `@@GLOBAL` plus name
      // `VERSION`; joining them lets `SessionVar::text` strip the sigil and
      // the scope prefix case-insensitively.
      let key = qualifier_li.last().map_or_else(
        || name.as_str().to_owned(),
        |qualifier| format!("{}.{}", qualifier.as_str(), name.as_str()),
      );
      Ok(session.var.text(&key))
    }
    IrExpr::FuncCall(call) => {
      let name = call.name.last().map_or("", |ident| ident.as_str());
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

/// Sends one OK packet.
async fn send_ok<B: KvClient>(
  wire: &mut MariaDbWire,
  seq: u8,
  session: &MariaDbSession<B>,
) -> Result<()> {
  wire
    .write_packet(&ok_payload(status(session)), seq.wrapping_add(1))
    .await
}

/// Sends one ERR packet.
async fn send_error(wire: &mut MariaDbWire, seq: u8, diag: &MariaDbDiag) -> Result<()> {
  wire
    .write_packet(&err_payload(diag), seq.wrapping_add(1))
    .await
}

/// Sends the prepare response, parameter definitions and column definitions.
async fn send_prepare_ok<B: KvClient>(
  wire: &mut MariaDbWire,
  session: &MariaDbSession<B>,
  seq: u8,
  stmt_id: u32,
  param_cnt: u16,
  column_cnt: usize,
) -> Result<()> {
  let mut next = seq.wrapping_add(1);
  let mut body = Vec::with_capacity(12);
  body.push(0);
  body.extend_from_slice(&stmt_id.to_le_bytes());
  body.extend_from_slice(&u16::try_from(column_cnt).unwrap_or(u16::MAX).to_le_bytes());
  body.extend_from_slice(&param_cnt.to_le_bytes());
  body.push(0);
  body.extend_from_slice(&[0_u8; 2]);
  wire.write_packet(&body, next).await?;
  next = next.wrapping_add(1);
  let param_column = text_column(b"?", b"", b"");
  for _ in 0..param_cnt {
    let mut body = Vec::new();
    param_column.encode(&mut body)?;
    wire.write_packet(&body, next).await?;
    next = next.wrapping_add(1);
  }
  if param_cnt > 0 {
    wire
      .write_packet(&eof_payload(status(session)), next)
      .await?;
    next = next.wrapping_add(1);
  }
  let result_column = text_column(b"result", b"", b"");
  for _ in 0..column_cnt {
    let mut body = Vec::new();
    result_column.encode(&mut body)?;
    wire.write_packet(&body, next).await?;
    next = next.wrapping_add(1);
  }
  if column_cnt > 0 {
    wire
      .write_packet(&eof_payload(status(session)), next)
      .await?;
  }
  Ok(())
}

/// Sends one complete result set.
async fn send_result_set<B: KvClient>(
  wire: &mut MariaDbWire,
  seq: u8,
  column_li: &[ColumnDefinition41<'_>],
  row_li: &[Row],
  binary: bool,
  session: &MariaDbSession<B>,
) -> Result<()> {
  let mut next = seq.wrapping_add(1);
  wire
    .write_packet(&column_count_payload(column_li.len()), next)
    .await?;
  next = next.wrapping_add(1);
  for column in column_li {
    let mut body = Vec::new();
    column.encode(&mut body)?;
    wire.write_packet(&body, next).await?;
    next = next.wrapping_add(1);
  }
  let status = status(session);
  let terminator = result_terminator(status, session.client_deprecate_eof);
  wire.write_packet(&terminator, next).await?;
  next = next.wrapping_add(1);
  for row in row_li {
    let mut body = Vec::new();
    if binary {
      let value_li = row
        .iter()
        .map(|value| value.as_deref().map_or(BinaryValue::Null, BinaryValue::Raw))
        .collect::<Vec<_>>();
      encode_binary_row(column_li, &value_li, &mut body)?;
    } else {
      let value_li = row.iter().map(Option::as_deref).collect::<Vec<_>>();
      encode_text_row(&value_li, &mut body);
    }
    wire.write_packet(&body, next).await?;
    next = next.wrapping_add(1);
  }
  wire
    .write_packet(
      &result_terminator(status, session.client_deprecate_eof),
      next,
    )
    .await
}

/// Server status bits of this session.
fn status<B: KvClient>(session: &MariaDbSession<B>) -> u16 {
  let mut status = if session.var.autocommit {
    SERVER_STATUS_AUTOCOMMIT
  } else {
    0
  };
  if session.in_txn {
    status |= SERVER_STATUS_IN_TRANS;
  }
  status
}
