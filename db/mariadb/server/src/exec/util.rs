//! Text-level helpers of the MariaDB execution path.
//!
//! The shared parser models the SQL grammar, but MariaDB table options and
//! prepared-statement substitution are wire-level facts. Keeping them here
//! avoids widening the dialect-neutral IR with server-only attributes. The
//! module also hosts the applier pump session of the inbound replication
//! driver: it connects to the master, applies decoded events and hands the
//! subscription lease back through the durable slot row.

use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{ColId, LeaseOwnerId, OwnedDatum};
use anydb_engine_spi::SessionIdentity;
use anydb_exec::datum_text;
use anydb_kv::KvClient;
use anydb_mariadb_proto::{EventBody, RowValue};
use anydb_mariadb_repl::{BinlogClient, Gtid};
use anydb_plan::Error as PlanError;
use anydb_sql_ir::ObjectName;
use anydb_store::SqlTxn;
use hio::{
  Either, select,
  sync::{AbortSource, AbortToken, Mutex},
  time::timeout,
};
use hipstr::{LocalHipByt, LocalHipStr};

use crate::{
  engine::{MariaDbEngine, SqlErr},
  error::{Error, Result},
  module::repl::{PumpEnd, SLOT_ID, SlaveConfig, slot_config, slot_txn_cfg, update_slot_row},
  server::{REPL_LEASE_TTL_MS, renew_replica_lease},
  session::MariaDbSession,
};

/// Keyword prefix of one table option list.
const ENGINE_KEYWORD: &str = "ENGINE";
/// Storage engine used when `CREATE TABLE` omits `ENGINE`.
pub(crate) const DEFAULT_ENGINE: &str = "InnoDB";

/// Byte offsets of every `?` placeholder outside comments and quoted spans.
///
/// Line comments (`-- ...`, `# ...`), block comments (`/* ... */`) and the
/// contents of string or identifier quotes never contribute a placeholder, so
/// preparation and execution agree on the bound parameter count.
#[must_use]
pub(crate) fn placeholder_pos_li(sql: &[u8]) -> Vec<usize> {
  let mut out = Vec::new();
  let mut idx = 0_usize;
  while idx < sql.len() {
    match sql[idx] {
      quote @ (b'\'' | b'"' | b'`') => idx = skip_quoted(sql, idx, quote),
      b'#' => idx = skip_line(sql, idx.saturating_add(1)),
      b'-'
        if sql.get(idx.saturating_add(1)) == Some(&b'-')
          && is_comment_boundary(sql.get(idx.saturating_add(2)).copied()) =>
      {
        idx = skip_line(sql, idx.saturating_add(2));
      }
      b'/' if sql.get(idx.saturating_add(1)) == Some(&b'*') => {
        idx = skip_block(sql, idx.saturating_add(2));
      }
      b'?' => {
        out.push(idx);
        idx += 1;
      }
      _ => idx += 1,
    }
  }
  out
}

/// Substitutes every `?` placeholder with its rendered SQL literal.
///
/// # Errors
///
/// Returns `1210` when the statement and the bound value count disagree.
pub(crate) fn substitute_param_li(sql: &str, literal_li: &[Vec<u8>]) -> Result<String> {
  let raw = sql.as_bytes();
  let pos_li = placeholder_pos_li(raw);
  if pos_li.len() != literal_li.len() {
    return Err(stmt_args_err());
  }
  let mut out = Vec::with_capacity(raw.len().saturating_add(32));
  let mut last = 0_usize;
  for (slot, pos) in pos_li.iter().enumerate() {
    out.extend_from_slice(&raw[last..*pos]);
    if let Some(literal) = literal_li.get(slot) {
      out.extend_from_slice(literal);
    }
    last = pos.saturating_add(1);
  }
  out.extend_from_slice(&raw[last..]);
  Ok(String::from_utf8_lossy(&out).into_owned())
}

/// Native `1210` failure of a malformed execute frame.
fn stmt_args_err() -> Error {
  Error::from(SqlErr::new(
    1210,
    "HY000",
    "Incorrect arguments to mysqld_stmt_execute",
  ))
}

/// Whether a byte can start the comment body of `--`.
fn is_comment_boundary(byte: Option<u8>) -> bool {
  byte.is_none_or(|byte| byte.is_ascii_whitespace())
}

/// Skips one quoted span and returns the offset just past its closing quote.
fn skip_quoted(sql: &[u8], start: usize, quote: u8) -> usize {
  let mut idx = start.saturating_add(1);
  while idx < sql.len() {
    let byte = sql[idx];
    if byte == b'\\' && quote != b'`' {
      idx = idx.saturating_add(2);
      continue;
    }
    if byte == quote {
      if sql.get(idx.saturating_add(1)) == Some(&quote) {
        idx = idx.saturating_add(2);
        continue;
      }
      return idx.saturating_add(1);
    }
    idx += 1;
  }
  idx
}

/// Skips one line comment and returns the offset of its terminating newline.
fn skip_line(sql: &[u8], start: usize) -> usize {
  let mut idx = start;
  while idx < sql.len() && sql[idx] != b'\n' {
    idx += 1;
  }
  idx
}

/// Skips one block comment and returns the offset just past `*/`.
fn skip_block(sql: &[u8], start: usize) -> usize {
  let mut idx = start;
  while idx < sql.len() {
    if sql[idx] == b'*' && sql.get(idx.saturating_add(1)) == Some(&b'/') {
      return idx.saturating_add(2);
    }
    idx += 1;
  }
  idx
}

/// Name of the column declared `AUTO_INCREMENT`, if any.
#[must_use]
pub(crate) fn auto_increment_column(sql: &str) -> Option<String> {
  let body = column_list(sql)?;
  for chunk in split_top_level(body) {
    let trimmed = chunk.trim_start();
    if starts_with_keyword(trimmed, "PRIMARY")
      || starts_with_keyword(trimmed, "UNIQUE")
      || starts_with_keyword(trimmed, "KEY")
      || starts_with_keyword(trimmed, "CONSTRAINT")
      || starts_with_keyword(trimmed, "INDEX")
      || starts_with_keyword(trimmed, "FOREIGN")
      || starts_with_keyword(trimmed, "CHECK")
      || starts_with_keyword(trimmed, "FULLTEXT")
      || starts_with_keyword(trimmed, "SPATIAL")
    {
      continue;
    }
    if contains_keyword(trimmed, "AUTO_INCREMENT") {
      return first_ident(trimmed);
    }
  }
  None
}

/// Storage engine declared by the trailing table option list.
#[must_use]
pub(crate) fn table_engine(sql: &str) -> String {
  let Some(close) = column_list_end(sql) else {
    return DEFAULT_ENGINE.to_owned();
  };
  let tail = &sql[close..];
  let Some(pos) = find_keyword(tail, ENGINE_KEYWORD) else {
    return DEFAULT_ENGINE.to_owned();
  };
  let after = tail[pos + ENGINE_KEYWORD.len()..].trim_start();
  let after = after.strip_prefix('=').unwrap_or(after).trim_start();
  first_ident(after).unwrap_or_else(|| DEFAULT_ENGINE.to_owned())
}

/// Substring between the first parenthesized table definition.
fn column_list(sql: &str) -> Option<&str> {
  let start = sql.find('(')?;
  let end = matching_close(sql, start)?;
  sql.get(start + 1..end)
}

/// Byte offset of the closing parenthesis of the table definition.
fn column_list_end(sql: &str) -> Option<usize> {
  let start = sql.find('(')?;
  matching_close(sql, start)
}

/// Finds the parenthesis balancing the one at `start`.
fn matching_close(sql: &str, start: usize) -> Option<usize> {
  let raw = sql.as_bytes();
  let mut depth = 0_i32;
  let mut quote: Option<u8> = None;
  let mut idx = start;
  while idx < raw.len() {
    let byte = raw[idx];
    match quote {
      Some(current) if byte == current => quote = None,
      Some(_) => {}
      None => match byte {
        b'\'' | b'"' | b'`' => quote = Some(byte),
        b'(' => depth += 1,
        b')' => {
          depth -= 1;
          if depth == 0 {
            return Some(idx);
          }
        }
        _ => {}
      },
    }
    idx += 1;
  }
  None
}

/// Splits one definition list on top-level commas.
fn split_top_level(text: &str) -> Vec<&str> {
  let raw = text.as_bytes();
  let mut out = Vec::new();
  let mut start = 0_usize;
  let mut depth = 0_i32;
  let mut quote: Option<u8> = None;
  let mut idx = 0_usize;
  while idx < raw.len() {
    let byte = raw[idx];
    match quote {
      Some(current) if byte == current => quote = None,
      Some(_) => {}
      None => match byte {
        b'\'' | b'"' | b'`' => quote = Some(byte),
        b'(' => depth += 1,
        b')' => depth -= 1,
        b',' if depth == 0 => {
          out.push(&text[start..idx]);
          start = idx + 1;
        }
        _ => {}
      },
    }
    idx += 1;
  }
  out.push(&text[start..]);
  out
}

/// First identifier token of one definition.
fn first_ident(text: &str) -> Option<String> {
  let trimmed = text.trim_start();
  let bytes = trimmed.as_bytes();
  if let Some(&quote) = bytes.first()
    && (quote == b'`' || quote == b'"')
  {
    let rest = &trimmed[1..];
    let end = rest.find(quote as char)?;
    return Some(rest.get(..end)?.to_owned());
  }
  let end = trimmed
    .find(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_' || ch == '$'))
    .unwrap_or(trimmed.len());
  let name = trimmed.get(..end)?;
  (!name.is_empty()).then(|| name.to_owned())
}

/// Whether `text` starts with `keyword` on a word boundary.
fn starts_with_keyword(text: &str, keyword: &str) -> bool {
  let head = text.get(..keyword.len());
  head.is_some_and(|head| head.eq_ignore_ascii_case(keyword))
    && text
      .as_bytes()
      .get(keyword.len())
      .is_none_or(|byte| !byte.is_ascii_alphanumeric() && *byte != b'_')
}

/// Whether `text` contains `keyword` as a standalone word.
fn contains_keyword(text: &str, keyword: &str) -> bool {
  find_keyword(text, keyword).is_some()
}

/// Byte offset of one standalone keyword.
fn find_keyword(text: &str, keyword: &str) -> Option<usize> {
  let upper = text.to_ascii_uppercase();
  let mut from = 0_usize;
  while let Some(rel) = upper.get(from..)?.find(keyword) {
    let pos = from + rel;
    let before_ok = pos == 0
      || !text
        .as_bytes()
        .get(pos - 1)
        .is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'_');
    let after = pos + keyword.len();
    let after_ok = text
      .as_bytes()
      .get(after)
      .is_none_or(|byte| !byte.is_ascii_alphanumeric() && *byte != b'_');
    if before_ok && after_ok {
      return Some(pos);
    }
    from = pos + keyword.len();
  }
  None
}

/// Converts one owned datum into its wire text, or `None` for SQL `NULL`.
#[must_use]
pub(crate) fn datum_raw(value: &OwnedDatum) -> Option<Vec<u8>> {
  match value {
    OwnedDatum::Null => None,
    OwnedDatum::Bool(flag) => Some(vec![if *flag { b'1' } else { b'0' }]),
    // MariaDB `BINARY` / `VARBINARY` / `BLOB` values travel on the wire as raw
    // bytes rather than PostgreSQL's `\x` hex encoding.
    OwnedDatum::Bytea(raw) => Some(raw.as_slice().to_vec()),
    other => Some(datum_text(other).into_bytes()),
  }
}

/// Maps one binder failure onto its native MariaDB diagnostic.
#[must_use]
pub(crate) fn plan_err(err: &PlanError) -> SqlErr {
  match err {
    PlanError::UndefinedTable { name } => {
      SqlErr::new(1146, "42S02", format!("Table '{name}' doesn't exist"))
    }
    PlanError::UndefinedColumn { name } => SqlErr::new(
      1054,
      "42S22",
      format!("Unknown column '{name}' in 'field list'"),
    ),
    PlanError::UndefinedDatabase { name } => {
      SqlErr::new(1049, "42000", format!("Unknown database '{name}'"))
    }
    PlanError::Unsupported(_) | PlanError::CrossDatabase { .. } => SqlErr::new(
      1235,
      "42000",
      "This version of MariaDB doesn't yet support requested feature",
    ),
    other => SqlErr::internal(format!("bind failed: {other}")),
  }
}

/// Builds the full projection of one decoded replica row image.
///
/// `map` gives the wire column order and `image` carries the columns present in
/// the event. A column absent from the bitmap becomes `NULL`; a width or type
/// mismatch is reported instead of being guessed.
pub(crate) fn replica_image(
  map: &anydb_mariadb_proto::TableMapEvent,
  image: &anydb_mariadb_proto::RowImage,
  present: &[u8],
) -> Result<Vec<Option<OwnedDatum>>> {
  let mut out = vec![None; map.column_count()];
  let mut value_iter = image.value_li.iter();
  for index in 0..map.column_count() {
    if !bit_get(present, index) {
      continue;
    }
    let value = value_iter.next().ok_or_else(|| {
      Error::from(SqlErr::internal(
        "replica row has fewer values than its bitmap",
      ))
    })?;
    out[index] = Some(replica_value(map.column_type_li[index], value)?);
  }
  if value_iter.next().is_some() {
    return Err(Error::from(SqlErr::internal(
      "replica row has more values than its bitmap",
    )));
  }
  Ok(out)
}

/// Requires every mapped column to be present in one row image.
pub(crate) fn replica_full_row(
  map: &anydb_mariadb_proto::TableMapEvent,
  image: &anydb_mariadb_proto::RowImage,
  present: &[u8],
) -> Result<Vec<OwnedDatum>> {
  replica_image(map, image, present)?
    .into_iter()
    .map(|value| {
      value.ok_or_else(|| {
        Error::from(SqlErr::new(
          1136,
          "21S01",
          "replica row omits a column that the local table requires",
        ))
      })
    })
    .collect()
}

fn bit_get(bitmap: &[u8], index: usize) -> bool {
  bitmap
    .get(index / 8)
    .is_some_and(|byte| byte & (1 << (index % 8)) != 0)
}

/// Converts one on-wire column value into its storage datum.
fn replica_value(type_code: u8, value: &anydb_mariadb_proto::RowValue) -> Result<OwnedDatum> {
  use anydb_mariadb_proto::{
    MYSQL_TYPE_BLOB, MYSQL_TYPE_DOUBLE, MYSQL_TYPE_FLOAT, MYSQL_TYPE_INT24, MYSQL_TYPE_LONG,
    MYSQL_TYPE_LONG_BLOB, MYSQL_TYPE_LONGLONG, MYSQL_TYPE_MEDIUM_BLOB, MYSQL_TYPE_SHORT,
    MYSQL_TYPE_STRING, MYSQL_TYPE_TINY, MYSQL_TYPE_TINY_BLOB, MYSQL_TYPE_VAR_STRING,
    MYSQL_TYPE_VARCHAR, MYSQL_TYPE_YEAR,
  };
  let RowValue::Bytes(raw) = value else {
    return Ok(OwnedDatum::Null);
  };
  let int = |width: usize| -> Result<i64> {
    let raw = raw
      .get(..width)
      .ok_or_else(|| Error::from(SqlErr::internal("truncated replica integer")))?;
    Ok(match width {
      1 => i64::from(raw[0] as i8),
      2 => i64::from(i16::from_le_bytes([raw[0], raw[1]])),
      3 => i64::from(i32::from_le_bytes([raw[0], raw[1], raw[2], 0]) << 8 >> 8),
      4 => i64::from(i32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]])),
      _ => i64::from_le_bytes([
        raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
      ]),
    })
  };
  Ok(match type_code {
    MYSQL_TYPE_TINY => OwnedDatum::Int1(int(1)? as i8),
    MYSQL_TYPE_SHORT | MYSQL_TYPE_YEAR => OwnedDatum::Int2(int(2)? as i16),
    MYSQL_TYPE_INT24 | MYSQL_TYPE_LONG => OwnedDatum::Int4(int(4)? as i32),
    MYSQL_TYPE_LONGLONG => OwnedDatum::Int8(int(8)?),
    MYSQL_TYPE_FLOAT => {
      let raw = raw
        .get(..4)
        .ok_or_else(|| Error::from(SqlErr::internal("truncated replica float")))?;
      OwnedDatum::Float4(f32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]))
    }
    MYSQL_TYPE_DOUBLE => {
      let raw = raw
        .get(..8)
        .ok_or_else(|| Error::from(SqlErr::internal("truncated replica double")))?;
      OwnedDatum::Float8(f64::from_le_bytes([
        raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
      ]))
    }
    MYSQL_TYPE_VARCHAR | MYSQL_TYPE_VAR_STRING | MYSQL_TYPE_STRING => {
      let skip = usize::from(raw.first().is_some_and(|byte| *byte < 0xfb));
      let text = raw
        .get(skip..)
        .ok_or_else(|| Error::from(SqlErr::internal("truncated replica string")))?;
      OwnedDatum::Text(LocalHipStr::from(
        String::from_utf8(text.to_vec())
          .map_err(|_| Error::from(SqlErr::internal("replica string is not UTF-8")))?,
      ))
    }
    MYSQL_TYPE_BLOB | MYSQL_TYPE_TINY_BLOB | MYSQL_TYPE_MEDIUM_BLOB | MYSQL_TYPE_LONG_BLOB => {
      OwnedDatum::Bytea(LocalHipByt::from(raw.clone()))
    }
    other => {
      return Err(Error::from(SqlErr::new(
        1235,
        "42000",
        format!("replica column type {other} is not supported"),
      )));
    }
  })
}

/// Applies one decoded binlog event through the shared statement and row paths.
///
/// `session.txn` must already be the replica-tagged transaction, so every write
/// reaches the CDC feed with `ReplicaTag` and cannot echo back upstream.
pub(crate) async fn apply_replica_event<B: KvClient>(
  session: &mut MariaDbSession<B>,
  engine: &MariaDbEngine<B>,
  event: &anydb_mariadb_proto::BinlogEvent,
  map: Option<&anydb_mariadb_proto::TableMapEvent>,
  abort: &hio_sync::AbortToken,
) -> Result<()> {
  use anydb_mariadb_proto::EventBody;
  match &event.body {
    EventBody::Query(query) => {
      let sql = query.sql.trim();
      let head = sql
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
      if matches!(
        head.as_str(),
        "" | "BEGIN" | "COMMIT" | "ROLLBACK" | "SAVEPOINT" | "RELEASE"
      ) {
        return Ok(());
      }
      let stmt_li = super::parse_statement(sql)?;
      let Some(stmt) = stmt_li.first() else {
        return Ok(());
      };
      super::run(session, stmt, sql, abort).await?;
      Ok(())
    }
    EventBody::Rows(rows) => {
      let map = map.ok_or_else(|| {
        Error::from(SqlErr::internal(
          "replica row event has no preceding table map",
        ))
      })?;
      let engine_dir = engine.directory_snapshot();
      // A login-time identity carries the reserved zero database id until a
      // statement binds it, so fall back to the subscribed database name.
      let db = engine_dir
        .database_by_id(session.identity.db_id)
        .or_else(|| engine_dir.database(session.identity.tenant_id, session.database()))
        .cloned()
        .ok_or_else(|| Error::from(SqlErr::internal("replica database is missing")))?;
      let table = ObjectName::simple(map.table_name.clone());
      let budget = session.statement_budget(Instant::now());
      let txn = session
        .txn
        .as_ref()
        .ok_or_else(|| Error::from(SqlErr::internal("replica transaction is missing")))?;
      let host = session.peer_host.as_deref().unwrap_or("%");
      let ctx = super::QueryCtx {
        engine,
        dir: &engine_dir,
        tenant_id: session.identity.tenant_id,
        db: &db,
        user: session.identity.role_name.as_str(),
        role_id: session.identity.role_id,
        host,
        is_admin: true,
        connection_id: session.connection_id,
        usage: &session.usage,
        var: &session.var,
        txn,
        budget,
        abort,
      };
      for change in &rows.change_li {
        let after = replica_full_row(map, &change.after, &rows.present_li)?;
        let before = match &change.before {
          Some(image) => {
            let present = rows.present2_li.as_deref().unwrap_or(&rows.present_li);
            Some(replica_full_row(map, image, present)?)
          }
          None => None,
        };
        super::dml::apply_replica_row(&ctx, &table, rows.kind, before.as_deref(), &after).await?;
      }
      Ok(())
    }
    _ => Ok(()),
  }
}

/// Lease renewal interval of one active replication pump.
///
/// Derived from the subscription lease TTL, so a pump waiting on a quiet
/// master still renews well before its lease lapses. This is the only timer a
/// pump runs, and it exists solely while the pump holds the lease.
const REPL_RENEW_PERIOD: Duration = Duration::from_millis(REPL_LEASE_TTL_MS / 3);

/// Connects to the master and applies events until the slot stops or fails.
///
/// The pump wakes only on master events and on its lease renewal boundary;
/// there is no fixed-rate polling loop. A renewal boundary re-reads the
/// durable run flag, so `STOP SLAVE` takes effect without any shared handle.
pub(crate) async fn pump_session<B: KvClient>(
  engine: &Rc<MariaDbEngine<B>>,
  identity: SessionIdentity,
  config: &SlaveConfig,
  owner: LeaseOwnerId,
  abort: &AbortSource,
  token: &AbortToken,
) -> PumpEnd {
  let tenant_id = identity.tenant_id.get();
  let db_id = identity.db_id.get();
  let mut end = PumpEnd {
    read_pos: u64::from(config.log_pos),
    gtid: config.gtid,
    failure: None,
    lease_lost: false,
  };
  let mut client = match timeout(
    REPL_RENEW_PERIOD,
    BinlogClient::connect(&config.repl_cfg(SLOT_ID as u32)),
  )
  .await
  {
    Ok(Ok(client)) => client,
    Ok(Err(err)) => {
      end.failure = Some(format!("binlog client: {err}"));
      return end;
    }
    Err(_) => {
      // The master never finished its greeting within one renewal window: a
      // `STOP SLAVE` while connecting exits cleanly, a still-running slot
      // reports the stall so the next `START SLAVE` retries it.
      match slot_config(engine, tenant_id, db_id).await {
        Ok(Some(config)) if config.run => {
          end.failure = Some(String::from("binlog connect timeout"));
        }
        _ => end.lease_lost = true,
      }
      return end;
    }
  };
  let mut session = MariaDbSession::with_backend(identity, 0, None);
  session.engine = Some(Rc::clone(engine));
  session.in_txn = true;
  let mut txn: Option<Rc<Mutex<SqlTxn<B>>>> = None;
  // GTID announced by the currently open transaction; it joins the committed
  // watermark only after that transaction's Xid commits.
  let mut pending_gtid: Option<Gtid> = None;
  loop {
    if token.is_aborted() {
      break;
    }
    if !renew_replica_lease(engine, tenant_id, db_id, owner, false)
      .await
      .unwrap_or(false)
    {
      end.lease_lost = true;
      break;
    }
    let event = match select(
      abort.aborted(),
      timeout(REPL_RENEW_PERIOD, client.next_event()),
    )
    .await
    {
      Either::Left(()) => break,
      Either::Right(Err(_)) => {
        // Renewal boundary: the durable run flag decides continue versus stop.
        match slot_config(engine, tenant_id, db_id).await {
          Ok(Some(config)) if config.run => {}
          _ => break,
        }
        if !renew_replica_lease(engine, tenant_id, db_id, owner, true)
          .await
          .unwrap_or(false)
        {
          end.lease_lost = true;
          break;
        }
        continue;
      }
      Either::Right(Ok(Err(err))) => {
        end.failure = Some(format!("binlog read: {err}"));
        break;
      }
      Either::Right(Ok(Ok(event))) => event,
    };
    let log_pos = u64::from(event.header.log_pos);
    match &event.body {
      EventBody::Gtid(gtid_event) => {
        pending_gtid = Some(Gtid {
          domain: gtid_event.domain_id,
          server_id: event.header.server_id,
          seq: gtid_event.seq_no,
        });
        match begin_replica_txn(engine).await {
          Ok(open) => {
            session.txn = Some(Rc::clone(&open));
            txn = Some(open);
          }
          Err(err) => {
            end.failure = Some(err.to_string());
            break;
          }
        }
      }
      EventBody::Query(_) | EventBody::Rows(_) => {
        if txn.is_none() {
          match begin_replica_txn(engine).await {
            Ok(open) => {
              session.txn = Some(Rc::clone(&open));
              txn = Some(open);
            }
            Err(err) => {
              end.failure = Some(err.to_string());
              break;
            }
          }
        }
        let map = client.decoder().table_map().cloned();
        if let Err(err) =
          apply_replica_event(&mut session, engine, &event, map.as_ref(), token).await
        {
          end.failure = Some(err.to_string());
          break;
        }
        txn = session.txn.clone();
      }
      EventBody::Xid(_) => {
        if let Some(open) = txn.take()
          && let Err(err) = open.lock().await.commit().await
        {
          end.failure = Some(format!("replica commit: {err}"));
          break;
        }
        session.txn = None;
        // The commit is durable, so only now may the watermark advance; a
        // later rollback can then never leave the persisted position past an
        // uncommitted transaction.
        end.read_pos = log_pos;
        if let Some(gtid) = pending_gtid.take() {
          end.gtid = Some(gtid);
        }
        let persisted = update_slot_row(engine, tenant_id, db_id, |row| {
          row.log_pos = u32::try_from(log_pos).unwrap_or(u32::MAX);
          row.gtid = end.gtid;
        })
        .await;
        match persisted {
          Ok(Some(row)) if !row.run => break,
          Ok(_) => {}
          Err(err) => {
            end.failure = Some(format!("slot persist: {err}"));
            break;
          }
        }
      }
      EventBody::Rotate(rotate) => {
        let next_file = rotate.new_log_name.clone();
        let next_pos = u32::try_from(rotate.position).unwrap_or(u32::MAX);
        // A rotate event carries the offset of the first event in the new
        // file. Persisting only the new name would resume at the old file's
        // offset on the next start, so move both halves of the coordinate.
        end.read_pos = u64::from(next_pos);
        let persisted = update_slot_row(engine, tenant_id, db_id, |row| {
          row.log_file = next_file;
          row.log_pos = next_pos;
        })
        .await;
        match persisted {
          Ok(Some(row)) if !row.run => break,
          Ok(_) => {}
          Err(err) => {
            end.failure = Some(format!("slot persist: {err}"));
            break;
          }
        }
      }
      _ => {}
    }
  }
  if let Some(open) = txn.take() {
    let _ = open.lock().await.rollback().await;
    session.txn = None;
  }
  end
}

async fn begin_replica_txn<B: KvClient>(engine: &MariaDbEngine<B>) -> Result<Rc<Mutex<SqlTxn<B>>>> {
  let source = u64::from(anydb_mariadb_repl::source_tag().get());
  let cfg = slot_txn_cfg().with_txn_source(source);
  let txn = SqlTxn::begin(engine.backend().clone(), cfg)
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("replica transaction: {err}"))))?;
  Ok(Rc::new(Mutex::new(txn)))
}

pub(crate) fn pk_value_li(
  full: &[ColId],
  pk: &[ColId],
  row: &[OwnedDatum],
) -> Result<Vec<OwnedDatum>> {
  pk.iter()
    .map(|col| {
      let index = full
        .iter()
        .position(|item| item == col)
        .ok_or_else(|| Error::from(SqlErr::internal("primary key column is not projected")))?;
      row
        .get(index)
        .cloned()
        .ok_or_else(|| Error::from(SqlErr::internal("primary key value is missing")))
    })
    .collect()
}
