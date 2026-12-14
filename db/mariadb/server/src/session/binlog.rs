//! Outbound binlog session surface: replica registration and dump start.
//!
//! Replicas announce themselves with `COM_REGISTER_SLAVE`, which persists one
//! `SYS_REPL_SLOT` row so every compute node lists the same subscriber. A
//! `COM_BINLOG_DUMP` then starts at a position projected from either the
//! requested `(file, position)` pair or `@slave_connect_state`.

use anydb_base::TimeoutBudget;
use anydb_catalog::repl_slot_key;
use anydb_kv::KvClient;
use anydb_mariadb_proto::{BinlogDump, BinlogEvent, EVENT_HEADER_LEN, EventBody, RegisterSlave};
use anydb_mariadb_repl::{
  BinlogPosition, FILE_HEAD_POS, encode_event_li, encode_head, event_type_name, file_name,
  head_event_li, parse_file_no,
};
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg};

use crate::{
  engine::SqlErr,
  error::{Error, Result},
  session::{MariaDbSession, store},
  wire::MariaDbWire,
};

/// Magic prefix of one persisted replica registration row.
const REG_SLOT_MAGIC: &[u8; 4] = b"RSL1";

/// Stable replication domain of the MariaDB engine keyspace.
pub const GTID_DOMAIN_ID: u32 = 0;
/// Storage engine reported by `@@GLOBAL.binlog_storage_engine`.
pub const BINLOG_STORAGE_ENGINE: &str = "InnoDB";
/// Checksum algorithm reported by `@@GLOBAL.binlog_checksum`.
pub const BINLOG_CHECKSUM: &str = "CRC32";

/// Seeds the binlog globals that every session renders.
pub(super) fn seed_globals<B: KvClient>(session: &mut MariaDbSession<B>) {
  let server_id = server_id_of(session);
  session.var.set_global("server_id", i64::from(server_id));
  session
    .var
    .set_global("binlog_storage_engine", BINLOG_STORAGE_ENGINE);
  session.var.set_global("binlog_checksum", BINLOG_CHECKSUM);
  session
    .var
    .set_global("gtid_domain_id", i64::from(GTID_DOMAIN_ID));
}

/// Stable `server_id` of this listener, derived from the cluster node id.
#[must_use]
pub fn server_id_of<B: KvClient>(session: &MariaDbSession<B>) -> u32 {
  (session.usage.node_id as u32).max(1)
}

/// Current commit timestamp of the storage layer.
///
/// # Errors
///
/// Forwards the timestamp-oracle failure.
pub(crate) async fn current_tso<B: KvClient>(session: &MariaDbSession<B>) -> Result<u64> {
  let engine = session.engine()?;
  engine
    .backend()
    .tso()
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("timestamp oracle failed: {err}"))))
}

/// Encodes one persisted replica registration row.
fn encode_registration(slave: &RegisterSlave<'_>, commit_ts: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(32 + slave.hostname.len() + slave.user.len());
  out.extend_from_slice(REG_SLOT_MAGIC);
  out.extend_from_slice(&slave.server_id.to_be_bytes());
  out.extend_from_slice(&slave.port.to_be_bytes());
  out.extend_from_slice(&commit_ts.to_be_bytes());
  out.extend_from_slice(&(slave.hostname.len() as u16).to_be_bytes());
  out.extend_from_slice(slave.hostname.as_bytes());
  out.extend_from_slice(&(slave.user.len() as u16).to_be_bytes());
  out.extend_from_slice(slave.user.as_bytes());
  out
}

/// Persists `COM_REGISTER_SLAVE` under the subscriber `server_id`.
///
/// # Errors
///
/// Returns the storage failure of the registration commit.
pub(crate) async fn register<B: KvClient>(
  session: &MariaDbSession<B>,
  slave: &RegisterSlave<'_>,
) -> Result<()> {
  let engine = session.engine()?;
  let commit_ts = current_tso(session).await?;
  let key = repl_slot_key(
    session.identity.tenant_id.get(),
    session.identity.db_id.get(),
    u64::from(slave.server_id),
  );
  let row = encode_registration(slave, commit_ts);
  let cfg = SqlTxnCfg::new()
    .with_isolation(IsolationLevel::RepeatableRead)
    .with_budget(TimeoutBudget::empty());
  let mut txn = SqlTxn::begin(engine.backend().clone(), cfg)
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("replica slot transaction: {err}"))))?;
  txn
    .put(&key, &row)
    .map_err(|err| Error::from(SqlErr::internal(format!("replica slot write: {err}"))))?;
  txn
    .commit()
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("replica slot commit: {err}"))))?;
  Ok(())
}

/// Parses the highest sequence number of one MariaDB GTID position list.
#[must_use]
pub fn connect_state_seq(raw: &str) -> Option<u64> {
  let mut max = None;
  for item in raw.split(',') {
    let mut part_li = item.trim().split('-');
    let _domain = part_li.next()?;
    let _server = part_li.next()?;
    let seq = part_li.next()?.parse::<u64>().ok()?;
    if part_li.next().is_some() {
      return None;
    }
    max = Some(max.map_or(seq, |current: u64| current.max(seq)));
  }
  max
}

/// Commit timestamp requested by one dump command.
fn dump_start<B: KvClient>(session: &MariaDbSession<B>, dump: &BinlogDump<'_>, now: u64) -> u64 {
  if let Some(file_no) = parse_file_no(dump.log_name) {
    return BinlogPosition {
      file_no,
      pos: dump.pos,
    }
    .commit_ts();
  }
  let state = store::var_str(&session.var, "@slave_connect_state");
  connect_state_seq(state)
    .filter(|seq| *seq > 0)
    .unwrap_or(now)
}

/// Streams the head events of the synthetic binlog file selected by `dump`.
///
/// # Errors
///
/// Returns a transport failure or an event encoding failure.
pub(crate) async fn dump<B: KvClient>(
  wire: &mut MariaDbWire,
  session: &mut MariaDbSession<B>,
  seq: u8,
  dump: &BinlogDump<'_>,
) -> Result<()> {
  if !dump.log_name.is_empty() && parse_file_no(dump.log_name).is_none() {
    return Err(Error::Protocol("unknown binlog file name"));
  }
  let now = current_tso(session).await?;
  let start = dump_start(session, dump, now);
  let point = BinlogPosition::from_commit_ts(start);
  let event_li = encode_head(server_id_of(session), GTID_DOMAIN_ID, start, point.file_no)
    .map_err(|err| Error::from(SqlErr::internal(format!("binlog encode failed: {err}"))))?;
  let mut seq = seq;
  for event in event_li {
    wire.write_packet(&event, seq).await?;
    seq = seq.wrapping_add(1);
  }
  Ok(())
}

/// One rendered binlog `SHOW` result.
pub(crate) struct BinlogTable {
  /// Result column names.
  pub col_li: Vec<String>,
  /// Result rows; `None` is SQL `NULL`.
  pub row_li: Vec<Vec<Option<String>>>,
}

impl BinlogTable {
  /// Builds an empty table with the supplied column names.
  fn new(col_li: &[&str]) -> Self {
    Self {
      col_li: col_li.iter().map(|name| (*name).to_owned()).collect(),
      row_li: Vec::new(),
    }
  }

  /// Appends one row.
  fn push(&mut self, row: Vec<Option<String>>) {
    self.row_li.push(row);
  }
}

/// Renders `SHOW MASTER STATUS` from the current timestamp-oracle position.
pub(crate) async fn show_master_status<B: KvClient>(
  session: &MariaDbSession<B>,
) -> Result<BinlogTable> {
  let tso = current_tso(session).await?;
  let point = BinlogPosition::from_commit_ts(tso);
  let mut table = BinlogTable::new(&["File", "Position", "Binlog_Do_DB", "Binlog_Ignore_DB"]);
  table.push(vec![
    Some(file_name(point.file_no)),
    Some(point.pos.to_string()),
    Some(String::new()),
    Some(String::new()),
  ]);
  Ok(table)
}

/// Renders `SHOW BINARY LOGS` from the same projected position.
pub(crate) async fn show_binary_logs<B: KvClient>(
  session: &MariaDbSession<B>,
) -> Result<BinlogTable> {
  let tso = current_tso(session).await?;
  let point = BinlogPosition::from_commit_ts(tso);
  let mut table = BinlogTable::new(&["Log_name", "File_size"]);
  let size = u64::from(point.pos).saturating_add(EVENT_HEADER_LEN as u64);
  table.push(vec![Some(file_name(point.file_no)), Some(size.to_string())]);
  Ok(table)
}

/// Renders `SHOW BINLOG EVENTS` by encoding then decoding the head events.
pub(crate) async fn show_binlog_events<B: KvClient>(
  session: &MariaDbSession<B>,
  log_name: Option<&str>,
  from_pos: Option<u64>,
  limit: Option<u64>,
) -> Result<BinlogTable> {
  let tso = current_tso(session).await?;
  let now = BinlogPosition::from_commit_ts(tso);
  let file_no = match log_name {
    Some(name) => parse_file_no(name).ok_or_else(|| {
      Error::from(SqlErr::new(
        1236,
        "HY000",
        format!("Could not find log '{name}'"),
      ))
    })?,
    None => now.file_no,
  };
  let seq_no = if file_no == now.file_no { tso } else { 0 };
  let event_li = head_event_li(server_id_of(session), GTID_DOMAIN_ID, seq_no, file_no)
    .map_err(|err| Error::from(SqlErr::internal(format!("binlog encode failed: {err}"))))?;
  let wire_li = encode_event_li(&event_li)
    .map_err(|err| Error::from(SqlErr::internal(format!("binlog encode failed: {err}"))))?;
  let mut table = BinlogTable::new(&[
    "Log_name",
    "Pos",
    "Event_type",
    "Server_id",
    "End_log_pos",
    "Info",
  ]);
  let name = file_name(file_no);
  let mut pos = FILE_HEAD_POS;
  let mut row_cnt = 0_u64;
  for (event, wire) in event_li.iter().zip(&wire_li) {
    let start = pos;
    let end = pos.saturating_add(u32::try_from(wire.len()).unwrap_or(0));
    pos = end;
    if u64::from(start) < from_pos.unwrap_or(0) {
      continue;
    }
    if limit.is_some_and(|max| row_cnt >= max) {
      break;
    }
    table.push(vec![
      Some(name.clone()),
      Some(start.to_string()),
      Some(event_type_name(event.body.type_code()).to_owned()),
      Some(event.header.server_id.to_string()),
      Some(end.to_string()),
      Some(event_info(event)),
    ]);
    row_cnt = row_cnt.saturating_add(1);
  }
  Ok(table)
}

/// One-line description shown in the `Info` column.
fn event_info(event: &BinlogEvent) -> String {
  match &event.body {
    EventBody::Rotate(rotate) => rotate.new_log_name.clone(),
    EventBody::FormatDescription(fde) => fde.server_version.clone(),
    EventBody::GtidList(list) => list
      .item_li
      .iter()
      .map(|item| format!("{}-{}-{}", item.domain_id, item.server_id, item.seq_no))
      .collect::<Vec<_>>()
      .join(","),
    _ => String::new(),
  }
}
