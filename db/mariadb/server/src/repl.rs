//! Inbound MariaDB replication: SLAVE commands, durable slot rows and the
//! single-core applier.
//!
//! `CHANGE MASTER TO` and `RESET SLAVE` write one `SYS_REPL_SLOT` row through a
//! plain storage transaction, exactly like the outbound replica registration.
//! The row owns the master address, the obfuscated password, the filters, the
//! durable GTID position, the run flag and the last applier failure; `SHOW
//! SLAVE STATUS` renders it without ever echoing the password. `START SLAVE`
//! marks the row as running and spawns the applier pump with the caller's
//! session identity passed explicitly; `STOP SLAVE` clears the run flag and the
//! pump observes it at its next lease renewal boundary. Every live signal
//! derives from the durable row plus the subscription lease, so no core-global
//! runtime state exists and an idle core parks at 0 Hz.

use core::str::FromStr;
use std::rc::Rc;

use anydb_base::{LeaseOwnerId, TimeoutBudget, WireReader, WireWriter};
use anydb_catalog::{SubLease, repl_slot_key, sub_lease_key};
use anydb_engine_spi::SessionIdentity;
use anydb_kv::KvClient;
use anydb_mariadb_repl::{Gtid, ReplCfg};
use anydb_sql_ir::lex_util::{self, LexConfig, RawKind, RawToken, decode_doubled, tokenize};
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg};
use hio::{
  spawn_local,
  sync::{AbortSource, AbortToken},
};

use crate::{
  engine::{MariaDbEngine, SqlErr},
  error::{Error, Result},
  exec::util::pump_session,
  server::{release_replica_lease, renew_replica_lease},
  session::MariaDbSession,
};

/// Subscription slot managed by this server.
pub(crate) const SLOT_ID: u64 = 1;
/// Magic prefix of one persisted subscriber row.
const SLAVE_MAGIC: &[u8; 4] = b"MSV2";
/// Fixed XOR key used by the MariaDB-compatible password obfuscation.
const PASSWORD_KEY: u8 = 0x5a;

/// Lexical profile of the replication control statements.
///
/// Replication SQL never carries bind placeholders, so `?` stays outside the
/// symbol set and such input falls through to the regular parser like any
/// other non-replication statement.
const SLAVE_LEX: LexConfig = LexConfig {
  max_input_bytes: lex_util::DEFAULT_MAX_INPUT_BYTES,
  max_token_cnt: 4096,
  params: false,
  alternative_quotes: false,
  national_strings: false,
  dot_dot_number_guard: false,
  multi_symbols: &["<>", "!=", "<=", ">="],
  single_symbols: b"(),.;+-*/%=<>&|^~!",
};

/// Maps one wire codec failure onto the native slot row diagnostic.
fn row_field<T>(value: anydb_base::Result<T>) -> Result<T> {
  value.map_err(|_| Error::Protocol("malformed subscriber slot row"))
}

/// Durable configuration of one subscription.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct SlaveConfig {
  /// Master host.
  pub host: String,
  /// Master port.
  pub port: u16,
  /// Replication user.
  pub user: String,
  /// Obfuscated password; never rendered.
  pub password: String,
  /// Binlog file to resume from without a GTID position.
  pub log_file: String,
  /// Position inside `log_file`.
  pub log_pos: u32,
  /// Whether resume uses `MASTER_USE_GTID=slave_pos`.
  pub use_gtid: bool,
  /// Durable GTID position.
  pub gtid: Option<Gtid>,
  /// Reconnect delay in seconds.
  pub connect_retry: u32,
  /// Domains ignored by the applier.
  pub ignore_domain_li: Vec<u32>,
  /// Tenant owning the subscription.
  pub tenant_id: u64,
  /// Database keyspace of the subscription.
  pub db_id: u64,
  /// Whether `START SLAVE` asked the applier pump to run.
  pub run: bool,
  /// Last applier failure, cleared by the next `START SLAVE`.
  pub last_error: String,
}

impl SlaveConfig {
  pub(crate) fn encode(&self) -> Result<Vec<u8>> {
    let mut out = WireWriter::with_capacity(128);
    out.buf.extend_from_slice(SLAVE_MAGIC);
    out.bool(self.use_gtid);
    out.u16(self.port);
    out.u32(self.connect_retry);
    out.u32(self.log_pos);
    out.u64(self.tenant_id);
    out.u64(self.db_id);
    for text in [&self.host, &self.user, &self.password, &self.log_file] {
      out.text(text)?;
    }
    match self.gtid {
      Some(gtid) => {
        out.u8(1);
        out.u32(gtid.domain);
        out.u32(gtid.server_id);
        out.u64(gtid.seq);
      }
      None => out.u8(0),
    }
    out.bool(self.run);
    out.text(&self.last_error)?;
    out.u16(u16::try_from(self.ignore_domain_li.len()).unwrap_or(u16::MAX));
    for domain in &self.ignore_domain_li {
      out.u32(*domain);
    }
    Ok(out.buf)
  }

  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    if raw.get(..4) != Some(SLAVE_MAGIC) {
      return Err(Error::Protocol("unknown subscriber slot row"));
    }
    let Some(body) = raw.get(4..) else {
      return Err(Error::Protocol("truncated subscriber row"));
    };
    let mut r = WireReader::new(body);
    let use_gtid = row_field(r.bool())?;
    let port = row_field(r.u16())?;
    let connect_retry = row_field(r.u32())?;
    let log_pos = row_field(r.u32())?;
    let tenant_id = row_field(r.u64())?;
    let db_id = row_field(r.u64())?;
    let host = row_field(r.str_ref())?.to_owned();
    let user = row_field(r.str_ref())?.to_owned();
    let password = row_field(r.str_ref())?.to_owned();
    let log_file = row_field(r.str_ref())?.to_owned();
    let gtid = if row_field(r.bool())? {
      Some(Gtid {
        domain: row_field(r.u32())?,
        server_id: row_field(r.u32())?,
        seq: row_field(r.u64())?,
      })
    } else {
      None
    };
    let run = row_field(r.bool())?;
    let last_error = row_field(r.str_ref())?.to_owned();
    let count = usize::from(row_field(r.u16())?);
    let mut ignore_domain_li = Vec::with_capacity(count);
    for _ in 0..count {
      ignore_domain_li.push(row_field(r.u32())?);
    }
    if !r.is_empty() {
      return Err(Error::Protocol("trailing bytes in subscriber row"));
    }
    Ok(Self {
      host,
      port,
      user,
      password,
      log_file,
      log_pos,
      use_gtid,
      gtid,
      connect_retry,
      ignore_domain_li,
      tenant_id,
      db_id,
      run,
      last_error,
    })
  }

  pub(crate) fn repl_cfg(&self, server_id: u32) -> ReplCfg {
    let mut cfg = ReplCfg::new(
      self.host.clone(),
      self.port,
      self.user.clone(),
      deobfuscate(&self.password),
      server_id,
    )
    .with_position(self.log_file.clone(), self.log_pos);
    if self.use_gtid
      && let Some(gtid) = self.gtid
    {
      cfg = cfg.with_checkpoint(gtid);
    }
    cfg
  }
}

/// Applies one SLAVE statement, or returns `None` when `sql` is not one.
pub(crate) async fn handle_slave_sql<B: KvClient>(
  session: &MariaDbSession<B>,
  sql: &str,
) -> Option<Result<()>> {
  let token_li = tokenize(sql, &SLAVE_LEX).ok()?;
  let head = word_at(&token_li, 0)?;
  let second = word_at(&token_li, 1)?;
  let result = if head.eq_ignore_ascii_case("CHANGE") && second.eq_ignore_ascii_case("MASTER") {
    change_master(session, &token_li).await
  } else if head.eq_ignore_ascii_case("START") && second.eq_ignore_ascii_case("SLAVE") {
    start_slave(session).await
  } else if head.eq_ignore_ascii_case("STOP") && second.eq_ignore_ascii_case("SLAVE") {
    stop_slave(session).await
  } else if head.eq_ignore_ascii_case("RESET") && second.eq_ignore_ascii_case("SLAVE") {
    reset_slave(session).await
  } else {
    return None;
  };
  Some(result)
}

/// Word text of the token at `index`, if it is a bare word.
fn word_at<'a>(token_li: &'a [RawToken<'a>], index: usize) -> Option<&'a str> {
  let token = token_li.get(index)?;
  (token.kind == RawKind::Word).then_some(token.text)
}

/// Decoded literal starting at the token `index`, with the consumed width.
///
/// The shared word charset excludes the dot, so an unquoted `bin.000001`
/// scans as `bin` plus the leading-dot number `.000001`, and a host such as
/// `master.example.com` scans as dot-separated words. Contiguous fragments
/// are stitched back into the single value the statement wrote; quoted
/// literals decode directly. Returns `None` for punctuation.
fn value_at(token_li: &[RawToken<'_>], index: usize) -> Option<(String, usize)> {
  let head = token_li.get(index)?;
  let mut value = match head.kind {
    RawKind::Str => return Some((decode_doubled(head.text, '\'', false), 1)),
    RawKind::Quoted => return Some((decode_doubled(head.text, '"', false), 1)),
    RawKind::Word | RawKind::Number | RawKind::AltStr | RawKind::Param => head.text.to_owned(),
    _ => return None,
  };
  let mut taken = 1_usize;
  let mut cursor = index + 1;
  let mut tail_end = head.end;
  while let Some(next) = token_li.get(cursor) {
    // Dot-separated segment: a bare dot continues only into a following
    // contiguous word or number fragment.
    if next.kind == RawKind::Symbol && next.text == "." && next.pos == tail_end {
      let Some(part) = token_li.get(cursor + 1).filter(|part| {
        matches!(part.kind, RawKind::Word | RawKind::Number) && part.pos == next.end
      }) else {
        break;
      };
      value.push('.');
      value.push_str(part.text);
      tail_end = part.end;
      cursor += 2;
      taken += 2;
      continue;
    }
    if matches!(next.kind, RawKind::Word | RawKind::Number) && next.pos == tail_end {
      // Contiguous fragment split by the scanner; a leading-dot number keeps
      // the dot that follows the previous segment.
      value.push_str(next.text);
      tail_end = next.end;
      cursor += 1;
      taken += 1;
      continue;
    }
    break;
  }
  Some((value, taken))
}

/// Whether the token at `index` is the `,` separator.
fn is_comma(token_li: &[RawToken<'_>], index: usize) -> bool {
  token_li
    .get(index)
    .is_some_and(|token| token.kind == RawKind::Symbol && token.text == ",")
}

async fn change_master<B: KvClient>(
  session: &MariaDbSession<B>,
  token_li: &[RawToken<'_>],
) -> Result<()> {
  let mut config = load_config(session).await?.unwrap_or_default();
  let mut index = 2;
  if word_at(token_li, index).is_some_and(|word| word.eq_ignore_ascii_case("TO")) {
    index += 1;
  }
  while index < token_li.len() && token_li[index].kind != RawKind::Eof {
    let key = word_at(token_li, index)
      .ok_or_else(|| syntax("expected an option name in CHANGE MASTER TO"))?;
    let eq = token_li
      .get(index + 1)
      .ok_or_else(|| syntax("expected '=' in CHANGE MASTER TO"))?;
    if eq.kind != RawKind::Symbol || eq.text != "=" {
      return Err(syntax("expected '=' in CHANGE MASTER TO"));
    }
    let (value, width) =
      value_at(token_li, index + 2).ok_or_else(|| syntax("missing value in CHANGE MASTER TO"))?;
    if key.eq_ignore_ascii_case("MASTER_HOST") {
      config.host = value;
    } else if key.eq_ignore_ascii_case("MASTER_PORT") {
      config.port = parse_num(&value, "MASTER_PORT")?;
    } else if key.eq_ignore_ascii_case("MASTER_USER") {
      config.user = value;
    } else if key.eq_ignore_ascii_case("MASTER_PASSWORD") {
      config.password = obfuscate(&value);
    } else if key.eq_ignore_ascii_case("MASTER_LOG_FILE") {
      config.log_file = value;
    } else if key.eq_ignore_ascii_case("MASTER_LOG_POS") {
      config.log_pos = parse_num(&value, "MASTER_LOG_POS")?;
    } else if key.eq_ignore_ascii_case("MASTER_CONNECT_RETRY") {
      config.connect_retry = parse_num(&value, "MASTER_CONNECT_RETRY")?;
    } else if key.eq_ignore_ascii_case("MASTER_USE_GTID") {
      config.use_gtid = match value.to_ascii_lowercase().as_str() {
        "slave_pos" | "1" | "on" => true,
        "no" | "0" | "off" => false,
        other => {
          return Err(syntax(format!(
            "unsupported MASTER_USE_GTID value '{other}'"
          )));
        }
      };
    } else {
      return Err(syntax(format!("unsupported CHANGE MASTER option '{key}'")));
    }
    index += 2 + width;
    if is_comma(token_li, index) {
      index += 1;
    }
  }
  if config.host.is_empty() || config.user.is_empty() {
    return Err(syntax("MASTER_HOST and MASTER_USER are required"));
  }
  config.tenant_id = session.identity.tenant_id.get();
  config.db_id = session.identity.db_id.get();
  store_config(session, &config).await
}

async fn start_slave<B: KvClient>(session: &MariaDbSession<B>) -> Result<()> {
  let engine = session.engine()?;
  let identity = session.identity.clone();
  let tenant_id = identity.tenant_id.get();
  let db_id = identity.db_id.get();
  let stored = update_slot_row(&engine, tenant_id, db_id, |config| {
    config.run = true;
    config.last_error.clear();
  })
  .await?;
  if stored.is_none() {
    return Err(syntax("START SLAVE requires CHANGE MASTER TO first"));
  }
  ensure_driver(Rc::clone(&engine), identity);
  Ok(())
}

async fn stop_slave<B: KvClient>(session: &MariaDbSession<B>) -> Result<()> {
  let engine = session.engine()?;
  let tenant_id = session.identity.tenant_id.get();
  let db_id = session.identity.db_id.get();
  stop_slot_row(&engine, tenant_id, db_id).await
}

async fn reset_slave<B: KvClient>(session: &MariaDbSession<B>) -> Result<()> {
  let engine = session.engine()?;
  let cfg = slot_txn_cfg();
  let mut txn = begin_slot_txn(&engine, cfg).await?;
  txn
    .delete(&slot_key(session))
    .map_err(|err| Error::from(SqlErr::internal(format!("subscriber slot delete: {err}"))))?;
  // Dropping the live lease makes a parked pump exit at its next renewal
  // attempt instead of holding the slot open behind a deleted row.
  txn
    .delete(&sub_lease_key(
      session.identity.tenant_id.get(),
      session.identity.db_id.get(),
      SLOT_ID,
    ))
    .map_err(|err| Error::from(SqlErr::internal(format!("subscriber lease delete: {err}"))))?;
  commit_slot_txn(txn).await
}

/// Renders `SHOW SLAVE STATUS` from the durable row and the subscription lease.
pub(crate) async fn show_slave_status<B: KvClient>(
  session: &MariaDbSession<B>,
) -> Result<(Vec<String>, Vec<Vec<Option<String>>>)> {
  let col_li = [
    "Slave_IO_State",
    "Master_Host",
    "Master_User",
    "Master_Port",
    "Connect_Retry",
    "Master_Log_File",
    "Read_Master_Log_Pos",
    "Relay_Log_File",
    "Relay_Log_Pos",
    "Relay_Master_Log_File",
    "Slave_IO_Running",
    "Slave_SQL_Running",
    "Replicate_Do_DB",
    "Replicate_Ignore_DB",
    "Last_Errno",
    "Last_Error",
    "Skip_Counter",
    "Exec_Master_Log_Pos",
    "Seconds_Behind_Master",
    "Using_Gtid",
    "Gtid_Slave_Pos",
  ]
  .into_iter()
  .map(str::to_owned)
  .collect::<Vec<_>>();
  let engine = session.engine()?;
  let Some(config) = load_config(session).await? else {
    return Ok((col_li, Vec::new()));
  };
  let tenant_id = session.identity.tenant_id.get();
  let db_id = session.identity.db_id.get();
  let running = config.run && lease_live(&engine, tenant_id, db_id).await?;
  let last_error = config.last_error.clone();
  let io_running = running && last_error.is_empty();
  let io_state = if io_running {
    String::from("Waiting for master to send event")
  } else {
    String::from("Connecting")
  };
  let row = vec![
    Some(io_state),
    Some(config.host),
    Some(config.user),
    Some(config.port.to_string()),
    Some(config.connect_retry.to_string()),
    Some(config.log_file),
    Some(config.log_pos.to_string()),
    Some(String::new()),
    Some(String::new()),
    Some(String::new()),
    Some(if io_running { "Yes" } else { "No" }.to_owned()),
    Some(if io_running { "Yes" } else { "No" }.to_owned()),
    Some(String::new()),
    Some(String::new()),
    Some((if last_error.is_empty() { 0 } else { 1236 }).to_string()),
    Some(last_error),
    Some(String::from("0")),
    Some(config.log_pos.to_string()),
    Some("0".to_owned()),
    Some(if config.use_gtid { "Slave_Pos" } else { "No" }.to_owned()),
    Some(config.gtid.map(gtid_text).unwrap_or_default()),
  ];
  Ok((col_li, vec![row]))
}

/// Whether the subscription lease of one database is currently held live.
///
/// This is the only liveness signal a session can observe: the applier pump
/// owns its runtime cells privately, and the lease row is the durable proof
/// that some pump still works the slot.
async fn lease_live<B: KvClient>(
  engine: &MariaDbEngine<B>,
  tenant_id: u64,
  db_id: u64,
) -> Result<bool> {
  let now = engine
    .backend()
    .tso()
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("lease timestamp: {err}"))))?;
  let mut txn = begin_slot_txn(engine, slot_txn_cfg()).await?;
  let raw = txn
    .get(&sub_lease_key(tenant_id, db_id, SLOT_ID))
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("lease read: {err}"))))?;
  txn
    .rollback()
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("lease rollback: {err}"))))?;
  Ok(raw.is_some_and(|raw| SubLease::decode(&raw).is_ok_and(|lease| lease.is_live(now))))
}

/// Reads one durable slot row by tenant and database.
///
/// Returns `None` when the row is gone, so a pump notices a concurrent
/// `RESET SLAVE` and exits instead of recreating the slot.
pub(crate) async fn slot_config<B: KvClient>(
  engine: &MariaDbEngine<B>,
  tenant_id: u64,
  db_id: u64,
) -> Result<Option<SlaveConfig>> {
  let mut txn = begin_slot_txn(engine, slot_txn_cfg()).await?;
  let raw = txn
    .get(&repl_slot_key(tenant_id, db_id, SLOT_ID))
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("subscriber slot read: {err}"))))?;
  txn
    .rollback()
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("subscriber slot rollback: {err}"))))?;
  raw.map(|raw| SlaveConfig::decode(&raw)).transpose()
}

/// Read-modify-writes one durable slot row.
pub(crate) async fn update_slot_row<B: KvClient>(
  engine: &MariaDbEngine<B>,
  tenant_id: u64,
  db_id: u64,
  update: impl FnOnce(&mut SlaveConfig),
) -> Result<Option<SlaveConfig>> {
  let mut txn = begin_slot_txn(engine, slot_txn_cfg()).await?;
  let key = repl_slot_key(tenant_id, db_id, SLOT_ID);
  let Some(raw) = txn
    .get(&key)
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("subscriber slot read: {err}"))))?
  else {
    txn
      .rollback()
      .await
      .map_err(|err| Error::from(SqlErr::internal(format!("subscriber slot rollback: {err}"))))?;
    return Ok(None);
  };
  let mut config = SlaveConfig::decode(&raw)?;
  update(&mut config);
  txn
    .put(&key, &config.encode()?)
    .map_err(|err| Error::from(SqlErr::internal(format!("subscriber slot write: {err}"))))?;
  commit_slot_txn(txn).await?;
  Ok(Some(config))
}

/// Clears the durable run flag and drops the live subscription lease.
///
/// Dropping the lease in the same transaction lets a pump that lost the slot
/// exit at its very next renewal attempt, and lets a prompt `START SLAVE`
/// re-acquire the lease without waiting for the previous pump to notice.
pub(crate) async fn stop_slot_row<B: KvClient>(
  engine: &MariaDbEngine<B>,
  tenant_id: u64,
  db_id: u64,
) -> Result<()> {
  let mut txn = begin_slot_txn(engine, slot_txn_cfg()).await?;
  let key = repl_slot_key(tenant_id, db_id, SLOT_ID);
  if let Some(raw) = txn
    .get(&key)
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("subscriber slot read: {err}"))))?
  {
    let mut config = SlaveConfig::decode(&raw)?;
    config.run = false;
    txn
      .put(&key, &config.encode()?)
      .map_err(|err| Error::from(SqlErr::internal(format!("subscriber slot write: {err}"))))?;
  }
  txn
    .delete(&sub_lease_key(tenant_id, db_id, SLOT_ID))
    .map_err(|err| Error::from(SqlErr::internal(format!("subscriber lease delete: {err}"))))?;
  commit_slot_txn(txn).await
}

fn gtid_text(gtid: Gtid) -> String {
  format!("{}-{}-{}", gtid.domain, gtid.server_id, gtid.seq)
}

fn slot_key<B: KvClient>(session: &MariaDbSession<B>) -> Vec<u8> {
  repl_slot_key(
    session.identity.tenant_id.get(),
    session.identity.db_id.get(),
    SLOT_ID,
  )
}

pub(crate) fn slot_txn_cfg() -> SqlTxnCfg {
  SqlTxnCfg::new()
    .with_isolation(IsolationLevel::RepeatableRead)
    .with_budget(TimeoutBudget::empty())
}

pub(crate) async fn begin_slot_txn<B: KvClient>(
  engine: &MariaDbEngine<B>,
  cfg: SqlTxnCfg,
) -> Result<SqlTxn<B>> {
  SqlTxn::begin(engine.backend().clone(), cfg)
    .await
    .map_err(|err| {
      Error::from(SqlErr::internal(format!(
        "subscriber slot transaction: {err}"
      )))
    })
}

pub(crate) async fn commit_slot_txn<B: KvClient>(mut txn: SqlTxn<B>) -> Result<()> {
  txn
    .commit()
    .await
    .map(|_| ())
    .map_err(|err| Error::from(SqlErr::internal(format!("subscriber slot commit: {err}"))))
}

async fn load_config<B: KvClient>(session: &MariaDbSession<B>) -> Result<Option<SlaveConfig>> {
  let engine = session.engine()?;
  slot_config(
    &engine,
    session.identity.tenant_id.get(),
    session.identity.db_id.get(),
  )
  .await
}

async fn store_config<B: KvClient>(
  session: &MariaDbSession<B>,
  config: &SlaveConfig,
) -> Result<()> {
  let engine = session.engine()?;
  let cfg = slot_txn_cfg();
  let mut txn = begin_slot_txn(&engine, cfg).await?;
  txn
    .put(&slot_key(session), &config.encode()?)
    .map_err(|err| Error::from(SqlErr::internal(format!("subscriber slot write: {err}"))))?;
  commit_slot_txn(txn).await
}

fn obfuscate(plain: &str) -> String {
  let mut out = String::with_capacity(plain.len() * 2);
  for byte in plain.as_bytes() {
    let mixed = byte ^ PASSWORD_KEY;
    out.push(hex_digit(mixed >> 4));
    out.push(hex_digit(mixed & 0x0f));
  }
  out
}

fn deobfuscate(encoded: &str) -> String {
  let raw = encoded.as_bytes();
  let mut out = Vec::with_capacity(raw.len() / 2);
  let mut index = 0;
  while index + 1 < raw.len() {
    let high = hex_value(raw[index]).unwrap_or(0);
    let low = hex_value(raw[index + 1]).unwrap_or(0);
    out.push((high << 4 | low) ^ PASSWORD_KEY);
    index += 2;
  }
  String::from_utf8_lossy(&out).into_owned()
}

const fn hex_digit(value: u8) -> char {
  match value & 0x0f {
    0..=9 => (b'0' + (value & 0x0f)) as char,
    _ => (b'a' + (value & 0x0f) - 10) as char,
  }
}

fn hex_value(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    _ => None,
  }
}

fn syntax(message: impl Into<String>) -> Error {
  Error::from(SqlErr::new(1064, "42000", message.into()))
}

fn parse_num<T: FromStr>(raw: &str, name: &str) -> Result<T> {
  raw
    .parse()
    .map_err(|_| syntax(format!("invalid {name} value '{raw}'")))
}

/// Spawns the applier pump of one `START SLAVE` request.
///
/// The pump task owns its cancellation source and token for their whole
/// lifetime, so cancellation stays reachable instead of vanishing with the
/// discarded temporary the legacy bootstrap created.
pub(crate) fn ensure_driver<B: KvClient>(engine: Rc<MariaDbEngine<B>>, identity: SessionIdentity) {
  let abort = AbortSource::new();
  let token = abort.token();
  spawn_local(async move {
    run_pump(engine, identity, abort, token).await;
  });
}

/// Listener bootstrap kept for the per-core startup call site.
///
/// Replication is demand driven: no pump exists until a `START SLAVE` marks
/// the durable slot row as running, so an idle core holds no applier task and
/// wakes no timer.
pub(crate) fn spawn_core_driver<B: KvClient>(_engine: Rc<MariaDbEngine<B>>) {}

/// Terminal state of one pump run.
///
/// The watermark fields carry the last committed position, never the read
/// position: persisting a position past a rolled-back transaction would make
/// the next `START SLAVE` skip that transaction forever.
pub(crate) struct PumpEnd {
  /// `log_pos` of the last committed `Xid` event.
  pub(crate) read_pos: u64,
  /// GTID of the last committed transaction.
  pub(crate) gtid: Option<Gtid>,
  /// Failure message, or `None` for a clean stop.
  pub(crate) failure: Option<String>,
  /// Whether the subscription lease was already lost to another applier.
  pub(crate) lease_lost: bool,
}

/// Runs the applier pump spawned by one `START SLAVE` request.
///
/// The pump owns the subscription lease for its whole run: it acquires the
/// lease once, releases it on every exit and persists the durable run flag and
/// read watermark, so `STOP SLAVE` and `SHOW SLAVE STATUS` coordinate with the
/// pump purely through the slot row and the lease.
async fn run_pump<B: KvClient>(
  engine: Rc<MariaDbEngine<B>>,
  identity: SessionIdentity,
  abort: AbortSource,
  token: AbortToken,
) {
  let Ok(owner) = LeaseOwnerId::generate() else {
    return;
  };
  let tenant_id = identity.tenant_id.get();
  let db_id = identity.db_id.get();
  if token.is_aborted() {
    return;
  }
  let Some(config) = slot_config(&engine, tenant_id, db_id).await.unwrap_or(None) else {
    return;
  };
  let owned = config.run
    && renew_replica_lease(&engine, tenant_id, db_id, owner, true)
      .await
      .unwrap_or(false);
  if !owned {
    return;
  }
  // From here the pump owns the lease, so every exit releases it and stops
  // the durable run flag unless the lease already moved to another applier.
  let end = pump_session(&engine, identity, &config, owner, &abort, &token).await;
  // A pump that overslept past its lease (for example inside the connect
  // timeout window) may already have been replaced by a newer `START SLAVE`.
  // Re-acquiring the lease proves this applier still owns the slot; a stale
  // writer must skip the terminal state entirely, otherwise it would rewind
  // the fresh pump's watermark or clear the run flag under it.
  let still_owned = !end.lease_lost
    && renew_replica_lease(&engine, tenant_id, db_id, owner, true)
      .await
      .unwrap_or(false);
  if still_owned {
    let _ = update_slot_row(&engine, tenant_id, db_id, |config| {
      config.run = false;
      config.log_pos = u32::try_from(end.read_pos).unwrap_or(u32::MAX);
      config.gtid = end.gtid;
      if let Some(message) = &end.failure {
        config.last_error.clone_from(message);
      }
    })
    .await;
  }
  let _ = release_replica_lease(&engine, tenant_id, db_id, owner).await;
}
