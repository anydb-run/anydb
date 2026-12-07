//! Active MariaDB session state: session variables, four-level timeouts,
//! prepared statements and SaaS usage counters.

use core::time::Duration;
use std::{rc::Rc, time::Instant};

use anydb_base::{
  DatabaseId, EffectiveTimeout, EngineKind, TimeoutBudget, TimeoutCfg, UsageSlice, now_ms,
};
use anydb_engine_spi::{SessionIdentity, UsageSinkSpi};
use anydb_store::SqlTxn;
use anydb_usage::UsageSink;
use hio::sync::Mutex;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use crate::{
  engine::MariaDbEngine,
  error::{Error, Result},
};

/// Initial capacity of a dehydrated session overlay.
pub const OVERLAY_INITIAL_CAPACITY: usize = 112;
/// Hard ceiling of one dehydrated MariaDB session overlay.
pub const MAX_USERLAND_OVERLAY_BYTE: usize = 112;

mod var;

pub use var::{CHARSET_LI, COLLATION_LI, IsolationKind, SessionVar, TIME_ZONE_LI, VAR_NAME_LI};
use var::{
  charset_index, collation_index, isolation_code, isolation_from, parse_bool, sql_mode_mask,
  unquote,
};

/// One prepared statement retained by a session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Prepared {
  /// Original SQL text.
  pub sql: Vec<u8>,
  /// Placeholder count bound at prepare time.
  pub param_cnt: u16,
  /// Wire type list of the most recent execution.
  pub param_type: Vec<u8>,
}

/// Active MariaDB session state independent of the transport.
pub struct MariaDbSession {
  /// Authenticated identity resolved from `<prefix>_sys`.
  pub identity: SessionIdentity,
  /// Session variables.
  pub var: SessionVar,
  /// Four-level effective timeouts.
  pub effective: EffectiveTimeout,
  /// Prepared statements keyed by statement id.
  pub prep: HashMap<u32, Prepared>,
  /// Next prepared statement id.
  pub next_stmt: u32,
  /// Accumulated billing counters of this session window.
  pub usage: UsageSlice,
  /// Shared per-core usage ring.
  pub usage_sink: Option<UsageSink>,
  /// Whether an explicit transaction is open.
  pub in_txn: bool,
  /// Whether the client negotiated `CLIENT_DEPRECATE_EOF`.
  pub client_deprecate_eof: bool,
  /// Shared storage engine of the owning listener.
  pub engine: Option<Rc<MariaDbEngine>>,
  /// Active storage transaction for the session.
  pub txn: Option<Rc<Mutex<SqlTxn>>>,
  /// `LAST_INSERT_ID()` of the most recent statement.
  pub last_insert_id: u64,
  /// `affected_row_cnt` of the most recent statement.
  pub affected_row_cnt: u64,
  /// Peer host of the connection, when the transport exposes one.
  pub peer_host: Option<LocalHipStr<'static>>,
  /// Driver connection identifier; zero before `conn_started`.
  pub connection_id: u64,
}

impl MariaDbSession {
  /// Creates a zeroed session with default variables.
  #[must_use]
  pub fn new(identity: SessionIdentity, node_id: u64, usage_sink: Option<UsageSink>) -> Self {
    let effective = resolve_timeout(&SessionVar::default(), &identity);
    let mut usage = UsageSlice::new(
      EngineKind::MariaDb,
      node_id,
      identity.tenant_id,
      identity.db_id,
      identity.role_id,
    );
    usage.window_start_ms = now_ms();
    Self {
      identity,
      var: SessionVar::default(),
      effective,
      prep: HashMap::new(),
      next_stmt: 1,
      usage,
      usage_sink,
      in_txn: false,
      client_deprecate_eof: false,
      engine: None,
      txn: None,
      last_insert_id: 0,
      affected_row_cnt: 0,
      peer_host: None,
      connection_id: 0,
    }
  }

  /// Whether the session rests at a clean dehydration boundary.
  #[inline]
  #[must_use]
  pub fn is_clean_idle(&self) -> bool {
    !self.in_txn && self.txn.is_none()
  }

  /// Borrows the shared storage engine of the owning listener.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] when the listener never attached an engine.
  pub fn engine(&self) -> Result<Rc<MariaDbEngine>> {
    self
      .engine
      .as_ref()
      .map(Rc::clone)
      .ok_or(Error::Protocol("storage engine is unavailable"))
  }

  /// Relative `idle_session_timeout` of this session.
  #[inline]
  #[must_use]
  pub const fn idle_timeout_ms(&self) -> u64 {
    self.effective.idle_session_ms
  }

  /// Absolute statement deadline of one new statement.
  #[must_use]
  pub fn statement_budget(&self, now: Instant) -> TimeoutBudget {
    let stmt_deadline = match self.effective.statement_ms {
      0 => None,
      ms => Some(now + Duration::from_millis(ms)),
    };
    TimeoutBudget::new(stmt_deadline, None, None)
  }

  /// Recomputes the effective timeouts after a `SET` statement.
  pub fn recompute_timeout(&mut self) {
    self.effective = resolve_timeout(&self.var, &self.identity);
  }

  /// Applies a parsed `SET` statement to the session variables.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] for a malformed assignment or a value that
  /// does not fit the target variable.
  pub fn apply_set(&mut self, sql: &str) -> Result<()> {
    let mut rest = sql.trim_start();
    let Some(after_set) = strip_word(rest, "SET") else {
      return Ok(());
    };
    rest = after_set.trim_start();
    while let Some(after) = strip_modifier(rest) {
      rest = after.trim_start();
    }
    if let Some(after) = strip_word(rest, "NAMES") {
      return self.apply_names(after);
    }
    if let Some(after) = strip_word(rest, "CHARACTER") {
      let after = strip_word(after.trim_start(), "SET").unwrap_or(after);
      return self.apply_character_set(after);
    }
    if let Some(after) = strip_word(rest, "TRANSACTION") {
      self.apply_transaction(after);
      return Ok(());
    }
    if starts_word(rest, "PASSWORD") {
      return Ok(());
    }
    for part in split_top_level(rest, b',') {
      let Some((target, value)) = split_assign(part) else {
        return Err(Error::Protocol("malformed SET assignment"));
      };
      apply_assignment(self, normalize_target(target), value.trim())?;
    }
    Ok(())
  }

  /// Applies `SET NAMES <charset> [COLLATE <collation>]`.
  fn apply_names(&mut self, rest: &str) -> Result<()> {
    let mut part_li = rest.split_whitespace();
    let Some(charset) = part_li.next().map(unquote) else {
      return Ok(());
    };
    let index = charset_index(charset).ok_or(Error::Protocol("unknown character set"))?;
    self.var.charset_client = index;
    self.var.charset_connection = index;
    self.var.charset_results = index;
    if part_li
      .next()
      .is_some_and(|word| word.eq_ignore_ascii_case("COLLATE"))
      && let Some(collation) = part_li.next().map(unquote)
      && let Some(index) = collation_index(collation)
    {
      self.var.collation_connection = index;
    }
    Ok(())
  }

  /// Applies `SET CHARACTER SET <charset>`.
  fn apply_character_set(&mut self, rest: &str) -> Result<()> {
    let Some(charset) = rest.split_whitespace().next().map(unquote) else {
      return Ok(());
    };
    let index = charset_index(charset).ok_or(Error::Protocol("unknown character set"))?;
    self.var.charset_client = index;
    self.var.charset_connection = index;
    self.var.charset_results = index;
    Ok(())
  }

  /// Applies `SET TRANSACTION ISOLATION LEVEL <level>`.
  fn apply_transaction(&mut self, rest: &str) {
    let lowered = rest.trim();
    let level = strip_prefix_ascii(lowered, "ISOLATION LEVEL ").unwrap_or(lowered);
    if let Some(isolation) = IsolationKind::parse(level) {
      self.var.isolation = isolation;
    }
  }

  /// Restores default variables and drops every prepared statement.
  pub fn reset(&mut self) {
    self.var = SessionVar::default();
    self.prep.clear();
    self.next_stmt = 1;
    self.in_txn = false;
    self.txn = None;
    self.last_insert_id = 0;
    self.affected_row_cnt = 0;
    self.recompute_timeout();
  }

  /// Replaces the selected database name.
  pub fn set_database(&mut self, name: &str) {
    self.identity.db_name = LocalHipStr::from(name.to_owned());
  }

  /// Clears the selected database after it is dropped.
  pub fn clear_database(&mut self) {
    self.identity.db_name = LocalHipStr::from(String::new());
    self.identity.db_id = DatabaseId::default();
  }

  /// Currently selected database name.
  #[inline]
  #[must_use]
  pub fn database(&self) -> &str {
    self.identity.db_name.as_str()
  }

  /// Accumulates the counters of one served statement.
  pub fn add_usage(&mut self, net_byte: u64, read_op: u64, cpu_us: u64) {
    self.usage.net_byte_cnt = self.usage.net_byte_cnt.saturating_add(net_byte);
    self.usage.read_op_cnt = self.usage.read_op_cnt.saturating_add(read_op);
    self.usage.sql_cpu_us = self.usage.sql_cpu_us.saturating_add(cpu_us);
  }

  /// Pushes the accumulated slice to the usage ring and clears the counters.
  pub fn flush_usage(&mut self) {
    if self.usage.is_zero() {
      return;
    }
    if let Some(sink) = &self.usage_sink {
      let _ = sink.record_slice(self.usage);
    }
    self.usage.sql_cpu_us = 0;
    self.usage.tikv_cpu_us = 0;
    self.usage.read_op_cnt = 0;
    self.usage.write_op_cnt = 0;
    self.usage.processed_byte_cnt = 0;
    self.usage.write_byte_cnt = 0;
    self.usage.net_byte_cnt = 0;
    self.usage.logical_byte_delta = 0;
    self.usage.window_start_ms = now_ms();
  }

  /// Encodes the mutable part of the session into a compact overlay.
  ///
  /// Returns `None` when the encoded form would exceed
  /// [`MAX_USERLAND_OVERLAY_BYTE`], so the caller keeps the live state instead
  /// of losing prepared statements.
  #[must_use]
  pub fn encode_overlay(&self) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(OVERLAY_INITIAL_CAPACITY);
    out.push(u8::from(self.var.autocommit));
    out.extend_from_slice(&self.var.max_execution_time_ms.to_le_bytes());
    out.extend_from_slice(&self.var.sql_mode.to_le_bytes());
    out.push(isolation_code(self.var.isolation));
    out.push(self.var.time_zone);
    out.push(self.var.charset_client);
    out.push(self.var.charset_connection);
    out.push(self.var.charset_results);
    out.push(self.var.collation_connection);
    out.push(self.var.collation_server);
    out.extend_from_slice(&self.var.interactive_timeout.to_le_bytes());
    out.extend_from_slice(&self.var.wait_timeout.to_le_bytes());
    out.extend_from_slice(&self.var.net_write_timeout.to_le_bytes());
    out.extend_from_slice(&self.var.net_read_timeout.to_le_bytes());
    out.extend_from_slice(&self.var.max_allowed_packet.to_le_bytes());
    out.push(u8::from(self.var.sql_auto_is_null));
    out.push(self.var.lower_case_table_names);
    let init_len = u16::try_from(self.var.init_connect.len()).ok()?;
    out.extend_from_slice(&init_len.to_le_bytes());
    out.extend_from_slice(self.var.init_connect.as_bytes());
    out.extend_from_slice(&self.last_insert_id.to_le_bytes());
    // Reserve the two-byte prepared-statement count before writing it, so a
    // payload that would end exactly at the limit still fits.
    if out.len().checked_add(2)? > MAX_USERLAND_OVERLAY_BYTE {
      return None;
    }
    let cnt = u16::try_from(self.prep.len()).ok()?;
    out.extend_from_slice(&cnt.to_le_bytes());
    for (id, entry) in &self.prep {
      out.extend_from_slice(&id.to_le_bytes());
      out.extend_from_slice(&entry.param_cnt.to_le_bytes());
      let type_len = u16::try_from(entry.param_type.len()).ok()?;
      out.extend_from_slice(&type_len.to_le_bytes());
      out.extend_from_slice(&entry.param_type);
      let len = u16::try_from(entry.sql.len()).ok()?;
      out.extend_from_slice(&len.to_le_bytes());
      out.extend_from_slice(&entry.sql);
      if out.len() > MAX_USERLAND_OVERLAY_BYTE {
        return None;
      }
    }
    if out.len() > MAX_USERLAND_OVERLAY_BYTE {
      return None;
    }
    Some(out)
  }

  /// Drops the mutable state already captured by an overlay.
  pub fn clear_dehydrated(&mut self) {
    self.var = SessionVar::default();
    self.prep.clear();
    self.recompute_timeout();
  }

  /// Restores an overlay produced by [`Self::encode_overlay`].
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] for a truncated or trailing payload.
  pub fn restore_overlay(&mut self, payload: &[u8]) -> Result<()> {
    let mut cur = Cur {
      raw: payload,
      pos: 0,
    };
    let autocommit = cur.u8()? != 0;
    let max_execution_time_ms = cur.u64_le()?;
    let sql_mode = cur.u16_le()?;
    let isolation = isolation_from(cur.u8()?);
    let time_zone = overlay_index(cur.u8()?, TIME_ZONE_LI.len(), "session time zone index")?;
    let charset_client = overlay_index(cur.u8()?, CHARSET_LI.len(), "session charset index")?;
    let charset_connection = overlay_index(cur.u8()?, CHARSET_LI.len(), "session charset index")?;
    let charset_results = overlay_index(cur.u8()?, CHARSET_LI.len(), "session charset index")?;
    let collation_connection =
      overlay_index(cur.u8()?, COLLATION_LI.len(), "session collation index")?;
    let collation_server = overlay_index(cur.u8()?, COLLATION_LI.len(), "session collation index")?;
    let interactive_timeout = cur.u32_le()?;
    let wait_timeout = cur.u32_le()?;
    let net_write_timeout = cur.u32_le()?;
    let net_read_timeout = cur.u32_le()?;
    let max_allowed_packet = cur.u32_le()?;
    let sql_auto_is_null = cur.u8()? != 0;
    let lower_case_table_names = cur.u8()?;
    let init_len = usize::from(cur.u16_le()?);
    let init_connect = String::from_utf8(cur.take(init_len)?.to_vec())
      .map_err(|_| Error::Protocol("invalid init_connect"))?;
    let last_insert_id = cur.u64_le()?;
    let cnt = usize::from(cur.u16_le()?);
    let mut prep = HashMap::with_capacity(cnt);
    let mut max_id = 0_u32;
    for _ in 0..cnt {
      let id = cur.u32_le()?;
      let param_cnt = cur.u16_le()?;
      let type_len = usize::from(cur.u16_le()?);
      let param_type = cur.take(type_len)?.to_vec();
      let len = usize::from(cur.u16_le()?);
      let sql = cur.take(len)?.to_vec();
      prep.insert(
        id,
        Prepared {
          sql,
          param_cnt,
          param_type,
        },
      );
      max_id = max_id.max(id);
    }
    cur.finish()?;
    self.var = SessionVar {
      max_execution_time_ms,
      autocommit,
      sql_mode,
      isolation,
      time_zone,
      charset_client,
      charset_connection,
      charset_results,
      collation_connection,
      collation_server,
      interactive_timeout,
      wait_timeout,
      net_write_timeout,
      net_read_timeout,
      max_allowed_packet,
      sql_auto_is_null,
      lower_case_table_names,
      init_connect: LocalHipStr::from(init_connect),
    };
    self.prep = prep;
    self.next_stmt = self.next_stmt.max(max_id.saturating_add(1));
    self.last_insert_id = last_insert_id;
    self.recompute_timeout();
    Ok(())
  }

  /// Reserves the next prepared statement identifier.
  pub fn take_stmt_id(&mut self) -> u32 {
    let id = self.next_stmt;
    self.next_stmt = self.next_stmt.saturating_add(1);
    id
  }

  /// Retains one prepared statement.
  pub fn insert_prepared(&mut self, id: u32, prepared: Prepared) {
    self.prep.insert(id, prepared);
  }

  /// Borrows one prepared statement.
  #[inline]
  #[must_use]
  pub fn prepared(&self, id: u32) -> Option<&Prepared> {
    self.prep.get(&id)
  }

  /// Mutably borrows one prepared statement.
  #[inline]
  pub fn prepared_mut(&mut self, id: u32) -> Option<&mut Prepared> {
    self.prep.get_mut(&id)
  }

  /// Drops one prepared statement.
  #[inline]
  pub fn remove_prepared(&mut self, id: u32) {
    self.prep.remove(&id);
  }

  /// Resets the bound parameter types of one prepared statement.
  #[inline]
  pub fn reset_prepared(&mut self, id: u32) {
    if let Some(entry) = self.prep.get_mut(&id) {
      entry.param_type.clear();
    }
  }
}

/// Resolves the four-level timeout clamp of one identity.
fn resolve_timeout(var: &SessionVar, identity: &SessionIdentity) -> EffectiveTimeout {
  let session = TimeoutCfg {
    statement_ms: var.max_execution_time_ms,
    ..TimeoutCfg::default()
  };
  EffectiveTimeout::resolve(
    session,
    identity.tenant_ceiling,
    identity.db_ceiling,
    identity.role_ceiling,
  )
}

/// Applies one `name = value` assignment.
fn apply_assignment(session: &mut MariaDbSession, name: String, value: &str) -> Result<()> {
  let raw = unquote(value);
  match name.as_str() {
    "max_execution_time" => {
      session.var.max_execution_time_ms = raw
        .parse::<u64>()
        .map_err(|_| Error::Protocol("invalid max_execution_time"))?;
      session.recompute_timeout();
    }
    "autocommit" => {
      session.var.autocommit = parse_bool(value).ok_or(Error::Protocol("invalid autocommit"))?;
    }
    "sql_mode" => {
      session.var.sql_mode = sql_mode_mask(raw);
    }
    "transaction_isolation" | "tx_isolation" => {
      if let Some(isolation) = IsolationKind::parse(raw) {
        session.var.isolation = isolation;
      }
    }
    "character_set_client" => {
      session.var.charset_client =
        charset_index(raw).ok_or(Error::Protocol("unknown character set"))?;
    }
    "character_set_connection" => {
      session.var.charset_connection =
        charset_index(raw).ok_or(Error::Protocol("unknown character set"))?;
    }
    "character_set_results" => {
      session.var.charset_results =
        charset_index(raw).ok_or(Error::Protocol("unknown character set"))?;
    }
    "collation_connection" => {
      session.var.collation_connection =
        collation_index(raw).ok_or(Error::Protocol("unknown collation"))?;
    }
    "collation_server" => {
      session.var.collation_server =
        collation_index(raw).ok_or(Error::Protocol("unknown collation"))?;
    }
    "time_zone" => {
      session.var.time_zone = TIME_ZONE_LI
        .iter()
        .position(|zone| zone.eq_ignore_ascii_case(raw))
        .map_or(0, |index| u8::try_from(index).unwrap_or(0));
    }
    "init_connect" => {
      session.var.init_connect = LocalHipStr::from(raw.to_owned());
    }
    "interactive_timeout" => {
      session.var.interactive_timeout = parse_u32(raw, "interactive_timeout")?;
    }
    "wait_timeout" => {
      session.var.wait_timeout = parse_u32(raw, "wait_timeout")?;
    }
    "net_write_timeout" => {
      session.var.net_write_timeout = parse_u32(raw, "net_write_timeout")?;
    }
    "net_read_timeout" => {
      session.var.net_read_timeout = parse_u32(raw, "net_read_timeout")?;
    }
    "max_allowed_packet" => {
      session.var.max_allowed_packet = parse_u32(raw, "max_allowed_packet")?;
    }
    "sql_auto_is_null" => {
      session.var.sql_auto_is_null =
        parse_bool(value).ok_or(Error::Protocol("invalid sql_auto_is_null"))?;
    }
    "lower_case_table_names" => {
      session.var.lower_case_table_names = raw
        .parse::<u8>()
        .map_err(|_| Error::Protocol("invalid lower_case_table_names"))?;
    }
    _ => {}
  }
  Ok(())
}

/// Parses one unsigned session counter.
fn parse_u32(raw: &str, name: &'static str) -> Result<u32> {
  raw.parse::<u32>().map_err(|_| Error::Protocol(name))
}

/// Strips one leading keyword when it is followed by a boundary.
fn strip_word<'a>(text: &'a str, word: &str) -> Option<&'a str> {
  let head = text.get(..word.len())?;
  if !head.eq_ignore_ascii_case(word) {
    return None;
  }
  let rest = &text[word.len()..];
  match rest.as_bytes().first() {
    None => Some(rest),
    Some(byte) if byte.is_ascii_whitespace() => Some(rest),
    _ => None,
  }
}

/// Whether `text` starts with `word` on a word boundary.
fn starts_word(text: &str, word: &str) -> bool {
  strip_word(text, word).is_some()
}

/// Strips one optional `SET` scope modifier.
fn strip_modifier(text: &str) -> Option<&str> {
  for word in ["SESSION", "LOCAL", "GLOBAL"] {
    if let Some(rest) = strip_word(text, word) {
      return Some(rest);
    }
  }
  None
}

/// Normalizes a `SET` target to a bare lowercase variable name.
fn normalize_target(raw: &str) -> String {
  let mut text = raw.trim();
  if let Some(rest) = text.strip_prefix("@@") {
    text = rest;
  }
  for prefix in ["session.", "local.", "global."] {
    if let Some(rest) = strip_prefix_ascii(text, prefix) {
      text = rest;
      break;
    }
  }
  text
    .trim_matches(|ch| ch == '`' || ch == '"')
    .to_ascii_lowercase()
}

/// Case-insensitive prefix strip over ASCII bytes.
fn strip_prefix_ascii<'a>(text: &'a str, prefix: &str) -> Option<&'a str> {
  let head = text.get(..prefix.len())?;
  head
    .eq_ignore_ascii_case(prefix)
    .then_some(&text[prefix.len()..])
}

/// Splits `text` on `sep` outside quotes and parentheses.
fn split_top_level(text: &str, sep: u8) -> Vec<&str> {
  let mut part_li = Vec::new();
  let mut start = 0_usize;
  let mut quote: Option<u8> = None;
  let mut depth = 0_u32;
  let mut escaped = false;
  for (idx, byte) in text.bytes().enumerate() {
    if escaped {
      escaped = false;
      continue;
    }
    match quote {
      Some(_) if byte == b'\\' => escaped = true,
      Some(q) if byte == q => quote = None,
      Some(_) => {}
      None => match byte {
        b'\'' | b'"' | b'`' => quote = Some(byte),
        b'(' => depth = depth.saturating_add(1),
        b')' => depth = depth.saturating_sub(1),
        _ if byte == sep && depth == 0 => {
          part_li.push(text[start..idx].trim());
          start = idx + 1;
        }
        _ => {}
      },
    }
  }
  part_li.push(text[start..].trim());
  part_li
}

/// Splits one assignment at the first top-level `=` or `:=`.
fn split_assign(part: &str) -> Option<(&str, &str)> {
  let raw = part.as_bytes();
  let mut quote: Option<u8> = None;
  let mut escaped = false;
  let mut idx = 0_usize;
  while idx < raw.len() {
    let byte = raw[idx];
    if escaped {
      escaped = false;
      idx += 1;
      continue;
    }
    match quote {
      Some(_) if byte == b'\\' => escaped = true,
      Some(q) if byte == q => quote = None,
      Some(_) => {}
      None => match byte {
        b'\'' | b'"' | b'`' => quote = Some(byte),
        b'=' => {
          let after = if raw.get(idx + 1) == Some(&b'=') {
            idx + 2
          } else {
            idx + 1
          };
          return Some((&part[..idx], &part[after..]));
        }
        b':' if raw.get(idx + 1) == Some(&b'=') => {
          return Some((&part[..idx], &part[idx + 2..]));
        }
        _ => {}
      },
    }
    idx += 1;
  }
  None
}

/// Validates one overlay index against its constant table.
fn overlay_index(value: u8, len: usize, name: &'static str) -> Result<u8> {
  if usize::from(value) < len {
    Ok(value)
  } else {
    Err(Error::Protocol(name))
  }
}

/// Bounds-checked overlay cursor.
struct Cur<'a> {
  /// Serialized bytes.
  raw: &'a [u8],
  /// Read offset.
  pos: usize,
}

impl<'a> Cur<'a> {
  /// Reads one byte.
  fn u8(&mut self) -> Result<u8> {
    let value = *self
      .raw
      .get(self.pos)
      .ok_or(Error::Protocol("truncated session overlay"))?;
    self.pos += 1;
    Ok(value)
  }

  /// Reads one little-endian `u16`.
  fn u16_le(&mut self) -> Result<u16> {
    let end = self.pos + 2;
    let raw = self
      .raw
      .get(self.pos..end)
      .ok_or(Error::Protocol("truncated session overlay"))?;
    self.pos = end;
    Ok(u16::from_le_bytes([raw[0], raw[1]]))
  }

  /// Reads one little-endian `u32`.
  fn u32_le(&mut self) -> Result<u32> {
    let end = self.pos + 4;
    let raw = self
      .raw
      .get(self.pos..end)
      .ok_or(Error::Protocol("truncated session overlay"))?;
    self.pos = end;
    Ok(u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]))
  }

  /// Reads one little-endian `u64`.
  fn u64_le(&mut self) -> Result<u64> {
    let end = self.pos + 8;
    let raw = self
      .raw
      .get(self.pos..end)
      .ok_or(Error::Protocol("truncated session overlay"))?;
    self.pos = end;
    Ok(u64::from_le_bytes([
      raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
    ]))
  }

  /// Borrows `len` bytes.
  fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self
      .pos
      .checked_add(len)
      .ok_or(Error::Protocol("session overlay overflow"))?;
    let raw = self
      .raw
      .get(self.pos..end)
      .ok_or(Error::Protocol("truncated session overlay"))?;
    self.pos = end;
    Ok(raw)
  }

  /// Rejects trailing bytes.
  fn finish(&self) -> Result<()> {
    if self.pos == self.raw.len() {
      Ok(())
    } else {
      Err(Error::Protocol("trailing session overlay bytes"))
    }
  }
}
