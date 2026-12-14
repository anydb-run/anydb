//! Active MariaDB session state: typed variables, four-level timeouts,
//! prepared statements and SaaS usage counters.

use core::time::Duration;
use std::{rc::Rc, time::Instant};

use anydb_base::{
  DatabaseId, EffectiveTimeout, EngineKind, TimeoutBudget, TimeoutCfg, UsageSlice, now_ms,
};
use anydb_engine_spi::{SessionIdentity, UsageSinkSpi};
use anydb_kv::{KvClient, TiKvClient};
use anydb_sql_dialect::{
  MariaDbDialect, MariaDbSqlMode, SQL_MODE_VAR, SessionVarStore, TXN_SETTING_VAR, TxnSetting,
  VarValue,
};
use anydb_sql_ir::{
  Ident, IrExpr, ObjectName, SetScope, SetStmt, SetValue, UnaryOp, VarAssignment,
};
use anydb_store::SqlTxn;
use anydb_usage::UsageSink;
use hio::sync::Mutex;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use crate::{
  engine::{COMMAND_SLEEP, MariaDbEngine, ProcessRow, SqlErr},
  error::{Error, Result},
};

/// Initial capacity of a dehydrated session overlay.
pub const OVERLAY_INITIAL_CAPACITY: usize = 112;
/// Hard ceiling of one dehydrated MariaDB session overlay.
pub const MAX_USERLAND_OVERLAY_BYTE: usize = 112;

pub(crate) mod binlog;
pub(crate) mod cursor;
pub(crate) mod overlay;
pub(crate) mod store;

pub use cursor::{Cursor, Prepared};
pub use store::{TIME_ZONE_LI, VAR_NAME_LI};

/// Active MariaDB session state independent of the transport.
pub struct MariaDbSession<B: KvClient = TiKvClient> {
  /// Authenticated identity resolved from `<prefix>_sys`.
  pub identity: SessionIdentity,
  /// Four-layer session variable store.
  pub var: SessionVarStore<MariaDbDialect>,
  /// Four-level effective timeouts.
  pub effective: EffectiveTimeout,
  /// Prepared statements keyed by statement id.
  pub prep: HashMap<u32, Prepared>,
  /// Open read-only cursors keyed by statement id.
  pub cursor: HashMap<u32, Cursor>,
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
  pub engine: Option<Rc<MariaDbEngine<B>>>,
  /// Active storage transaction for the session.
  pub txn: Option<Rc<Mutex<SqlTxn<B>>>>,
  /// `LAST_INSERT_ID()` of the most recent statement.
  pub last_insert_id: u64,
  /// `affected_row_cnt` of the most recent statement.
  pub affected_row_cnt: u64,
  /// Peer host of the connection, when the transport exposes one.
  pub peer_host: Option<LocalHipStr<'static>>,
  /// Driver connection identifier; zero before `conn_started`.
  pub connection_id: u64,
}

impl MariaDbSession<TiKvClient> {
  /// Creates a zeroed session over the default backend.
  #[must_use]
  pub fn new(identity: SessionIdentity, node_id: u64, usage_sink: Option<UsageSink>) -> Self {
    Self::with_backend(identity, node_id, usage_sink)
  }
}

impl<B: KvClient> MariaDbSession<B> {
  /// Creates a zeroed session with default variables.
  #[must_use]
  pub fn with_backend(
    identity: SessionIdentity,
    node_id: u64,
    usage_sink: Option<UsageSink>,
  ) -> Self {
    let var = store::default_store(identity.tenant_id, identity.db_id);
    let effective = resolve_timeout(&var, &identity);
    let mut usage = UsageSlice::new(
      EngineKind::MariaDb,
      node_id,
      identity.tenant_id,
      identity.db_id,
      identity.role_id,
    );
    usage.window_start_ms = now_ms();
    let mut session = Self {
      identity,
      var,
      effective,
      prep: HashMap::new(),
      cursor: HashMap::new(),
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
    };
    binlog::seed_globals(&mut session);
    session
  }

  /// Whether the session rests at a clean dehydration boundary.
  #[inline]
  #[must_use]
  pub fn is_clean_idle(&self) -> bool {
    !self.in_txn
      && self.txn.is_none()
      && self.cursor.values().all(|cursor| cursor.row_li.is_empty())
  }

  /// Borrows the shared storage engine of the owning listener.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] when the listener never attached an engine.
  pub fn engine(&self) -> Result<Rc<MariaDbEngine<B>>> {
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

  /// Whether the session runs in autocommit mode.
  #[inline]
  #[must_use]
  pub fn autocommit(&self) -> bool {
    store::var_bool(&self.var, "autocommit")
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

  /// Applies one parsed `SET` statement to the typed session store.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] or [`Error::Sql`] for an unknown variable or
  /// a value that does not fit the target variable.
  pub fn apply_set(&mut self, set: &SetStmt) -> Result<()> {
    if set.reset_all {
      self.var = store::default_store(self.identity.tenant_id, self.identity.db_id);
      self.recompute_timeout();
      return Ok(());
    }
    let mut timeout_changed = false;
    for assignment in &set.assignment_li {
      timeout_changed |= self.apply_assignment(set.scope, assignment)?;
    }
    if timeout_changed {
      self.recompute_timeout();
    }
    Ok(())
  }

  /// Applies one typed assignment and reports whether it changed the deadline.
  fn apply_assignment(
    &mut self,
    default_scope: SetScope,
    assignment: &VarAssignment,
  ) -> Result<bool> {
    let (scope, target) = assignment_target(default_scope, &assignment.name);
    if let Some(key) = user_var_key(&target) {
      match &assignment.value {
        SetValue::Expr(expr) => self.var.set_session(&key, var_value(expr)?),
        SetValue::Default | SetValue::Reset => self.var.reset_session(&key),
      }
      return Ok(false);
    }
    let key = store::normalize_system_name(&target).ok_or_else(|| unknown_variable(&target))?;
    let value = match &assignment.value {
      SetValue::Expr(expr) => var_value(expr)?,
      SetValue::Default | SetValue::Reset => {
        if is_txn_key(&key) {
          self.write_txn(scope, TxnSetting::new());
        } else if let Some(value) = store::default_var_value(&key) {
          self.write_value(scope, &key, value);
        } else {
          return Err(unknown_variable(&key));
        }
        return Ok(key == "max_execution_time");
      }
    };
    self.apply_value(scope, &key, value)
  }

  /// Applies one evaluated value to its target variable.
  fn apply_value(&mut self, scope: SetScope, key: &str, value: VarValue) -> Result<bool> {
    match key {
      "autocommit" => self.write_value(scope, key, VarValue::Bool(bool_of(&value)?)),
      "sql_mode" => {
        let text = store::value_text(&value);
        let (mode, _) = MariaDbSqlMode::parse(&text);
        self.write_value(scope, SQL_MODE_VAR, VarValue::SqlMode(mode));
      }
      "transaction_isolation" | "tx_isolation" => {
        let text = store::value_text(&value);
        let isolation =
          store::parse_isolation(&text).ok_or(Error::Protocol("unknown isolation level"))?;
        let mut setting = store::txn_setting(&self.var);
        setting.isolation = isolation;
        self.write_txn(scope, setting);
      }
      "transaction_read_only" => {
        let mut setting = store::txn_setting(&self.var);
        setting.read_only = bool_of(&value)?;
        self.write_txn(scope, setting);
      }
      "character_set_client" | "character_set_connection" | "character_set_results" => {
        let text = store::value_text(&value);
        store::charset_index(&text).ok_or(Error::Protocol("unknown character set"))?;
        self.write_value(scope, key, VarValue::Text(text));
      }
      "collation_connection" | "collation_server" => {
        let text = store::value_text(&value);
        store::collation_index(&text).ok_or(Error::Protocol("unknown collation"))?;
        self.write_value(scope, key, VarValue::Text(text));
      }
      "time_zone" => {
        let text = store::value_text(&value);
        store::time_zone_index(&text).ok_or(Error::Protocol("unknown time zone"))?;
        self.write_value(scope, key, VarValue::Text(text));
      }
      "init_connect" | "lc_messages" => {
        let text = store::value_text(&value);
        self.write_value(scope, key, VarValue::Text(text));
      }
      "max_execution_time" => {
        let value = int_of(&value)?;
        self.write_value(scope, key, VarValue::Int(value));
        return Ok(true);
      }
      "long_query_time" => {
        let secs = store::value_text(&value)
          .trim()
          .parse::<f64>()
          .map_err(|_| Error::Protocol("invalid long_query_time"))?;
        self.write_value(scope, key, VarValue::Text(format!("{secs:.6}")));
      }
      "interactive_timeout"
      | "wait_timeout"
      | "net_write_timeout"
      | "net_read_timeout"
      | "max_allowed_packet"
      | "lower_case_table_names" => {
        let value = int_of(&value)?;
        self.write_value(scope, key, VarValue::Int(value));
      }
      "sql_auto_is_null" => self.write_value(scope, key, VarValue::Bool(bool_of(&value)?)),
      _ => return Err(unknown_variable(key)),
    }
    Ok(false)
  }

  /// Writes one value into the requested layer.
  fn write_value(&mut self, scope: SetScope, key: &str, value: VarValue) {
    match scope {
      SetScope::Global => self.var.set_global(key, value),
      SetScope::Session | SetScope::Local => self.var.set_session(key, value),
    }
  }

  /// Writes the portable transaction settings into the requested layer.
  fn write_txn(&mut self, scope: SetScope, setting: TxnSetting) {
    self.write_value(scope, TXN_SETTING_VAR, VarValue::Txn(setting));
  }

  /// Restores default variables and drops every prepared statement.
  pub fn reset(&mut self) {
    self.var = store::default_store(self.identity.tenant_id, self.identity.db_id);
    binlog::seed_globals(self);
    self.prep.clear();
    self.cursor.clear();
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

  /// Drops the mutable state already captured by an overlay.
  pub fn clear_dehydrated(&mut self) {
    self.var = store::default_store(self.identity.tenant_id, self.identity.db_id);
    binlog::seed_globals(self);
    self.prep.clear();
    self.cursor.clear();
    self.recompute_timeout();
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
    self.cursor.remove(&id);
  }

  /// Resets the bound parameter types of one prepared statement.
  #[inline]
  pub fn reset_prepared(&mut self, id: u32) {
    if let Some(entry) = self.prep.get_mut(&id) {
      entry.param_type.clear();
    }
    self.cursor.remove(&id);
  }

  /// Registers this session in the listener process registry.
  ///
  /// Returns whether the connection identifier is new, so a resumed park
  /// refreshes its row without inflating the connection counters.
  pub fn register_process(&self) -> bool {
    let Some(engine) = self.engine.as_ref() else {
      return false;
    };
    engine.process_register(ProcessRow {
      conn_id: self.connection_id,
      user: self.identity.role_name.as_str().to_owned(),
      host: self.peer_host.as_deref().unwrap_or("%").to_owned(),
      db: self.database().to_owned(),
      command: COMMAND_SLEEP,
      state: None,
      info: None,
      state_at: Instant::now(),
    })
  }

  /// Removes this session from the process registry.
  pub fn unregister_process(&self) {
    if let Some(engine) = self.engine.as_ref() {
      engine.process_unregister(self.connection_id);
    }
  }

  /// Marks this session as running one command.
  pub fn process_begin(&self, command: &'static str, info: Option<String>) {
    if let Some(engine) = self.engine.as_ref() {
      engine.process_begin(self.connection_id, self.database(), command, info);
    }
  }

  /// Marks this session idle after its command finished.
  pub fn process_end(&self) {
    if let Some(engine) = self.engine.as_ref() {
      engine.process_end(self.connection_id);
    }
  }

  /// Counts one client that dropped the transport without `COM_QUIT`.
  pub fn record_aborted_client(&self) {
    if let Some(engine) = self.engine.as_ref() {
      engine.status().inc_aborted_client();
    }
  }

  /// Counts one statement whose runtime exceeded `long_query_time`.
  pub fn record_slow_query(&self) {
    if let Some(engine) = self.engine.as_ref() {
      engine.status().inc_slow_query();
    }
  }

  /// Effective `long_query_time` of this session, in seconds.
  #[must_use]
  pub fn long_query_secs(&self) -> f64 {
    store::var_text(&self.var, "long_query_time").map_or(DEFAULT_LONG_QUERY_SECS, |text| {
      text.trim().parse().unwrap_or(DEFAULT_LONG_QUERY_SECS)
    })
  }
}

/// Default `long_query_time` of a fresh session, in seconds.
const DEFAULT_LONG_QUERY_SECS: f64 = 10.0;

/// Resolves the four-level timeout clamp of one identity.
fn resolve_timeout(
  var: &SessionVarStore<MariaDbDialect>,
  identity: &SessionIdentity,
) -> EffectiveTimeout {
  let session = TimeoutCfg {
    statement_ms: store::var_u64(var, "max_execution_time"),
    ..TimeoutCfg::default()
  };
  EffectiveTimeout::resolve(
    session,
    identity.tenant_ceiling,
    identity.db_ceiling,
    identity.role_ceiling,
  )
}

/// Splits an assignment target into its write layer and bare name.
fn assignment_target(default_scope: SetScope, name: &ObjectName) -> (SetScope, String) {
  let first = name.part_li.first().map(Ident::as_str).unwrap_or("");
  if first.eq_ignore_ascii_case("@@global") {
    return (SetScope::Global, rest_name(name));
  }
  if first.eq_ignore_ascii_case("@@session") || first.eq_ignore_ascii_case("@@local") {
    return (SetScope::Session, rest_name(name));
  }
  if first == "@@" {
    return (default_scope, rest_name(name));
  }
  (default_scope, name.to_dotted())
}

/// Joins every name part after the first.
fn rest_name(name: &ObjectName) -> String {
  ObjectName::new(name.part_li.iter().skip(1).cloned().collect()).to_dotted()
}

/// User-variable key of one assignment target, including the `@` prefix.
fn user_var_key(target: &str) -> Option<String> {
  (target.starts_with('@') && !target.starts_with("@@")).then(|| target.to_ascii_lowercase())
}

/// Whether `key` names one of the portable transaction settings.
fn is_txn_key(key: &str) -> bool {
  matches!(
    key,
    "transaction_isolation" | "tx_isolation" | "transaction_read_only"
  )
}

/// Builds the native `ER_UNKNOWN_SYSTEM_VARIABLE` failure.
fn unknown_variable(name: &str) -> Error {
  Error::from(SqlErr::new(
    1193,
    "HY000",
    format!("Unknown system variable '{name}'"),
  ))
}

/// Evaluates one `SET` right-hand expression into a typed value.
fn var_value(expr: &IrExpr) -> Result<VarValue> {
  match expr {
    IrExpr::Null => Ok(VarValue::Text(String::new())),
    IrExpr::Bool(value) => Ok(VarValue::Bool(*value)),
    IrExpr::Int(value) => i64::try_from(*value)
      .map(VarValue::Int)
      .map_err(|_| Error::Protocol("SET value exceeds the signed range")),
    IrExpr::Uint(value) => i64::try_from(*value)
      .map(VarValue::Int)
      .map_err(|_| Error::Protocol("SET value exceeds the signed range")),
    IrExpr::Float(value) => Ok(VarValue::Float(*value)),
    IrExpr::Numeric(value) => Ok(VarValue::Text(value.to_string())),
    IrExpr::Text(value) => Ok(VarValue::Text(value.to_string())),
    IrExpr::Unary {
      op: UnaryOp::Minus,
      expr,
    } => match var_value(expr)? {
      VarValue::Int(value) => Ok(VarValue::Int(-value)),
      VarValue::Float(value) => Ok(VarValue::Float(-value)),
      _ => Err(Error::Protocol("unsupported SET negation")),
    },
    IrExpr::Column { qualifier_li, name } if qualifier_li.is_empty() => {
      match name.as_str().to_ascii_lowercase().as_str() {
        "on" | "true" => Ok(VarValue::Bool(true)),
        "off" | "false" => Ok(VarValue::Bool(false)),
        _ => Err(Error::Protocol("unsupported SET value")),
      }
    }
    _ => Err(Error::Protocol("unsupported SET value")),
  }
}

/// Reads one typed value as a boolean.
fn bool_of(value: &VarValue) -> Result<bool> {
  match value {
    VarValue::Bool(flag) => Ok(*flag),
    VarValue::Int(int) => Ok(*int != 0),
    VarValue::Text(text) => parse_bool_text(text).ok_or(Error::Protocol("invalid boolean value")),
    _ => Err(Error::Protocol("invalid boolean value")),
  }
}

/// Reads one typed value as a signed integer.
fn int_of(value: &VarValue) -> Result<i64> {
  match value {
    VarValue::Int(int) => Ok(*int),
    VarValue::Bool(flag) => Ok(i64::from(*flag)),
    VarValue::Text(text) => text
      .parse::<i64>()
      .map_err(|_| Error::Protocol("invalid integer value")),
    _ => Err(Error::Protocol("invalid integer value")),
  }
}

/// Parses one textual boolean.
fn parse_bool_text(raw: &str) -> Option<bool> {
  let text = raw.trim_matches(|ch| ch == '\'' || ch == '"');
  if text == "1" || text.eq_ignore_ascii_case("on") || text.eq_ignore_ascii_case("true") {
    return Some(true);
  }
  if text == "0" || text.eq_ignore_ascii_case("off") || text.eq_ignore_ascii_case("false") {
    return Some(false);
  }
  None
}
