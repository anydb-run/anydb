//! Four-layer session variable store shared by every dialect.
//!
//! A value resolves from the transaction-local layer first, then the session
//! layer, the org/database layer and finally the server-wide layer. The
//! transaction-local layer reproduces PostgreSQL `SET LOCAL` semantics:
//!
//! - `SET LOCAL` writes the transaction layer and is discarded on both `COMMIT`
//!   and `ROLLBACK`;
//! - a plain `SET` inside a transaction is undone when that transaction rolls
//!   back, including changes made after a savepoint;
//! - `ROLLBACK TO SAVEPOINT` restores the layers as they were when the
//!   savepoint was established;
//! - `RELEASE SAVEPOINT` keeps the effects and only forgets the savepoint.

use core::{error::Error as CoreError, fmt, marker::PhantomData};
use std::{
  borrow::Cow,
  collections::{BTreeMap, BTreeSet},
};

use anydb_base::{DatabaseId, OrgId};

use crate::{mariadb_mode::MariaDbSqlMode, policy::DivByZeroMode, trait_def::SqlDialect};

/// Typed value of one session variable.
#[derive(Debug, Clone, PartialEq)]
pub enum VarValue {
  /// Boolean setting.
  Bool(bool),
  /// Integer setting.
  Int(i64),
  /// Floating-point setting.
  Float(f64),
  /// Text setting.
  Text(String),
  /// Ordered text list such as `search_path`.
  TextList(Vec<String>),
  /// MariaDB `sql_mode` bitset, kept typed to avoid re-parsing text.
  SqlMode(MariaDbSqlMode),
  /// Portable transaction settings rebuilt into a storage configuration.
  Txn(TxnSetting),
}

impl VarValue {
  /// Borrows the value as text.
  pub fn as_str(&self) -> Option<&str> {
    match self {
      Self::Text(text) => Some(text),
      _ => None,
    }
  }

  /// Reads the value as a boolean.
  pub const fn as_bool(&self) -> Option<bool> {
    match self {
      Self::Bool(value) => Some(*value),
      _ => None,
    }
  }

  /// Reads the value as an integer.
  pub const fn as_i64(&self) -> Option<i64> {
    match self {
      Self::Int(value) => Some(*value),
      _ => None,
    }
  }

  /// Reads the value as a floating-point number.
  pub const fn as_f64(&self) -> Option<f64> {
    match self {
      Self::Float(value) => Some(*value),
      _ => None,
    }
  }

  /// Reads the value as portable transaction settings.
  pub fn as_txn(&self) -> Option<&TxnSetting> {
    match self {
      Self::Txn(setting) => Some(setting),
      _ => None,
    }
  }
}

impl From<bool> for VarValue {
  fn from(value: bool) -> Self {
    Self::Bool(value)
  }
}

impl From<i64> for VarValue {
  fn from(value: i64) -> Self {
    Self::Int(value)
  }
}

impl From<f64> for VarValue {
  fn from(value: f64) -> Self {
    Self::Float(value)
  }
}

impl From<&str> for VarValue {
  fn from(value: &str) -> Self {
    Self::Text(value.to_owned())
  }
}

impl From<String> for VarValue {
  fn from(value: String) -> Self {
    Self::Text(value)
  }
}

impl From<MariaDbSqlMode> for VarValue {
  fn from(value: MariaDbSqlMode) -> Self {
    Self::SqlMode(value)
  }
}

impl From<TxnSetting> for VarValue {
  fn from(value: TxnSetting) -> Self {
    Self::Txn(value)
  }
}

/// Transaction isolation requested by the session layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TxnIsolation {
  /// Each statement sees the latest committed snapshot.
  ReadCommitted,
  /// One snapshot per transaction (the default).
  #[default]
  RepeatableRead,
  /// Distributed serializable snapshot isolation.
  Serializable,
  /// Defer to the storage default.
  Default,
}

/// Portable transaction settings a session layer carries.
///
/// The storage crate owns the full configuration; this is the subset a session
/// can change through `SET TRANSACTION` and `SET lock_wait_timeout`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TxnSetting {
  /// Requested isolation level.
  pub isolation: TxnIsolation,
  /// Whether the transaction rejects writes.
  pub read_only: bool,
  /// Lock-wait bound in milliseconds; zero disables it.
  pub lock_wait_ms: u64,
}

impl TxnSetting {
  /// Repeatable-read, read-write defaults.
  pub const fn new() -> Self {
    Self {
      isolation: TxnIsolation::RepeatableRead,
      read_only: false,
      lock_wait_ms: 0,
    }
  }

  /// Replaces the isolation level.
  #[must_use]
  pub const fn with_isolation(mut self, isolation: TxnIsolation) -> Self {
    self.isolation = isolation;
    self
  }

  /// Replaces the read-only flag.
  #[must_use]
  pub const fn with_read_only(mut self, read_only: bool) -> Self {
    self.read_only = read_only;
    self
  }

  /// Replaces the lock-wait bound.
  #[must_use]
  pub const fn with_lock_wait_ms(mut self, lock_wait_ms: u64) -> Self {
    self.lock_wait_ms = lock_wait_ms;
    self
  }
}

/// One previous value restored when a transaction undoes the change.
#[derive(Debug, Clone)]
enum Undo {
  /// A session-layer write.
  Session(String, Option<VarValue>),
  /// A transaction-local write.
  Local(String, Option<VarValue>),
  /// Presence of a local-reset tombstone before the change.
  LocalReset(String, bool),
}

/// Normalizes one variable name to the ASCII lowercase catalog form.
///
/// PostgreSQL folds unquoted GUC names to lowercase, so `TimeZone` and
/// `timezone` must resolve through the same layer entry.
#[inline]
fn norm_key(key: &str) -> Cow<'_, str> {
  if key.bytes().any(|byte| byte.is_ascii_uppercase()) {
    Cow::Owned(key.to_ascii_lowercase())
  } else {
    Cow::Borrowed(key)
  }
}

/// Text value that names a `sql_mode` flag this build does not model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownSqlMode(String);

impl fmt::Display for UnknownSqlMode {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "unknown sql_mode flag `{}`", self.0)
  }
}

impl CoreError for UnknownSqlMode {}

impl UnknownSqlMode {
  /// Offending flag name as written by the client.
  pub fn name(&self) -> &str {
    &self.0
  }
}

/// Parses a comma-separated `sql_mode` string and fails on the first unknown flag.
fn parse_sql_mode_str(raw: &str) -> Result<MariaDbSqlMode, UnknownSqlMode> {
  let (mode, unknown_li) = MariaDbSqlMode::parse(raw);
  if let Some(name) = unknown_li.first() {
    return Err(UnknownSqlMode((*name).to_owned()));
  }
  Ok(mode)
}

/// Name of the typed MariaDB mode variable.
pub const SQL_MODE_VAR: &str = "sql_mode";
/// Name of the typed transaction-setting variable.
pub const TXN_SETTING_VAR: &str = "transaction_setting";

/// Four-layer session variable store for dialect `D`.
#[derive(Debug)]
pub struct SessionVarStore<D: SqlDialect> {
  org_id: OrgId,
  db_id: DatabaseId,
  global: BTreeMap<String, VarValue>,
  scope: BTreeMap<String, VarValue>,
  session: BTreeMap<String, VarValue>,
  local: BTreeMap<String, VarValue>,
  /// Keys reset by `SET LOCAL ... TO DEFAULT` for the current transaction.
  ///
  /// A tombstone hides both the local and the session layer so the default
  /// (`scope`/`global`) wins without destroying the session value on commit.
  local_reset: BTreeSet<String>,
  undo_li: Vec<Undo>,
  savepoint_li: Vec<(String, usize)>,
  txn_active: bool,
  dialect: PhantomData<D>,
}

impl<D: SqlDialect> Default for SessionVarStore<D> {
  fn default() -> Self {
    Self::new(OrgId(0), DatabaseId(0))
  }
}

impl<D: SqlDialect> Clone for SessionVarStore<D> {
  fn clone(&self) -> Self {
    Self {
      org_id: self.org_id,
      db_id: self.db_id,
      global: self.global.clone(),
      scope: self.scope.clone(),
      session: self.session.clone(),
      local: self.local.clone(),
      local_reset: self.local_reset.clone(),
      undo_li: self.undo_li.clone(),
      savepoint_li: self.savepoint_li.clone(),
      txn_active: self.txn_active,
      dialect: PhantomData,
    }
  }
}

impl<D: SqlDialect> SessionVarStore<D> {
  /// Builds an empty store for one org/database scope.
  pub fn new(org_id: OrgId, db_id: DatabaseId) -> Self {
    Self {
      org_id,
      db_id,
      global: BTreeMap::new(),
      scope: BTreeMap::new(),
      session: BTreeMap::new(),
      local: BTreeMap::new(),
      local_reset: BTreeSet::new(),
      undo_li: Vec::new(),
      savepoint_li: Vec::new(),
      txn_active: false,
      dialect: PhantomData,
    }
  }

  /// Org of the org/database layer.
  #[inline]
  pub const fn org_id(&self) -> OrgId {
    self.org_id
  }

  /// Database of the org/database layer.
  #[inline]
  pub const fn db_id(&self) -> DatabaseId {
    self.db_id
  }

  /// Whether a transaction layer is open.
  #[inline]
  pub const fn in_txn(&self) -> bool {
    self.txn_active
  }

  /// Rebinds the org/database layer, discarding a previous scope.
  pub fn bind_scope(&mut self, org_id: OrgId, db_id: DatabaseId) {
    if (org_id, db_id) != (self.org_id, self.db_id) {
      self.org_id = org_id;
      self.db_id = db_id;
      self.scope.clear();
    }
  }

  /// Resolves one variable through all four layers.
  ///
  /// A local-reset tombstone hides the local and session layers for the rest of
  /// the transaction, so `SET LOCAL x TO DEFAULT` cannot leak a session value
  /// that was set before the transaction started.
  pub fn get(&self, key: &str) -> Option<&VarValue> {
    let key = norm_key(key);
    if self.local_reset.contains(key.as_ref()) {
      return self
        .scope
        .get(key.as_ref())
        .or_else(|| self.global.get(key.as_ref()));
    }
    self
      .local
      .get(key.as_ref())
      .or_else(|| self.session.get(key.as_ref()))
      .or_else(|| self.scope.get(key.as_ref()))
      .or_else(|| self.global.get(key.as_ref()))
  }

  /// Resolves one variable as text.
  pub fn get_str(&self, key: &str) -> Option<&str> {
    self.get(key).and_then(VarValue::as_str)
  }

  /// Writes the server-wide layer.
  pub fn set_global(&mut self, key: &str, value: impl Into<VarValue>) {
    self.global.insert(norm_key(key).into_owned(), value.into());
  }

  /// Writes the org/database layer.
  pub fn set_scope(&mut self, key: &str, value: impl Into<VarValue>) {
    self.scope.insert(norm_key(key).into_owned(), value.into());
  }

  /// Writes the session layer, recording an undo entry inside a transaction.
  ///
  /// A session-level write supersedes an earlier `SET LOCAL` on the same key,
  /// matching PostgreSQL where the newer `SET` wins for the rest of the
  /// transaction.
  pub fn set_session(&mut self, key: &str, value: impl Into<VarValue>) {
    let key = norm_key(key).into_owned();
    if self.txn_active {
      self.record_undo(Undo::Session(key.clone(), self.session.get(&key).cloned()));
      if let Some(old) = self.local.remove(&key) {
        self.record_undo(Undo::Local(key.clone(), Some(old)));
      }
    }
    self.clear_reset_tombstone(&key);
    self.session.insert(key, value.into());
  }

  /// Writes the transaction-local layer.
  ///
  /// Returns `false` without changing anything when no transaction is open:
  /// PostgreSQL only warns about `SET LOCAL` outside a transaction.
  pub fn set_local(&mut self, key: &str, value: impl Into<VarValue>) -> bool {
    if !self.txn_active {
      return false;
    }
    let key = norm_key(key).into_owned();
    self.record_undo(Undo::Local(key.clone(), self.local.get(&key).cloned()));
    self.clear_reset_tombstone(&key);
    self.local.insert(key, value.into());
    true
  }

  /// Resets one key to its default for the rest of the transaction.
  ///
  /// `SET LOCAL x TO DEFAULT` and `set_config('x', NULL, true)` use this form.
  /// A tombstone hides both the local and the session layer, so a session value
  /// written before `BEGIN` never leaks into the transaction; on commit the
  /// tombstone is discarded and the session value is visible again.
  pub fn reset_local(&mut self, key: &str) -> bool {
    if !self.txn_active {
      return false;
    }
    let key = norm_key(key).into_owned();
    let old = self.local.remove(&key);
    self.record_undo(Undo::Local(key.clone(), old));
    let was_present = self.local_reset.contains(&key);
    if !was_present {
      self.local_reset.insert(key.clone());
    }
    self.record_undo(Undo::LocalReset(key, was_present));
    true
  }

  /// Removes one session value so resolution falls back to lower layers.
  ///
  /// A reset is a session-level default, so it also clears a pending
  /// `SET LOCAL` and its tombstone on the same key; otherwise a local value or
  /// tombstone would keep shadowing the reset for the rest of the transaction.
  pub fn reset_session(&mut self, key: &str) {
    let key = norm_key(key).into_owned();
    if self.txn_active {
      self.record_undo(Undo::Session(key.clone(), self.session.get(&key).cloned()));
      if let Some(old) = self.local.remove(&key) {
        self.record_undo(Undo::Local(key.clone(), Some(old)));
      }
    }
    self.clear_reset_tombstone(&key);
    self.session.remove(&key);
  }

  /// Opens the transaction-local layer and clears any stale local value.
  ///
  /// A nested `BEGIN` is a no-op: clearing the undo and savepoint stacks here
  /// would destroy the outer transaction's rollback history.
  pub fn begin_txn(&mut self) {
    if self.txn_active {
      return;
    }
    self.local.clear();
    self.local_reset.clear();
    self.undo_li.clear();
    self.savepoint_li.clear();
    self.txn_active = true;
  }

  /// Closes the transaction layer.
  ///
  /// `commit == false` restores every session write made inside the
  /// transaction and discards the local layer; `commit == true` keeps the
  /// session writes. `SET LOCAL` values never survive either outcome.
  pub fn end_txn(&mut self, commit: bool) {
    if !commit {
      while let Some(undo) = self.undo_li.pop() {
        self.restore(undo);
      }
    }
    self.local.clear();
    self.local_reset.clear();
    self.undo_li.clear();
    self.savepoint_li.clear();
    self.txn_active = false;
  }

  /// Establishes a savepoint, returning `false` outside a transaction.
  pub fn savepoint(&mut self, name: &str) -> bool {
    if !self.txn_active {
      return false;
    }
    self
      .savepoint_li
      .push((name.to_owned(), self.undo_li.len()));
    true
  }

  /// Rolls back to the named savepoint, keeping it valid.
  ///
  /// Returns `false` when the name is unknown or no transaction is open.
  pub fn rollback_to(&mut self, name: &str) -> bool {
    let Some(pos) = self.savepoint_index(name) else {
      return false;
    };
    let mark = self.savepoint_li[pos].1;
    while self.undo_li.len() > mark {
      if let Some(undo) = self.undo_li.pop() {
        self.restore(undo);
      }
    }
    self.savepoint_li.truncate(pos + 1);
    true
  }

  /// Forgets the named savepoint and every later one, keeping the effects.
  pub fn release_savepoint(&mut self, name: &str) -> bool {
    let Some(pos) = self.savepoint_index(name) else {
      return false;
    };
    self.savepoint_li.truncate(pos);
    true
  }

  /// Typed MariaDB `sql_mode` resolved through every layer.
  ///
  /// Text values are parsed on demand; a typed value set by
  /// [`SessionVarStore::set_sql_mode`] is returned directly. Returns an error
  /// if a text or text-list entry names an unmodelled flag.
  pub fn sql_mode(&self) -> Result<Option<MariaDbSqlMode>, UnknownSqlMode> {
    let Some(value) = self.get(SQL_MODE_VAR) else {
      return Ok(None);
    };
    match value {
      VarValue::SqlMode(mode) => Ok(Some(*mode)),
      VarValue::Text(text) => parse_sql_mode_str(text).map(Some),
      VarValue::TextList(part_li) => {
        let mut mode = MariaDbSqlMode::EMPTY;
        for part in part_li {
          let name = part.trim();
          if name.is_empty() {
            continue;
          }
          let flag =
            MariaDbSqlMode::from_name(name).ok_or_else(|| UnknownSqlMode(name.to_owned()))?;
          mode = mode.union(flag);
        }
        Ok(Some(mode))
      }
      _ => Ok(None),
    }
  }

  /// Writes the typed MariaDB `sql_mode` to the session layer.
  pub fn set_sql_mode(&mut self, mode: MariaDbSqlMode) {
    self.set_session(SQL_MODE_VAR, mode);
  }

  /// Parses comma-separated `sql_mode` text and writes it to the session layer.
  ///
  /// A name outside the modelled flag set is rejected instead of being
  /// silently dropped, so `SET sql_mode` cannot turn into a partial mode.
  pub fn set_sql_mode_text(&mut self, raw: &str) -> Result<MariaDbSqlMode, UnknownSqlMode> {
    let mode = parse_sql_mode_str(raw)?;
    self.set_sql_mode(mode);
    Ok(mode)
  }

  /// Division-by-zero policy under the current `sql_mode`.
  ///
  /// A store without a `sql_mode` keeps the dialect default.
  pub fn div_by_zero_mode(&self) -> Result<DivByZeroMode, UnknownSqlMode> {
    Ok(
      self
        .sql_mode()?
        .map_or(D::DIV_BY_ZERO, MariaDbSqlMode::div_by_zero_mode),
    )
  }

  /// Portable transaction settings resolved through every layer.
  pub fn txn_setting(&self) -> Option<&TxnSetting> {
    self.get(TXN_SETTING_VAR)?.as_txn()
  }

  /// Writes portable transaction settings to the transaction-local layer.
  ///
  /// `SET TRANSACTION` only applies to the current transaction, so it must not
  /// overwrite the persistent session default. Returns `false` outside a
  /// transaction.
  pub fn set_txn_setting(&mut self, setting: TxnSetting) -> bool {
    self.set_local(TXN_SETTING_VAR, setting)
  }

  /// Writes the persistent session default for portable transaction settings.
  pub fn set_txn_default(&mut self, setting: TxnSetting) {
    self.set_session(TXN_SETTING_VAR, setting);
  }

  /// Effective variables after layer resolution, ordered by name.
  pub fn visible_li(&self) -> Vec<(&str, &VarValue)> {
    let mut merged: BTreeMap<&str, &VarValue> = BTreeMap::new();
    for (key, value) in &self.global {
      merged.insert(key.as_str(), value);
    }
    for (key, value) in &self.scope {
      merged.insert(key.as_str(), value);
    }
    for (key, value) in &self.session {
      // A local-reset tombstone hides the session value, not the default.
      if !self.local_reset.contains(key) {
        merged.insert(key.as_str(), value);
      }
    }
    for (key, value) in &self.local {
      merged.insert(key.as_str(), value);
    }
    merged.into_iter().collect()
  }

  /// Number of savepoints currently open.
  #[inline]
  pub fn savepoint_cnt(&self) -> usize {
    self.savepoint_li.len()
  }

  /// Records one undo entry; only called while a transaction is open.
  fn record_undo(&mut self, undo: Undo) {
    self.undo_li.push(undo);
  }

  /// Clears one local-reset tombstone, recording the previous presence inside
  /// a transaction so a savepoint rollback restores it.
  fn clear_reset_tombstone(&mut self, key: &str) {
    let was_present = self.local_reset.remove(key);
    if self.txn_active && was_present {
      self.record_undo(Undo::LocalReset(key.to_owned(), true));
    }
  }

  /// Restores one undo entry into its layer.
  fn restore(&mut self, undo: Undo) {
    match undo {
      Undo::Session(key, old) => match old {
        Some(value) => {
          self.session.insert(key, value);
        }
        None => {
          self.session.remove(&key);
        }
      },
      Undo::Local(key, old) => match old {
        Some(value) => {
          self.local.insert(key, value);
        }
        None => {
          self.local.remove(&key);
        }
      },
      Undo::LocalReset(key, was_present) => {
        if was_present {
          self.local_reset.insert(key);
        } else {
          self.local_reset.remove(&key);
        }
      }
    }
  }

  /// Position of the most recent savepoint with `name`.
  fn savepoint_index(&self, name: &str) -> Option<usize> {
    self
      .savepoint_li
      .iter()
      .rposition(|(saved, _)| saved == name)
  }
}
