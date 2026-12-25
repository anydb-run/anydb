//! Secondary O(k) invalidation indexes and tenant-isolated scope fences for [`CatalogCache`].

use std::{
  cell::Cell,
  hash::{Hash, Hasher},
};

use anydb_base::{BoundedLru, TableId};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet};

use crate::model::TableKey;

/// Per-schema scope key `(org_id, db_id, schema_id)`.
pub(super) type NameScope = (u64, u64, u64);
/// Per-table-in-db scope key `(org_id, db_id, table_id)`.
type TableScope = (u64, u64, u64);
/// Per-table-in-schema scope key `(org_id, db_id, schema_id, table_id)`.
type TableSchemaScope = (u64, u64, u64, u64);

/// Key inside the bounded table-name hint LRU.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct NameKey {
  pub(super) org_id: u64,
  pub(super) db_id: u64,
  pub(super) schema_id: u64,
  pub(super) name: LocalHipStr<'static>,
}

impl NameKey {
  #[inline]
  pub(super) fn new(org_id: u64, db_id: u64, schema_id: u64, name: &str) -> Self {
    Self {
      org_id,
      db_id,
      schema_id,
      name: LocalHipStr::from(name),
    }
  }
}

impl Hash for NameKey {
  #[inline]
  fn hash<H: Hasher>(&self, state: &mut H) {
    (self.org_id, self.db_id, self.schema_id, self.name.as_str()).hash(state);
  }
}

/// Secondary indexes mapping org/db/schema/table scopes to resident `TableKey`s.
#[derive(Default)]
pub(super) struct EntryIndex {
  org: HashMap<u64, HashSet<TableKey>>,
  db: HashMap<(u64, u64), HashSet<TableKey>>,
  schema: HashMap<NameScope, HashSet<TableKey>>,
  table: HashMap<TableScope, HashSet<TableKey>>,
}

impl EntryIndex {
  pub(super) fn track(&mut self, key: TableKey) {
    self.org.entry(key.org_id).or_default().insert(key);
    self
      .db
      .entry((key.org_id, key.db_id))
      .or_default()
      .insert(key);
    self
      .schema
      .entry((key.org_id, key.db_id, key.schema_id))
      .or_default()
      .insert(key);
    self
      .table
      .entry((key.org_id, key.db_id, key.table_id))
      .or_default()
      .insert(key);
  }

  pub(super) fn untrack(&mut self, key: TableKey) {
    if let Some(set) = self.org.get_mut(&key.org_id) {
      set.remove(&key);
      if set.is_empty() {
        self.org.remove(&key.org_id);
      }
    }
    if let Some(set) = self.db.get_mut(&(key.org_id, key.db_id)) {
      set.remove(&key);
      if set.is_empty() {
        self.db.remove(&(key.org_id, key.db_id));
      }
    }
    if let Some(set) = self.schema.get_mut(&(key.org_id, key.db_id, key.schema_id)) {
      set.remove(&key);
      if set.is_empty() {
        self.schema.remove(&(key.org_id, key.db_id, key.schema_id));
      }
    }
    if let Some(set) = self.table.get_mut(&(key.org_id, key.db_id, key.table_id)) {
      set.remove(&key);
      if set.is_empty() {
        self.table.remove(&(key.org_id, key.db_id, key.table_id));
      }
    }
  }

  pub(super) fn take_schema(&mut self, org_id: u64, db_id: u64, schema_id: u64) -> Vec<TableKey> {
    let Some(keys) = self.schema.remove(&(org_id, db_id, schema_id)) else {
      return Vec::new();
    };
    let out: Vec<TableKey> = keys.into_iter().collect();
    for &key in &out {
      self.untrack(key);
    }
    out
  }

  pub(super) fn take_db(&mut self, org_id: u64, db_id: u64) -> Vec<TableKey> {
    let Some(keys) = self.db.remove(&(org_id, db_id)) else {
      return Vec::new();
    };
    let out: Vec<TableKey> = keys.into_iter().collect();
    for &key in &out {
      self.untrack(key);
    }
    out
  }

  pub(super) fn take_org(&mut self, org_id: u64) -> Vec<TableKey> {
    let Some(keys) = self.org.remove(&org_id) else {
      return Vec::new();
    };
    let out: Vec<TableKey> = keys.into_iter().collect();
    for &key in &out {
      self.untrack(key);
    }
    out
  }

  pub(super) fn take_table(&mut self, org_id: u64, db_id: u64, table_id: u64) -> Vec<TableKey> {
    let Some(keys) = self.table.remove(&(org_id, db_id, table_id)) else {
      return Vec::new();
    };
    let out: Vec<TableKey> = keys.into_iter().collect();
    for &key in &out {
      self.untrack(key);
    }
    out
  }

  pub(super) fn clear(&mut self) {
    self.org.clear();
    self.db.clear();
    self.schema.clear();
    self.table.clear();
  }
}

/// Secondary indexes mapping org/db/schema/table scopes to resident `NameKey`s.
#[derive(Default)]
pub(super) struct NameIndex {
  org: HashMap<u64, HashSet<NameKey>>,
  db: HashMap<(u64, u64), HashSet<NameKey>>,
  schema: HashMap<NameScope, HashSet<NameKey>>,
  table_schema: HashMap<TableSchemaScope, HashSet<NameKey>>,
  table_db: HashMap<TableScope, HashSet<NameKey>>,
  absent_schema: HashMap<NameScope, HashSet<NameKey>>,
  absent_db: HashMap<(u64, u64), HashSet<NameKey>>,
}

impl NameIndex {
  pub(super) fn track(&mut self, key: &NameKey, hint: Option<TableId>) {
    self.org.entry(key.org_id).or_default().insert(key.clone());
    self
      .db
      .entry((key.org_id, key.db_id))
      .or_default()
      .insert(key.clone());
    self
      .schema
      .entry((key.org_id, key.db_id, key.schema_id))
      .or_default()
      .insert(key.clone());
    self.track_kind(key, hint);
  }

  pub(super) fn track_kind(&mut self, key: &NameKey, hint: Option<TableId>) {
    match hint {
      Some(id) => {
        self
          .table_schema
          .entry((key.org_id, key.db_id, key.schema_id, id.get()))
          .or_default()
          .insert(key.clone());
        self
          .table_db
          .entry((key.org_id, key.db_id, id.get()))
          .or_default()
          .insert(key.clone());
      }
      None => {
        self
          .absent_schema
          .entry((key.org_id, key.db_id, key.schema_id))
          .or_default()
          .insert(key.clone());
        self
          .absent_db
          .entry((key.org_id, key.db_id))
          .or_default()
          .insert(key.clone());
      }
    }
  }

  pub(super) fn untrack(&mut self, key: &NameKey, hint: Option<TableId>) {
    if let Some(set) = self.org.get_mut(&key.org_id) {
      set.remove(key);
      if set.is_empty() {
        self.org.remove(&key.org_id);
      }
    }
    if let Some(set) = self.db.get_mut(&(key.org_id, key.db_id)) {
      set.remove(key);
      if set.is_empty() {
        self.db.remove(&(key.org_id, key.db_id));
      }
    }
    if let Some(set) = self.schema.get_mut(&(key.org_id, key.db_id, key.schema_id)) {
      set.remove(key);
      if set.is_empty() {
        self.schema.remove(&(key.org_id, key.db_id, key.schema_id));
      }
    }
    self.untrack_kind(key, hint);
  }

  pub(super) fn untrack_kind(&mut self, key: &NameKey, hint: Option<TableId>) {
    match hint {
      Some(id) => {
        let ts_key = (key.org_id, key.db_id, key.schema_id, id.get());
        if let Some(set) = self.table_schema.get_mut(&ts_key) {
          set.remove(key);
          if set.is_empty() {
            self.table_schema.remove(&ts_key);
          }
        }
        let td_key = (key.org_id, key.db_id, id.get());
        if let Some(set) = self.table_db.get_mut(&td_key) {
          set.remove(key);
          if set.is_empty() {
            self.table_db.remove(&td_key);
          }
        }
      }
      None => {
        let as_key = (key.org_id, key.db_id, key.schema_id);
        if let Some(set) = self.absent_schema.get_mut(&as_key) {
          set.remove(key);
          if set.is_empty() {
            self.absent_schema.remove(&as_key);
          }
        }
        let ad_key = (key.org_id, key.db_id);
        if let Some(set) = self.absent_db.get_mut(&ad_key) {
          set.remove(key);
          if set.is_empty() {
            self.absent_db.remove(&ad_key);
          }
        }
      }
    }
  }

  pub(super) fn take_schema(&mut self, org_id: u64, db_id: u64, schema_id: u64) -> Vec<NameKey> {
    let Some(keys) = self.schema.remove(&(org_id, db_id, schema_id)) else {
      return Vec::new();
    };
    let out: Vec<NameKey> = keys.into_iter().collect();
    for key in &out {
      self.untrack_all_hints(key);
    }
    out
  }

  pub(super) fn take_db(&mut self, org_id: u64, db_id: u64) -> Vec<NameKey> {
    let Some(keys) = self.db.remove(&(org_id, db_id)) else {
      return Vec::new();
    };
    let out: Vec<NameKey> = keys.into_iter().collect();
    for key in &out {
      self.untrack_all_hints(key);
    }
    out
  }

  pub(super) fn take_org(&mut self, org_id: u64) -> Vec<NameKey> {
    let Some(keys) = self.org.remove(&org_id) else {
      return Vec::new();
    };
    let out: Vec<NameKey> = keys.into_iter().collect();
    for key in &out {
      self.untrack_all_hints(key);
    }
    out
  }

  pub(super) fn take_table_in_schema(
    &mut self,
    org_id: u64,
    db_id: u64,
    schema_id: u64,
    table_id: u64,
  ) -> Vec<NameKey> {
    let mut out = Vec::new();
    if let Some(keys) = self
      .table_schema
      .remove(&(org_id, db_id, schema_id, table_id))
    {
      for key in keys {
        self.untrack(&key, Some(TableId::new(table_id)));
        out.push(key);
      }
    }
    if let Some(absent) = self.absent_schema.remove(&(org_id, db_id, schema_id)) {
      for key in absent {
        self.untrack(&key, None);
        out.push(key);
      }
    }
    out
  }

  pub(super) fn take_table_in_db(
    &mut self,
    org_id: u64,
    db_id: u64,
    table_id: u64,
  ) -> Vec<NameKey> {
    let mut out = Vec::new();
    if let Some(keys) = self.table_db.remove(&(org_id, db_id, table_id)) {
      for key in keys {
        self.untrack(&key, Some(TableId::new(table_id)));
        out.push(key);
      }
    }
    if let Some(absent) = self.absent_db.remove(&(org_id, db_id)) {
      for key in absent {
        self.untrack(&key, None);
        out.push(key);
      }
    }
    out
  }

  fn untrack_all_hints(&mut self, key: &NameKey) {
    if let Some(set) = self.org.get_mut(&key.org_id) {
      set.remove(key);
      if set.is_empty() {
        self.org.remove(&key.org_id);
      }
    }
    if let Some(set) = self.db.get_mut(&(key.org_id, key.db_id)) {
      set.remove(key);
      if set.is_empty() {
        self.db.remove(&(key.org_id, key.db_id));
      }
    }
    if let Some(set) = self.schema.get_mut(&(key.org_id, key.db_id, key.schema_id)) {
      set.remove(key);
      if set.is_empty() {
        self.schema.remove(&(key.org_id, key.db_id, key.schema_id));
      }
    }
    if let Some(set) = self
      .absent_schema
      .get_mut(&(key.org_id, key.db_id, key.schema_id))
    {
      set.remove(key);
      if set.is_empty() {
        self
          .absent_schema
          .remove(&(key.org_id, key.db_id, key.schema_id));
      }
    }
    if let Some(set) = self.absent_db.get_mut(&(key.org_id, key.db_id)) {
      set.remove(key);
      if set.is_empty() {
        self.absent_db.remove(&(key.org_id, key.db_id));
      }
    }
    // Caller removes the exact entry from `name_lru`; sweep table indexes only when known.
  }

  pub(super) fn untrack_with_hint(&mut self, key: &NameKey, hint: Option<TableId>) {
    self.untrack(key, hint);
  }

  pub(super) fn clear(&mut self) {
    self.org.clear();
    self.db.clear();
    self.schema.clear();
    self.table_schema.clear();
    self.table_db.clear();
    self.absent_schema.clear();
    self.absent_db.clear();
  }
}

/// One dropped scope whose cold loads must be fenced.
pub(super) enum FenceScope {
  Org(u64),
  Db(u64, u64),
  Schema(u64, u64, u64),
  Table(u64, u64, u64),
}

/// Bounded hierarchical scope watermarks.
///
/// Evictions roll strictly upward into the parent scope (`table/schema -> db -> org`),
/// keeping one noisy tenant's DDL churn isolated inside its own org floor without
/// advancing `global_floor` against healthy sibling tenants.
pub(super) struct ScopeFloor {
  org: BoundedLru<u64, u64>,
  db: BoundedLru<(u64, u64), u64>,
  schema: BoundedLru<NameScope, u64>,
  table: BoundedLru<(u64, u64, u64), u64>,
}

impl ScopeFloor {
  pub(super) fn new(max_track: usize) -> Self {
    Self {
      org: BoundedLru::with_capacity_clamped(max_track),
      db: BoundedLru::with_capacity_clamped(max_track),
      schema: BoundedLru::with_capacity_clamped(max_track),
      table: BoundedLru::with_capacity_clamped(max_track),
    }
  }

  #[inline]
  pub(super) fn clear(&self) {
    self.org.clear();
    self.db.clear();
    self.schema.clear();
    self.table.clear();
  }

  /// Highest floor of every scope that contains `key`.
  pub(super) fn floor(&self, key: TableKey) -> u64 {
    let org = self.org.peek(&key.org_id).unwrap_or(0);
    let db = self.db.peek(&(key.org_id, key.db_id)).unwrap_or(0);
    let schema = self
      .schema
      .peek(&(key.org_id, key.db_id, key.schema_id))
      .unwrap_or(0);
    let table = self
      .table
      .peek(&(key.org_id, key.db_id, key.table_id))
      .unwrap_or(0);
    org.max(db).max(schema).max(table)
  }

  pub(super) fn record(&self, scope: FenceScope, tick: u64, global_floor: &Cell<u64>) {
    match scope {
      FenceScope::Org(org_id) => self.record_org(org_id, tick, global_floor),
      FenceScope::Db(org_id, db_id) => self.record_db(org_id, db_id, tick, global_floor),
      FenceScope::Schema(org_id, db_id, schema_id) => {
        if let Some(((eo, ed, _), ev_tick)) = self.schema.insert((org_id, db_id, schema_id), tick) {
          self.record_db(eo, ed, ev_tick, global_floor);
        }
      }
      FenceScope::Table(org_id, db_id, table_id) => {
        if let Some(((eo, ed, _), ev_tick)) = self.table.insert((org_id, db_id, table_id), tick) {
          self.record_db(eo, ed, ev_tick, global_floor);
        }
      }
    }
  }

  pub(super) fn record_db(&self, org_id: u64, db_id: u64, tick: u64, global_floor: &Cell<u64>) {
    let merged = self
      .db
      .peek(&(org_id, db_id))
      .map_or(tick, |prev| prev.max(tick));
    if let Some(((eo, _), ev_tick)) = self.db.insert((org_id, db_id), merged) {
      self.record_org(eo, ev_tick, global_floor);
    }
  }

  pub(super) fn record_org(&self, org_id: u64, tick: u64, global_floor: &Cell<u64>) {
    let merged = self.org.peek(&org_id).map_or(tick, |prev| prev.max(tick));
    if let Some((_, ev_tick)) = self.org.insert(org_id, merged) {
      global_floor.set(global_floor.get().max(ev_tick));
    }
  }
}
