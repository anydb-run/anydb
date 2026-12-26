//! Lightweight zero-payload invalidation epoch fences (`EpochFenceMap`).
//!
//! Separated from [`super::CatalogCache`] so engines that own their own
//! typed directory (such as `db/pg/engine`'s `DbCatalogDomain` and
//! `table_store`) can preserve strict `observed_epoch` fencing without
//! allocating or maintaining an unused LRU table payload cache.

use std::cell::Cell;

use anydb_base::BoundedLru;

use super::CatalogInvalidation;
use crate::model::TableKey;

type NameScope = (u64, u64, u64);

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
struct ScopeFloor {
  org: BoundedLru<u64, u64>,
  db: BoundedLru<(u64, u64), u64>,
  schema: BoundedLru<NameScope, u64>,
  table: BoundedLru<(u64, u64, u64), u64>,
}

impl ScopeFloor {
  fn new(max_track: usize) -> Self {
    Self {
      org: BoundedLru::with_capacity_clamped(max_track),
      db: BoundedLru::with_capacity_clamped(max_track),
      schema: BoundedLru::with_capacity_clamped(max_track),
      table: BoundedLru::with_capacity_clamped(max_track),
    }
  }

  #[inline]
  fn clear(&self) {
    self.org.clear();
    self.db.clear();
    self.schema.clear();
    self.table.clear();
  }

  /// Highest floor of every scope that contains `key`.
  fn floor(&self, key: TableKey) -> u64 {
    let org = self.org.peek(&key.org_id).unwrap_or_default();
    let db = self.db.peek(&(key.org_id, key.db_id)).unwrap_or_default();
    let schema = self
      .schema
      .peek(&(key.org_id, key.db_id, key.schema_id))
      .unwrap_or_default();
    let table = self
      .table
      .peek(&(key.org_id, key.db_id, key.table_id))
      .unwrap_or_default();
    org.max(db).max(schema).max(table)
  }

  fn record(&self, scope: FenceScope, tick: u64, global_floor: &Cell<u64>) {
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

  fn record_db(&self, org_id: u64, db_id: u64, tick: u64, global_floor: &Cell<u64>) {
    let merged = self
      .db
      .peek(&(org_id, db_id))
      .map_or(tick, |prev| prev.max(tick));
    if let Some(((eo, _), ev_tick)) = self.db.insert((org_id, db_id), merged) {
      self.record_org(eo, ev_tick, global_floor);
    }
  }

  fn record_org(&self, org_id: u64, tick: u64, global_floor: &Cell<u64>) {
    let merged = self.org.peek(&org_id).map_or(tick, |prev| prev.max(tick));
    if let Some((_, ev_tick)) = self.org.insert(org_id, merged) {
      global_floor.set(global_floor.get().max(ev_tick));
    }
  }
}

/// Lightweight per-key and hierarchical-scope epoch fence tracker without table payloads.
pub struct EpochFenceMap {
  epoch_tick: Cell<u64>,
  global_floor: Cell<u64>,
  min_epoch: BoundedLru<TableKey, u64>,
  scope: ScopeFloor,
}

impl EpochFenceMap {
  /// Creates an epoch fence map retaining at most `max_track` per-scope watermark slots.
  pub fn new(max_track: usize) -> Self {
    let bound = max_track.max(64);
    Self {
      epoch_tick: Cell::new(0),
      global_floor: Cell::new(0),
      min_epoch: BoundedLru::with_capacity_clamped(bound),
      scope: ScopeFloor::new(bound),
    }
  }

  /// Current monotonic tick counter.
  #[inline]
  pub fn tick(&self) -> u64 {
    self.epoch_tick.get()
  }

  /// Returns the highest invalidation watermark observed for `key`.
  #[inline]
  pub fn observed_epoch(&self, key: TableKey) -> u64 {
    let key_floor = self.min_epoch.peek(&key).unwrap_or_default();
    let scope_floor = self.scope.floor(key);
    self.global_floor.get().max(key_floor).max(scope_floor)
  }

  /// Advances one key's watermark by one local tick without clearing sibling tenants.
  #[inline]
  pub fn advance_key(&self, key: TableKey) {
    let tick = self.epoch_tick.get().saturating_add(1);
    self.epoch_tick.set(tick);
    if let Some((ev_key, ev_tick)) = self.min_epoch.insert(key, tick) {
      self
        .scope
        .record_org(ev_key.org_id, ev_tick, &self.global_floor);
    }
  }

  /// Advances one schema's fence floor without clearing unrelated schemas.
  #[inline]
  pub fn advance_schema(&self, org_id: u64, db_id: u64, schema_id: u64) {
    self.advance_scope(FenceScope::Schema(org_id, db_id, schema_id));
  }

  /// Advances one database's fence floor without clearing sibling databases.
  #[inline]
  pub fn advance_db(&self, org_id: u64, db_id: u64) {
    self.advance_scope(FenceScope::Db(org_id, db_id));
  }

  /// Advances one org's fence floor without clearing sibling tenants.
  #[inline]
  pub fn advance_org(&self, org_id: u64) {
    self.advance_scope(FenceScope::Org(org_id));
  }

  /// Advances one table's cross-schema fence floor within `(org_id, db_id)`.
  #[inline]
  pub fn advance_table_id(&self, org_id: u64, db_id: u64, table_id: u64) {
    self.advance_scope(FenceScope::Table(org_id, db_id, table_id));
  }

  /// Advances the global watermark and clears bounded per-scope tracking maps.
  pub fn advance_all(&self) {
    let tick = self.epoch_tick.get().saturating_add(1);
    self.epoch_tick.set(tick);
    self.global_floor.set(tick);
    self.min_epoch.clear();
    self.scope.clear();
  }

  /// Advances the fence corresponding to one cross-core invalidation message.
  pub fn apply_invalidation(&self, msg: CatalogInvalidation) {
    match msg {
      CatalogInvalidation::All { .. } => self.advance_all(),
      CatalogInvalidation::Table {
        org_id,
        db_id,
        schema_id,
        table_id,
        ..
      } => self.advance_key(TableKey {
        org_id,
        db_id,
        schema_id,
        table_id,
      }),
      CatalogInvalidation::Schema {
        org_id,
        db_id,
        schema_id,
      } => self.advance_schema(org_id, db_id, schema_id),
      CatalogInvalidation::Database { org_id, db_id } => self.advance_db(org_id, db_id),
      CatalogInvalidation::Org { org_id } => self.advance_org(org_id),
    }
  }

  fn advance_scope(&self, scope: FenceScope) {
    let tick = self.epoch_tick.get().saturating_add(1);
    self.epoch_tick.set(tick);
    self.scope.record(scope, tick, &self.global_floor);
  }
}
