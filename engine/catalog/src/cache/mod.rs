//! Per-core bounded LRU metadata cache and cross-core invalidation.
//!
//! The cache is a fixed-capacity intrusive list over a compact slot table plus
//! a `hashbrown` index, so a hit, an insert and an eviction are O(1) and
//! allocate nothing once the capacity is reached. Secondary `org`/`db`/`schema`/
//! `table` indexes keep every scoped invalidation O(k) without scanning the LRU.
//!
//! Invalidation travels as a plain `Copy` POD with no `Arc`, atomic or
//! thread-local storage, which keeps every SQL worker core single-owner.

mod state;

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_base::{BoundedLru, DatabaseId, OrgId, TableId};

use self::state::{EntryIndex, FenceScope, NameIndex, NameKey, ScopeFloor};
use crate::{
  error::{Error, Result},
  model::{TableExtList, TableKey, TableMeta},
};

/// One cached table descriptor and its dialect extensions.
#[derive(Debug, Clone, PartialEq)]
pub struct CachedTable {
  /// Core table descriptor.
  pub meta: Rc<TableMeta>,
  /// Optional dialect extension records.
  pub ext_li: TableExtList,
}

impl CachedTable {
  /// Wraps one descriptor and its extensions.
  #[inline]
  pub fn new(meta: TableMeta, ext_li: TableExtList) -> Self {
    Self {
      meta: Rc::new(meta),
      ext_li,
    }
  }
}

/// Cross-core invalidation payload.
///
/// Every variant carries only plain integers, so one message is a `Copy` POD
/// that crosses `hio` mesh channels without any allocator or atomic
/// involvement. A database or schema change never degenerates into a
/// cluster-wide `table_id = 0` wipe of unrelated entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CatalogInvalidation {
  /// Every cached descriptor is stale.
  All {
    /// Catalog epoch carried by the committed event.
    new_epoch: u64,
  },
  /// One table descriptor changed.
  Table {
    /// Org identifier.
    org_id: u64,
    /// Database identifier.
    db_id: u64,
    /// Schema identifier.
    schema_id: u64,
    /// Table identifier.
    table_id: u64,
    /// Catalog epoch carried by the committed event.
    new_epoch: u64,
  },
  /// One schema and every object below it changed.
  Schema {
    /// Org identifier.
    org_id: u64,
    /// Database identifier.
    db_id: u64,
    /// Schema identifier.
    schema_id: u64,
  },
  /// One database and every object below it changed.
  Database {
    /// Org identifier.
    org_id: u64,
    /// Database identifier.
    db_id: u64,
  },
  /// Org control-plane identity changed.
  ///
  /// A role, membership or database row change is visible to every SQL worker
  /// core, so a sibling core that already cached this org must drop its
  /// descriptors even though the issuing core never touches it directly.
  Org {
    /// Org identifier.
    org_id: u64,
  },
}

impl CatalogInvalidation {
  /// Object identity this message invalidates, if it targets one table.
  #[inline]
  pub fn table_key(self) -> Option<TableKey> {
    match self {
      Self::Table {
        org_id,
        db_id,
        schema_id,
        table_id,
        ..
      } => Some(TableKey {
        org_id,
        db_id,
        schema_id,
        table_id,
      }),
      Self::All { .. } | Self::Schema { .. } | Self::Database { .. } | Self::Org { .. } => None,
    }
  }

  /// Builds a message from one changed table.
  #[inline]
  pub fn from_table(key: TableKey, new_epoch: u64) -> Self {
    Self::Table {
      org_id: key.org_id,
      db_id: key.db_id,
      schema_id: key.schema_id,
      table_id: key.table_id,
      new_epoch,
    }
  }

  /// Builds a message for one schema.
  #[inline]
  pub fn schema(org_id: u64, db_id: u64, schema_id: u64) -> Self {
    Self::Schema {
      org_id,
      db_id,
      schema_id,
    }
  }

  /// Builds a message for one database.
  #[inline]
  pub fn database(org_id: u64, db_id: u64) -> Self {
    Self::Database { org_id, db_id }
  }

  /// Builds a message for one org control-plane change.
  #[inline]
  pub fn org(org_id: u64) -> Self {
    Self::Org { org_id }
  }

  /// Whether this message clears the whole cache.
  #[inline]
  pub fn is_clear_all(self) -> bool {
    matches!(self, Self::All { .. })
  }
}

/// Per-core L1 metadata cache.
pub struct CatalogCache {
  entry: BoundedLru<TableKey, Rc<CachedTable>>,
  entry_idx: RefCell<EntryIndex>,
  epoch_tick: Cell<u64>,
  global_floor: Cell<u64>,
  min_epoch: BoundedLru<TableKey, u64>,
  scope: ScopeFloor,
  name_lru: BoundedLru<NameKey, Option<TableId>>,
  name_idx: RefCell<NameIndex>,
  name_gen: Cell<u64>,
}

impl CatalogCache {
  /// Creates a cache with the given entry capacity.
  pub fn new(cap: usize) -> Result<Self> {
    let entry = BoundedLru::with_reclaim(cap).map_err(|_| Error::Capacity { cap })?;
    let max_track = cap.saturating_mul(4).max(1024);
    let name_cap = cap.saturating_mul(4).max(64);
    Ok(Self {
      entry,
      entry_idx: RefCell::new(EntryIndex::default()),
      epoch_tick: Cell::new(0),
      global_floor: Cell::new(0),
      min_epoch: BoundedLru::with_capacity_clamped(max_track),
      scope: ScopeFloor::new(max_track),
      name_lru: BoundedLru::with_capacity_clamped(name_cap),
      name_idx: RefCell::new(NameIndex::default()),
      name_gen: Cell::new(0),
    })
  }

  /// Number of resident tables.
  #[inline]
  pub fn len(&self) -> usize {
    self.entry.len()
  }

  /// Whether no table is resident.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.entry.is_empty()
  }

  /// Capacity in entries.
  #[inline]
  pub fn capacity(&self) -> usize {
    self.entry.capacity()
  }

  /// Reads one table and marks it most recently used.
  #[inline]
  pub fn get(&self, key: TableKey) -> Option<Rc<TableMeta>> {
    self.entry.get(&key).map(|cached| Rc::clone(&cached.meta))
  }

  /// Reads one cached entry, extension list included, with zero copy.
  #[inline]
  pub fn get_cached(&self, key: TableKey) -> Option<Rc<CachedTable>> {
    self.entry.get(&key)
  }

  /// Reads one `(org, db, schema, name)` hint without allocating.
  ///
  /// `None` means the name was never resolved, `Some(None)` is a negative
  /// cache hit and `Some(Some(id))` is a resolved table identifier.
  pub fn name_lookup(
    &self,
    org_id: u64,
    db_id: u64,
    schema_id: u64,
    name: &str,
  ) -> Option<Option<TableId>> {
    let hash = BoundedLru::<NameKey, Option<TableId>>::hash_key(&(org_id, db_id, schema_id, name));
    self.name_lru.touch_hashed(
      hash,
      |stored| {
        stored.org_id == org_id
          && stored.db_id == db_id
          && stored.schema_id == schema_id
          && stored.name.as_str() == name
      },
      |&hint| hint,
    )
  }

  /// Remembers one resolved table name.
  pub fn name_remember(
    &self,
    org_id: u64,
    db_id: u64,
    schema_id: u64,
    name: &str,
    table_id: TableId,
  ) {
    self.insert_name(org_id, db_id, schema_id, name, Some(table_id));
  }

  /// Remembers one resolved table name only when no invalidation intervened.
  pub fn name_remember_if_generation(
    &self,
    key: (u64, u64, u64, &str),
    table_id: TableId,
    generation: u64,
  ) -> bool {
    if self.name_generation() != generation {
      return false;
    }
    self.name_remember(key.0, key.1, key.2, key.3, table_id);
    true
  }

  /// Remembers that one table name does not exist.
  pub fn name_remember_absent(&self, org_id: u64, db_id: u64, schema_id: u64, name: &str) {
    self.insert_name(org_id, db_id, schema_id, name, None);
  }

  /// Remembers one absent table name only when no invalidation intervened.
  pub fn name_remember_absent_if_generation(
    &self,
    key: (u64, u64, u64, &str),
    generation: u64,
  ) -> bool {
    if self.name_generation() != generation {
      return false;
    }
    self.name_remember_absent(key.0, key.1, key.2, key.3);
    true
  }

  /// Current generation of the lazy name hint map.
  #[inline]
  pub fn name_generation(&self) -> u64 {
    self.name_gen.get()
  }

  /// Removes a batch of `NameKey`s produced by `NameIndex::take_*` from `name_lru`.
  fn remove_taken_names(&self, keys: Vec<NameKey>) {
    let mut idx = self.name_idx.borrow_mut();
    for key in keys {
      if let Some(hint) = self.name_lru.remove(&key) {
        idx.untrack_with_hint(&key, hint);
      }
    }
    self.name_gen.set(self.name_gen.get().saturating_add(1));
  }

  /// Drops the name hints of one schema in O(k).
  fn forget_name_schema(&self, org_id: u64, db_id: u64, schema_id: u64) {
    let keys = self
      .name_idx
      .borrow_mut()
      .take_schema(org_id, db_id, schema_id);
    self.remove_taken_names(keys);
  }

  /// Drops the name hints of one database in O(k).
  fn forget_name_db(&self, org_id: u64, db_id: u64) {
    let keys = self.name_idx.borrow_mut().take_db(org_id, db_id);
    self.remove_taken_names(keys);
  }

  /// Drops the name hints of one schema affected by a table change in O(k).
  fn forget_name_table(&self, org_id: u64, db_id: u64, schema_id: u64, table_id: u64) {
    let keys = self
      .name_idx
      .borrow_mut()
      .take_table_in_schema(org_id, db_id, schema_id, table_id);
    for key in keys {
      let _ = self.name_lru.remove(&key);
    }
    self.name_gen.set(self.name_gen.get().saturating_add(1));
  }

  /// Bounded O(1) LRU insert of one name hint (never wipes sibling tenants).
  fn insert_name(
    &self,
    org_id: u64,
    db_id: u64,
    schema_id: u64,
    name: &str,
    table_id: Option<TableId>,
  ) {
    let key = NameKey::new(org_id, db_id, schema_id, name);
    let mut idx = self.name_idx.borrow_mut();
    if let Some(prev) = self.name_lru.peek(&key) {
      if prev != table_id {
        idx.untrack_kind(&key, prev);
        idx.track_kind(&key, table_id);
      }
      let _ = self.name_lru.insert(key, table_id);
      return;
    }
    idx.track(&key, table_id);
    if let Some((ev_key, ev_val)) = self.name_lru.insert(key, table_id) {
      idx.untrack(&ev_key, ev_val);
    }
  }

  /// Drops one name hint so the next lookup rescans the directory.
  pub fn name_forget(&self, org_id: u64, db_id: u64, schema_id: u64, name: &str) -> bool {
    let key = NameKey::new(org_id, db_id, schema_id, name);
    let removed = self.name_lru.remove(&key);
    if let Some(hint) = removed {
      self.name_idx.borrow_mut().untrack(&key, hint);
    }
    self.name_gen.set(self.name_gen.get().saturating_add(1));
    removed.is_some()
  }

  /// Drops every name hint.
  fn clear_name(&self) {
    self.name_lru.clear();
    self.name_idx.borrow_mut().clear();
    self.name_gen.set(self.name_gen.get().saturating_add(1));
  }

  /// Returns the current invalidation watermark observed for `key`.
  #[inline]
  pub fn observed_epoch(&self, key: TableKey) -> u64 {
    let key_floor = self.min_epoch.peek(&key).unwrap_or(0);
    let scope_floor = self.scope.floor(key);
    self.global_floor.get().max(key_floor).max(scope_floor)
  }

  /// Inserts or refreshes one table unconditionally.
  pub fn put(&self, meta: TableMeta) -> Option<(TableKey, Rc<CachedTable>)> {
    self.put_with_ext(meta, TableExtList::default())
  }

  /// Inserts or refreshes one table with its dialect extensions.
  pub fn put_with_ext(
    &self,
    meta: TableMeta,
    ext_li: TableExtList,
  ) -> Option<(TableKey, Rc<CachedTable>)> {
    let key = TableKey::new(meta.org_id, meta.db_id, meta.schema_id, meta.table_id);
    self.insert_entry(key, Rc::new(CachedTable::new(meta, ext_li)))
  }

  /// Inserts `meta` only when no newer invalidation arrived since `observed`.
  pub fn put_if_fresh(&self, meta: TableMeta, observed: u64) -> bool {
    self.put_with_ext_if_fresh(meta, TableExtList::default(), observed)
  }

  /// Inserts one table and its extensions only when still fresh.
  pub fn put_with_ext_if_fresh(
    &self,
    meta: TableMeta,
    ext_li: TableExtList,
    observed: u64,
  ) -> bool {
    let key = TableKey::new(meta.org_id, meta.db_id, meta.schema_id, meta.table_id);
    if self.observed_epoch(key) != observed {
      return false;
    }
    let _ = self.insert_entry(key, Rc::new(CachedTable::new(meta, ext_li)));
    true
  }

  /// Inserts one prepared shared entry only when it is still fresh.
  pub fn put_rc_if_fresh(&self, cached: Rc<CachedTable>, observed: u64) -> bool {
    let key = TableKey::new(
      cached.meta.org_id,
      cached.meta.db_id,
      cached.meta.schema_id,
      cached.meta.table_id,
    );
    if self.observed_epoch(key) != observed {
      return false;
    }
    let _ = self.insert_entry(key, cached);
    true
  }

  fn insert_entry(
    &self,
    key: TableKey,
    cached: Rc<CachedTable>,
  ) -> Option<(TableKey, Rc<CachedTable>)> {
    let evicted = self.entry.insert(key, cached);
    let mut idx = self.entry_idx.borrow_mut();
    idx.track(key);
    if let Some((ev_key, _)) = &evicted {
      idx.untrack(*ev_key);
    }
    evicted
  }

  /// Drops one table.
  #[inline]
  pub fn remove(&self, key: TableKey) -> Option<Rc<CachedTable>> {
    self.remove_advancing(key)
  }

  /// Drops one table and advances its invalidation watermark.
  fn remove_advancing(&self, key: TableKey) -> Option<Rc<CachedTable>> {
    let removed = self.entry.remove(&key);
    if removed.is_some() {
      self.entry_idx.borrow_mut().untrack(key);
    }
    self.advance_key_to(key);
    self.forget_name_table(key.org_id, key.db_id, key.schema_id, key.table_id);
    removed
  }

  /// Advances one key watermark by one local tick without clearing sibling tenants.
  fn advance_key_to(&self, key: TableKey) {
    let tick = self.epoch_tick.get().saturating_add(1);
    self.epoch_tick.set(tick);
    if let Some((ev_key, ev_tick)) = self.min_epoch.insert(key, tick) {
      self
        .scope
        .record_org(ev_key.org_id, ev_tick, &self.global_floor);
    }
  }

  /// Applies one cross-core invalidation message.
  pub fn apply_invalidation(&self, msg: CatalogInvalidation) -> Option<Rc<CachedTable>> {
    match msg {
      CatalogInvalidation::All { .. } => {
        self.clear_at();
        None
      }
      CatalogInvalidation::Table {
        org_id,
        db_id,
        schema_id,
        table_id,
        ..
      } => {
        let key = TableKey {
          org_id,
          db_id,
          schema_id,
          table_id,
        };
        let removed = self.entry.remove(&key);
        if removed.is_some() {
          self.entry_idx.borrow_mut().untrack(key);
        }
        self.advance_key_to(key);
        self.forget_name_table(org_id, db_id, schema_id, table_id);
        removed
      }
      CatalogInvalidation::Schema {
        org_id,
        db_id,
        schema_id,
      } => {
        self.remove_schema(org_id, db_id, schema_id);
        None
      }
      CatalogInvalidation::Database { org_id, db_id } => {
        self.remove_db(org_id, db_id);
        None
      }
      CatalogInvalidation::Org { org_id } => {
        self.remove_org(org_id);
        None
      }
    }
  }

  /// Removes a pre-indexed key batch from `entry` and returns the count removed.
  fn remove_indexed_entries(&self, keys: Vec<TableKey>) -> usize {
    let mut removed = 0_usize;
    for key in keys {
      if self.entry.remove(&key).is_some() {
        removed = removed.saturating_add(1);
      }
    }
    removed
  }

  /// Drops every table of one schema in O(k) and returns the evicted count.
  pub fn remove_schema(&self, org_id: u64, db_id: u64, schema_id: u64) -> usize {
    self.fence_scope(FenceScope::Schema(org_id, db_id, schema_id));
    self.forget_name_schema(org_id, db_id, schema_id);
    let keys = self
      .entry_idx
      .borrow_mut()
      .take_schema(org_id, db_id, schema_id);
    self.remove_indexed_entries(keys)
  }

  /// Drops every table of one database in O(k) and returns the evicted count.
  pub fn remove_db(&self, org_id: u64, db_id: u64) -> usize {
    self.fence_scope(FenceScope::Db(org_id, db_id));
    self.forget_name_db(org_id, db_id);
    let keys = self.entry_idx.borrow_mut().take_db(org_id, db_id);
    self.remove_indexed_entries(keys)
  }

  /// Drops every cached table and name hint of one org in O(k).
  pub fn remove_org(&self, org_id: u64) -> usize {
    self.fence_scope(FenceScope::Org(org_id));
    self.forget_name_db_org(org_id);
    let keys = self.entry_idx.borrow_mut().take_org(org_id);
    self.remove_indexed_entries(keys)
  }

  /// Drops every cached schema entry of one table in O(k) and returns the evicted count.
  pub fn remove_table_id(&self, org_id: OrgId, db_id: DatabaseId, table_id: TableId) -> usize {
    self.fence_scope(FenceScope::Table(org_id.get(), db_id.get(), table_id.get()));
    self.forget_name_all_of_table(org_id.get(), db_id.get(), table_id.get());
    let keys =
      self
        .entry_idx
        .borrow_mut()
        .take_table(org_id.get(), db_id.get(), table_id.get());
    self.remove_indexed_entries(keys)
  }

  /// Drops every name hint of one org in O(k).
  fn forget_name_db_org(&self, org_id: u64) {
    let keys = self.name_idx.borrow_mut().take_org(org_id);
    self.remove_taken_names(keys);
  }

  /// Drops every name hint pointing at one table across schemas in O(k).
  fn forget_name_all_of_table(&self, org_id: u64, db_id: u64, table_id: u64) {
    let keys = self
      .name_idx
      .borrow_mut()
      .take_table_in_db(org_id, db_id, table_id);
    for key in keys {
      let _ = self.name_lru.remove(&key);
    }
    self.name_gen.set(self.name_gen.get().saturating_add(1));
  }

  /// Advances the floor of one dropped scope without global clear storms.
  fn fence_scope(&self, scope: FenceScope) {
    let tick = self.epoch_tick.get().saturating_add(1);
    self.epoch_tick.set(tick);
    self.scope.record(scope, tick, &self.global_floor);
  }

  /// Advances the global watermark and drops the tracking map.
  fn fence_all(&self) {
    let tick = self.epoch_tick.get().saturating_add(1);
    self.epoch_tick.set(tick);
    self.global_floor.set(tick);
    self.min_epoch.clear();
    self.scope.clear();
  }

  /// Trims the cache to half its capacity while keeping secondary indexes exact.
  pub fn reclaim(&self) {
    let evicted = self.entry.reclaim();
    let mut idx = self.entry_idx.borrow_mut();
    for (key, _) in evicted {
      idx.untrack(key);
    }
  }

  /// Drops every resident table and advances the invalidation watermark.
  pub fn clear(&self) {
    self.clear_at();
  }

  /// Drops every resident table and advances the local fence by one tick.
  fn clear_at(&self) {
    self.fence_all();
    self.clear_name();
    self.entry.clear();
    self.entry_idx.borrow_mut().clear();
  }
}
