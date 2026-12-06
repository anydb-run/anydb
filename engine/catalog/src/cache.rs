//! Per-core bounded LRU metadata cache and cross-core invalidation.
//!
//! The cache is a fixed-capacity intrusive list over `hio_slab::Slab` plus an
//! `ihash` index, so a hit, an insert and an eviction are O(1) and allocate
//! nothing once the capacity is reached. A reclaim hook returns half of the
//! slots when the executor is idle or shutting down. Containers start small and
//! grow lazily up to the configured bound instead of pre-allocating megabytes
//! for an idle core.
//!
//! Invalidation travels as a plain `Copy` POD with no `Arc`, atomic or
//! thread-local storage, which keeps every SQL worker core single-owner.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_base::{DatabaseId, KeyRange, TableId, TenantId};
use anydb_kv::CdcEvent;
use ihash::HashMap;

use crate::{
  error::Result,
  key::{SYS_META_OBJ, is_meta_table, meta_stream_range, parse_obj_key, table_id_of},
  lru::BoundedLru,
  model::{ObjHeader, TableExtList, TableKey, TableMeta},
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
/// Every field is a plain integer, so one message is a `Copy` POD that crosses
/// `hio` mesh channels without any allocator or atomic involvement. A zero
/// `table_id` means the whole cache must be cleared.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CatalogInvalidation {
  /// Tenant identifier.
  pub tenant_id: u64,
  /// Database identifier.
  pub db_id: u64,
  /// Schema identifier.
  pub schema_id: u64,
  /// Table identifier; zero invalidates everything.
  pub table_id: u64,
  /// Catalog epoch carried by the committed event.
  pub new_epoch: u64,
}

impl CatalogInvalidation {
  /// Object identity this message invalidates.
  #[inline]
  pub fn table_key(self) -> TableKey {
    TableKey {
      tenant_id: self.tenant_id,
      db_id: self.db_id,
      schema_id: self.schema_id,
      table_id: self.table_id,
    }
  }

  /// Builds a message from one changed table.
  #[inline]
  pub fn from_table(key: TableKey, new_epoch: u64) -> Self {
    Self {
      tenant_id: key.tenant_id,
      db_id: key.db_id,
      schema_id: key.schema_id,
      table_id: key.table_id,
      new_epoch,
    }
  }

  /// Whether this message clears the whole cache.
  #[inline]
  pub fn is_clear_all(self) -> bool {
    self.table_id == 0
  }
}

/// Per-core L1 metadata cache.
pub struct CatalogCache {
  entry: BoundedLru<TableKey, Rc<CachedTable>>,
  epoch_tick: Cell<u64>,
  global_floor: Cell<u64>,
  min_epoch: RefCell<HashMap<TableKey, u64>>,
}

impl CatalogCache {
  /// Creates a cache with the given entry capacity.
  pub fn new(cap: usize) -> Result<Self> {
    Ok(Self {
      entry: BoundedLru::new(cap)?,
      epoch_tick: Cell::new(0),
      global_floor: Cell::new(0),
      min_epoch: RefCell::new(HashMap::default()),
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

  /// Returns the current invalidation watermark observed for `key`.
  #[inline]
  pub fn observed_epoch(&self, key: TableKey) -> u64 {
    self
      .min_epoch
      .borrow()
      .get(&key)
      .copied()
      .unwrap_or(self.global_floor.get())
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
    let key = TableKey::new(meta.tenant_id, meta.db_id, meta.schema_id, meta.table_id);
    self
      .entry
      .insert(key, Rc::new(CachedTable::new(meta, ext_li)))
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
    let key = TableKey::new(meta.tenant_id, meta.db_id, meta.schema_id, meta.table_id);
    if self.observed_epoch(key) != observed {
      return false;
    }
    self
      .entry
      .insert(key, Rc::new(CachedTable::new(meta, ext_li)));
    true
  }

  /// Inserts one prepared shared entry only when it is still fresh.
  ///
  /// The caller keeps the same `Rc`, so loading a cold table allocates one
  /// entry and one descriptor clone instead of two of each.
  pub fn put_rc_if_fresh(&self, cached: Rc<CachedTable>, observed: u64) -> bool {
    let key = TableKey::new(
      cached.meta.tenant_id,
      cached.meta.db_id,
      cached.meta.schema_id,
      cached.meta.table_id,
    );
    if self.observed_epoch(key) != observed {
      return false;
    }
    self.entry.insert(key, cached);
    true
  }

  /// Drops one table.
  #[inline]
  pub fn remove(&self, key: TableKey) -> Option<Rc<CachedTable>> {
    self.remove_advancing(key)
  }

  /// Drops one table and advances its invalidation watermark.
  fn remove_advancing(&self, key: TableKey) -> Option<Rc<CachedTable>> {
    let removed = self.entry.remove(&key);
    // Advance even on a miss so an in-flight cache load that observed the old
    // watermark cannot write stale metadata back after the removal.
    self.advance_key(key);
    removed
  }

  /// Advances one key watermark and bounds the tracking map.
  fn advance_key(&self, key: TableKey) {
    self.advance_key_to(key);
  }

  /// Advances one key watermark by one local tick.
  ///
  /// The tick is strictly local and never folded with a remote epoch, so even a
  /// corrupted `u64::MAX` epoch cannot saturate the fence and let a later
  /// invalidation reuse the same watermark.
  fn advance_key_to(&self, key: TableKey) {
    let tick = self.epoch_tick.get().saturating_add(1);
    self.epoch_tick.set(tick);
    let max_track = self.entry.capacity().saturating_mul(4).max(1024);
    let mut min_epoch = self.min_epoch.borrow_mut();
    if min_epoch.len() >= max_track {
      self.global_floor.set(tick);
      min_epoch.clear();
    }
    min_epoch.insert(key, tick);
  }

  /// Applies one cross-core invalidation message.
  ///
  /// The local monotonic tick is never mixed with the remote epoch, so a
  /// corrupted `u64::MAX` epoch cannot saturate the fence.
  pub fn apply_invalidation(&self, msg: CatalogInvalidation) -> Option<Rc<CachedTable>> {
    if msg.is_clear_all() {
      self.clear_at();
      return None;
    }
    let key = msg.table_key();
    let removed = self.entry.remove(&key);
    self.advance_key_to(key);
    removed
  }

  /// Drops every table of one database and returns the evicted count.
  ///
  /// The global watermark advances before any entry is removed, so a cold load
  /// that read the database before the delete can never write the stale table
  /// back: its observed epoch is now below the new floor.
  pub fn remove_db(&self, tenant_id: u64, db_id: u64) -> usize {
    let tick = self.epoch_tick.get().saturating_add(1);
    self.epoch_tick.set(tick);
    self.global_floor.set(tick);
    self.min_epoch.borrow_mut().clear();
    let mut dropped = 0;
    self.entry.remove_where(|key, _| {
      let hit = key.tenant_id == tenant_id && key.db_id == db_id;
      if hit {
        dropped += 1;
      }
      hit
    });
    dropped
  }

  /// Drops every cached schema entry of one table and returns the evicted count.
  ///
  /// A partition change addresses the table without naming its schema, so every
  /// schema entry is swept while the global watermark advances once. A cold load
  /// that read the table before the delete therefore cannot write it back.
  pub fn remove_table_id(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: TableId,
  ) -> usize {
    let tick = self.epoch_tick.get().saturating_add(1);
    self.epoch_tick.set(tick);
    self.global_floor.set(tick);
    self.min_epoch.borrow_mut().clear();
    let mut dropped = 0;
    self.entry.remove_where(|key, _| {
      let hit = key.tenant_id == tenant_id.get()
        && key.db_id == db_id.get()
        && key.table_id == table_id.get();
      if hit {
        dropped += 1;
      }
      hit
    });
    dropped
  }

  /// Trims the cache to half its capacity.
  pub fn reclaim(&self) {
    self.entry.reclaim();
  }

  /// Drops every resident table and advances the invalidation watermark.
  pub fn clear(&self) {
    self.clear_at();
  }

  /// Drops every resident table and advances the local fence by one tick.
  fn clear_at(&self) {
    let tick = self.epoch_tick.get().saturating_add(1);
    self.epoch_tick.set(tick);
    self.global_floor.set(tick);
    self.min_epoch.borrow_mut().clear();
    self.entry.clear();
  }
}

/// CDC meta-stream helper.
///
/// The infra core is the only subscriber and watches the reserved metadata
/// window. Every committed object event is projected into one `Copy`
/// invalidation message that the mesh broadcasts to SQL worker cores.
pub struct MetaStream;

impl MetaStream {
  /// Observed key range of every system metadata table.
  #[inline]
  pub fn range() -> KeyRange {
    meta_stream_range()
  }

  /// Projects one committed CDC event into an invalidation message.
  ///
  /// Events outside the system metadata window, or rows that are not an object
  /// descriptor, are ignored without allocating.
  pub fn invalidation(event: &CdcEvent) -> Option<CatalogInvalidation> {
    Self::invalidation_of(&event.key, &event.value)
  }

  /// Projects one committed key/value pair into an invalidation message.
  ///
  /// This is the allocation-free form shared by the CDC pipeline and the wire
  /// event projection, so neither caller has to rebuild a full `CdcEvent`.
  pub fn invalidation_of(key: &[u8], value: &[u8]) -> Option<CatalogInvalidation> {
    let table_id = table_id_of(key)?;
    if !is_meta_table(table_id) {
      return None;
    }
    if table_id == SYS_META_OBJ {
      // A delete carries no value; epoch zero still forces the entry out.
      let new_epoch = ObjHeader::decode(value).map_or(0, |header| header.catalog_epoch);
      let (tenant_id, db_id, schema_id, logical_table) = parse_obj_key(key)?;
      return Some(CatalogInvalidation {
        tenant_id,
        db_id,
        schema_id,
        table_id: logical_table,
        new_epoch,
      });
    }
    // Every other metadata row changes a namespace object the table cache does
    // not address directly. Clearing at the event epoch is the only sound
    // response; the next access repopulates the affected descriptors.
    Some(CatalogInvalidation {
      tenant_id: 0,
      db_id: 0,
      schema_id: 0,
      table_id: 0,
      new_epoch: 0,
    })
  }
}
