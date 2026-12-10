//! Per-core bounded LRU metadata cache and cross-core invalidation.
//!
//! The cache is a fixed-capacity intrusive list over a compact slot table plus
//! a `hashbrown` index, so a hit, an insert and an eviction are O(1) and
//! allocate nothing once the capacity is reached. A reclaim hook returns half
//! of the slots when the executor is idle or shutting down. Containers start
//! small and grow lazily up to the configured bound instead of pre-allocating
//! megabytes for an idle core.
//!
//! Invalidation travels as a plain `Copy` POD with no `Arc`, atomic or
//! thread-local storage, which keeps every SQL worker core single-owner.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_base::{BoundedLru, DatabaseId, KeyRange, TableId, TenantId};
use anydb_kv::CdcEvent;
use hipstr::LocalHipStr;
use ihash::HashMap;

use crate::{
  error::{Error, Result},
  key::{
    META_OBJECT_TABLE_END, SYS_META_DB, SYS_META_OBJ, SYS_META_OID, SYS_META_SCHEMA, SYS_META_VIEW,
    SYS_SCHEMA_DIFF, SYS_SCHEMA_VER, is_meta_table, meta_stream_range, parse_db_key,
    parse_meta_object_key, parse_obj_key, parse_oid_db_key, parse_schema_key, parse_schema_ver_key,
    table_id_of,
  },
  model::{ObjHeader, SchemaDiff, TableExtList, TableKey, TableMeta},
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
    /// Tenant identifier.
    tenant_id: u64,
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
    /// Tenant identifier.
    tenant_id: u64,
    /// Database identifier.
    db_id: u64,
    /// Schema identifier.
    schema_id: u64,
  },
  /// One database and every object below it changed.
  Database {
    /// Tenant identifier.
    tenant_id: u64,
    /// Database identifier.
    db_id: u64,
  },
  /// Tenant control-plane identity changed.
  ///
  /// A role, membership or database row change is visible to every SQL worker
  /// core, so a sibling core that already cached this tenant must drop its
  /// descriptors even though the issuing core never touches it directly.
  Tenant {
    /// Tenant identifier.
    tenant_id: u64,
  },
}

impl CatalogInvalidation {
  /// Object identity this message invalidates, if it targets one table.
  #[inline]
  pub fn table_key(self) -> Option<TableKey> {
    match self {
      Self::Table {
        tenant_id,
        db_id,
        schema_id,
        table_id,
        ..
      } => Some(TableKey {
        tenant_id,
        db_id,
        schema_id,
        table_id,
      }),
      Self::All { .. } | Self::Schema { .. } | Self::Database { .. } | Self::Tenant { .. } => None,
    }
  }

  /// Builds a message from one changed table.
  #[inline]
  pub fn from_table(key: TableKey, new_epoch: u64) -> Self {
    Self::Table {
      tenant_id: key.tenant_id,
      db_id: key.db_id,
      schema_id: key.schema_id,
      table_id: key.table_id,
      new_epoch,
    }
  }

  /// Builds a message for one schema.
  #[inline]
  pub fn schema(tenant_id: u64, db_id: u64, schema_id: u64) -> Self {
    Self::Schema {
      tenant_id,
      db_id,
      schema_id,
    }
  }

  /// Builds a message for one database.
  #[inline]
  pub fn database(tenant_id: u64, db_id: u64) -> Self {
    Self::Database { tenant_id, db_id }
  }

  /// Builds a message for one tenant control-plane change.
  #[inline]
  pub fn tenant(tenant_id: u64) -> Self {
    Self::Tenant { tenant_id }
  }

  /// Whether this message clears the whole cache.
  #[inline]
  pub fn is_clear_all(self) -> bool {
    matches!(self, Self::All { .. })
  }
}

/// Key of one lazy table-name hint.
type NameKey = (u64, u64, u64, LocalHipStr<'static>);

/// Bounded name hint map, including negative entries.
type NameSlot = HashMap<NameKey, Option<TableId>>;

/// Per-core L1 metadata cache.
pub struct CatalogCache {
  entry: BoundedLru<TableKey, Rc<CachedTable>>,
  epoch_tick: Cell<u64>,
  global_floor: Cell<u64>,
  min_epoch: RefCell<HashMap<TableKey, u64>>,
  name_slot: RefCell<NameSlot>,
  name_cap: usize,
  name_gen: Cell<u64>,
}

impl CatalogCache {
  /// Creates a cache with the given entry capacity.
  pub fn new(cap: usize) -> Result<Self> {
    Ok(Self {
      entry: BoundedLru::with_reclaim(cap).map_err(|_| Error::Capacity { cap })?,
      epoch_tick: Cell::new(0),
      global_floor: Cell::new(0),
      min_epoch: RefCell::new(HashMap::default()),
      name_slot: RefCell::new(HashMap::default()),
      name_cap: cap.saturating_mul(4).max(64),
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

  /// Reads one `(tenant, db, schema, name)` hint.
  ///
  /// `None` means the name was never resolved, `Some(None)` is a negative
  /// cache hit and `Some(Some(id))` is a resolved table identifier.
  pub fn name_lookup(
    &self,
    tenant_id: u64,
    db_id: u64,
    schema_id: u64,
    name: &str,
  ) -> Option<Option<TableId>> {
    self
      .name_slot
      .borrow()
      .get(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
      .copied()
  }

  /// Remembers one resolved table name.
  pub fn name_remember(
    &self,
    tenant_id: u64,
    db_id: u64,
    schema_id: u64,
    name: &str,
    table_id: TableId,
  ) {
    self.insert_name(tenant_id, db_id, schema_id, name, Some(table_id));
  }

  /// Remembers one resolved table name only when no invalidation intervened.
  ///
  /// The caller captures [`Self::name_generation`] before the directory scan;
  /// a mismatch means the scanned snapshot may predate a committed DDL, so the
  /// hint is dropped instead of hiding the new name.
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
  pub fn name_remember_absent(&self, tenant_id: u64, db_id: u64, schema_id: u64, name: &str) {
    self.insert_name(tenant_id, db_id, schema_id, name, None);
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
  ///
  /// Every invalidation that clears the map also advances this counter, so a
  /// lookup can detect that its scanned snapshot is no longer authoritative.
  #[inline]
  pub fn name_generation(&self) -> u64 {
    self.name_gen.get()
  }

  /// Bounded lazy insert of one name hint.
  fn insert_name(
    &self,
    tenant_id: u64,
    db_id: u64,
    schema_id: u64,
    name: &str,
    table_id: Option<TableId>,
  ) {
    let mut slot = self.name_slot.borrow_mut();
    if slot.len() >= self.name_cap {
      slot.clear();
      self.name_gen.set(self.name_gen.get().saturating_add(1));
    }
    slot.insert(
      (tenant_id, db_id, schema_id, LocalHipStr::from(name)),
      table_id,
    );
  }

  /// Drops every name hint; invalidations are rare and the map is bounded.
  fn clear_name(&self) {
    self.name_slot.borrow_mut().clear();
    self.name_gen.set(self.name_gen.get().saturating_add(1));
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
    self.clear_name();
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
    match msg {
      CatalogInvalidation::All { .. } => {
        self.clear_at();
        None
      }
      CatalogInvalidation::Table {
        tenant_id,
        db_id,
        schema_id,
        table_id,
        ..
      } => {
        let key = TableKey {
          tenant_id,
          db_id,
          schema_id,
          table_id,
        };
        let removed = self.entry.remove(&key);
        self.advance_key_to(key);
        self.clear_name();
        removed
      }
      CatalogInvalidation::Schema {
        tenant_id,
        db_id,
        schema_id,
      } => {
        self.remove_schema(tenant_id, db_id, schema_id);
        None
      }
      CatalogInvalidation::Database { tenant_id, db_id } => {
        self.remove_db(tenant_id, db_id);
        None
      }
      CatalogInvalidation::Tenant { tenant_id } => {
        let _ = self.remove_tenant(tenant_id);
        None
      }
    }
  }

  /// Drops every table of one schema and returns the evicted count.
  pub fn remove_schema(&self, tenant_id: u64, db_id: u64, schema_id: u64) -> usize {
    self.clear_name();
    self.fence_all();
    self
      .entry
      .remove_where(|key, _| {
        key.tenant_id == tenant_id && key.db_id == db_id && key.schema_id == schema_id
      })
      .len()
  }

  /// Drops every table of one database and returns the evicted count.
  ///
  /// The global watermark advances before any entry is removed, so a cold load
  /// that read the database before the delete can never write the stale table
  /// back: its observed epoch is now below the new floor.
  pub fn remove_db(&self, tenant_id: u64, db_id: u64) -> usize {
    self.clear_name();
    self.fence_all();
    self
      .entry
      .remove_where(|key, _| key.tenant_id == tenant_id && key.db_id == db_id)
      .len()
  }

  /// Drops every cached table and name hint of one tenant.
  ///
  /// A tenant control-plane change must not clear sibling tenants: the cache is
  /// partitioned by tenant id, so only that tenant's entries and hints are
  /// removed while the global fence still rejects a concurrent stale load.
  pub fn remove_tenant(&self, tenant_id: u64) -> usize {
    {
      let mut slot = self.name_slot.borrow_mut();
      slot.retain(|(tenant, ..), _| *tenant != tenant_id);
      self.name_gen.set(self.name_gen.get().saturating_add(1));
    }
    self.fence_all();
    self
      .entry
      .remove_where(|key, _| key.tenant_id == tenant_id)
      .len()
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
    self.clear_name();
    self.fence_all();
    self
      .entry
      .remove_where(|key, _| {
        key.tenant_id == tenant_id.get()
          && key.db_id == db_id.get()
          && key.table_id == table_id.get()
      })
      .len()
  }

  /// Advances the global watermark and drops the tracking map.
  fn fence_all(&self) {
    let tick = self.epoch_tick.get().saturating_add(1);
    self.epoch_tick.set(tick);
    self.global_floor.set(tick);
    self.min_epoch.borrow_mut().clear();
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
    self.fence_all();
    self.clear_name();
    self.entry.clear();
  }
}

/// CDC meta-stream helper.
///
/// The infra core is the only subscriber and watches the reserved metadata
/// window. Every committed object event is projected into one targeted `Copy`
/// invalidation message that the mesh broadcasts to SQL worker cores.
pub struct MetaStream;

impl MetaStream {
  /// Observed key range of every system metadata table.
  #[inline]
  pub fn range() -> KeyRange {
    meta_stream_range()
  }

  /// Projects one committed CDC event into an invalidation message.
  pub fn invalidation(event: &CdcEvent) -> Option<CatalogInvalidation> {
    Self::invalidation_of(&event.key, &event.value)
  }

  /// Projects one committed key/value pair into a targeted invalidation.
  ///
  /// This is the allocation-free form shared by the CDC pipeline and the wire
  /// event projection, so neither caller has to rebuild a full `CdcEvent`.
  /// Rows that do not address a cached table produce `None` instead of a
  /// cluster-wide wipe.
  pub fn invalidation_of(key: &[u8], value: &[u8]) -> Option<CatalogInvalidation> {
    let table_id = table_id_of(key)?;
    if !is_meta_table(table_id) {
      return None;
    }
    match table_id {
      SYS_META_OBJ => {
        // A delete carries no value; epoch zero still forces the entry out.
        let new_epoch = ObjHeader::decode(value).map_or(0, |header| header.catalog_epoch);
        let (tenant_id, db_id, schema_id, logical_table) = parse_obj_key(key)?;
        Some(CatalogInvalidation::Table {
          tenant_id,
          db_id,
          schema_id,
          table_id: logical_table,
          new_epoch,
        })
      }
      SYS_META_DB => {
        let (tenant_id, db_id) = parse_db_key(key)?;
        Some(CatalogInvalidation::database(tenant_id, db_id))
      }
      SYS_META_SCHEMA => {
        let (tenant_id, db_id, schema_id) = parse_schema_key(key)?;
        Some(CatalogInvalidation::schema(tenant_id, db_id, schema_id))
      }
      SYS_META_OID => {
        let (tenant_id, db_id) = parse_oid_db_key(key)?;
        Some(CatalogInvalidation::database(tenant_id, db_id))
      }
      SYS_SCHEMA_VER => {
        let (tenant_id, db_id) = parse_schema_ver_key(key)?;
        Some(CatalogInvalidation::database(tenant_id, db_id))
      }
      SYS_SCHEMA_DIFF => {
        let diff = SchemaDiff::decode(value).ok()?;
        Some(CatalogInvalidation::Table {
          tenant_id: diff.tenant_id.get(),
          db_id: diff.db_id.get(),
          schema_id: diff.schema_id.get(),
          table_id: diff.table_id.get(),
          new_epoch: diff.version,
        })
      }
      SYS_META_VIEW..META_OBJECT_TABLE_END => {
        let (tenant_id, db_id, schema_id, _) = parse_meta_object_key(table_id, key)?;
        Some(CatalogInvalidation::schema(tenant_id, db_id, schema_id))
      }
      // Tenant and role identity rows live in the tenant control plane and do
      // not address the table cache.
      _ => None,
    }
  }
}
