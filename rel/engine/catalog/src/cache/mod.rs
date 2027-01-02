//! Per-core bounded LRU metadata cache and cross-core invalidation.
//!
//! The cache is a fixed-capacity intrusive list over a compact slot table plus
//! a `hashbrown` index, so a hit, an insert and an eviction are O(1) and
//! allocate nothing once the capacity is reached. Secondary `org`/`db`/`schema`/
//! `table` indexes keep every scoped invalidation O(k) without scanning the LRU.
//!
//! Invalidation travels as a plain `Copy` POD with no `Arc`, atomic or
//! thread-local storage, which keeps every SQL worker core single-owner.

mod epoch;
mod reclaim;
mod state;

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_base::{DatabaseId, Error as BaseError, OrgId, SchemaId, TableId};
use anydb_cdc::InvalidationKey;
use hio_exec::{ExecError, ReclaimId, try_register_reclaim, unregister_reclaim};
use wsieve::WSieve;

pub use self::epoch::EpochFenceMap;
use self::{
  reclaim::make_reclaim,
  state::{EntryIndex, NameIndex, NameKey},
};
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

  /// Projects this catalog invalidation onto its compact CDC wire [`InvalidationKey`].
  #[inline]
  pub fn to_invalidation_key(self) -> InvalidationKey {
    match self {
      Self::All { .. } => InvalidationKey::All,
      Self::Table {
        org_id,
        db_id,
        schema_id,
        table_id,
        new_epoch,
      } => InvalidationKey::Table {
        org_id: OrgId::new(org_id),
        db_id: DatabaseId::new(db_id),
        schema_id: SchemaId::new(schema_id),
        table_id: TableId::new(table_id),
        new_epoch,
      },
      Self::Schema {
        org_id,
        db_id,
        schema_id,
      } => InvalidationKey::Schema {
        org_id: OrgId::new(org_id),
        db_id: DatabaseId::new(db_id),
        schema_id: SchemaId::new(schema_id),
      },
      Self::Database { org_id, db_id } => InvalidationKey::Database {
        org_id: OrgId::new(org_id),
        db_id: DatabaseId::new(db_id),
      },
      Self::Org { org_id } => InvalidationKey::Org {
        org_id: OrgId::new(org_id),
      },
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

struct PayloadCache {
  entry: Rc<RefCell<WSieve<TableKey, Rc<CachedTable>>>>,
  entry_idx: Rc<RefCell<EntryIndex>>,
  name_lru: RefCell<WSieve<NameKey, Option<TableId>>>,
  name_idx: RefCell<NameIndex>,
  reclaim: Option<ReclaimId>,
}

impl Drop for PayloadCache {
  fn drop(&mut self) {
    if let Some(id) = self.reclaim.take() {
      unregister_reclaim(id);
    }
  }
}

impl PayloadCache {
  fn new(cap: usize) -> Result<Self> {
    let sieve = WSieve::try_new(cap, cap).map_err(|_| Error::Capacity { cap })?;
    let entry = Rc::new(RefCell::new(sieve));
    let entry_idx = Rc::new(RefCell::new(EntryIndex::default()));
    let reclaim = match try_register_reclaim(Rc::new(make_reclaim(
      Rc::clone(&entry),
      Rc::clone(&entry_idx),
    ))) {
      Ok(id) => Some(id),
      Err(ExecError::NoExecutor) => None,
      Err(err) => return Err(Error::Wire(BaseError::Io(err.into()))),
    };
    let name_cap = cap.saturating_mul(4).max(64);
    Ok(Self {
      entry,
      entry_idx,
      name_lru: RefCell::new(WSieve::with_capacity_clamped(name_cap)),
      name_idx: RefCell::new(NameIndex::default()),
      reclaim,
    })
  }
}

/// Per-core L1 metadata cache backed by a lightweight `EpochFenceMap`.
///
/// The payload LRU and secondary name indexes are allocated lazily on first
/// write and can be disabled altogether via [`Self::disable_payload_cache`]
/// when the caller owns a separate authoritative directory.
pub struct CatalogCache {
  capacity: usize,
  fence: EpochFenceMap,
  payload_enabled: Cell<bool>,
  payload: RefCell<Option<Box<PayloadCache>>>,
  name_gen: Cell<u64>,
}

impl CatalogCache {
  /// Creates a cache with the given entry capacity (payload storage allocated lazily).
  pub fn new(cap: usize) -> Result<Self> {
    if cap == 0 || cap >= u32::MAX as usize {
      return Err(Error::Capacity { cap });
    }
    let max_track = cap.saturating_mul(4).max(1024);
    Ok(Self {
      capacity: cap,
      fence: EpochFenceMap::new(max_track),
      payload_enabled: Cell::new(true),
      payload: RefCell::new(None),
      name_gen: Cell::new(0),
    })
  }

  /// Creates a fence-only cache that never allocates payload LRU tables.
  #[must_use]
  pub fn new_fence_only(max_track: usize) -> Self {
    Self {
      capacity: 0,
      fence: EpochFenceMap::new(max_track),
      payload_enabled: Cell::new(false),
      payload: RefCell::new(None),
      name_gen: Cell::new(0),
    }
  }

  /// Borrows the lightweight zero-payload invalidation fence map.
  #[inline]
  pub fn fence(&self) -> &EpochFenceMap {
    &self.fence
  }

  /// Disables payload caching and releases any allocated LRU/secondary indexes.
  #[inline]
  pub fn disable_payload_cache(&self) {
    self.payload_enabled.set(false);
    *self.payload.borrow_mut() = None;
  }

  /// Returns `true` when payload LRU tables are currently allocated.
  #[inline]
  pub fn has_payload_cache(&self) -> bool {
    self.payload.borrow().is_some()
  }

  fn with_payload<R>(&self, f: impl FnOnce(&PayloadCache) -> R) -> Option<R> {
    let slot = self.payload.borrow();
    slot.as_deref().map(f)
  }

  fn ensure_payload<R>(&self, f: impl FnOnce(&PayloadCache) -> R) -> Option<R> {
    if !self.payload_enabled.get() {
      return None;
    }
    let mut slot = self.payload.borrow_mut();
    if slot.is_none() {
      let created = match PayloadCache::new(self.capacity) {
        Ok(created) => created,
        Err(_) => {
          self.payload_enabled.set(false);
          return None;
        }
      };
      *slot = Some(Box::new(created));
    }
    slot.as_deref().map(f)
  }

  /// Number of resident tables.
  #[inline]
  pub fn len(&self) -> usize {
    self
      .with_payload(|p| p.entry.borrow().len())
      .unwrap_or_default()
  }

  /// Whether no table is resident.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self
      .with_payload(|p| p.entry.borrow().is_empty())
      .is_none_or(|b| b)
  }

  /// Capacity in entries.
  #[inline]
  pub fn capacity(&self) -> usize {
    self.capacity
  }

  /// Reads one table and marks it most recently used.
  #[inline]
  pub fn get(&self, key: TableKey) -> Option<Rc<TableMeta>> {
    self.with_payload(|p| {
      p.entry
        .borrow_mut()
        .get(&key)
        .map(|cached| Rc::clone(&cached.meta))
    })?
  }

  /// Reads one cached entry, extension list included, with zero copy.
  #[inline]
  pub fn get_cached(&self, key: TableKey) -> Option<Rc<CachedTable>> {
    self.with_payload(|p| p.entry.borrow_mut().get(&key).cloned())?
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
    let hash = WSieve::<NameKey, Option<TableId>>::hash_key(&(org_id, db_id, schema_id, name));
    self.with_payload(|p| {
      p.name_lru.borrow_mut().touch_hashed(
        hash,
        |stored| {
          stored.org_id == org_id
            && stored.db_id == db_id
            && stored.schema_id == schema_id
            && stored.name.as_str() == name
        },
        |&hint| hint,
      )
    })?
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

  /// Remembers that one table name does not exist.
  pub fn name_remember_absent(&self, org_id: u64, db_id: u64, schema_id: u64, name: &str) {
    self.insert_name(org_id, db_id, schema_id, name, None);
  }

  /// Current generation of the lazy name hint map.
  #[inline]
  pub fn name_generation(&self) -> u64 {
    self.name_gen.get()
  }

  #[inline]
  fn bump_name_gen(&self) {
    self.name_gen.set(self.name_gen.get().saturating_add(1));
  }

  /// Removes a batch of `NameKey`s produced by `NameIndex::take_*` from `name_lru`.
  fn remove_taken_names(p: &PayloadCache, keys: Vec<NameKey>) {
    let mut name_lru = p.name_lru.borrow_mut();
    let mut idx = p.name_idx.borrow_mut();
    for key in keys {
      if let Some((_, hint, _)) = name_lru.remove(&key) {
        idx.untrack_with_hint(&key, hint);
      }
    }
  }

  /// Bounded O(1) insert of one name hint (never wipes sibling tenants).
  fn insert_name(
    &self,
    org_id: u64,
    db_id: u64,
    schema_id: u64,
    name: &str,
    table_id: Option<TableId>,
  ) {
    self.ensure_payload(|p| {
      let key = NameKey::new(org_id, db_id, schema_id, name);
      let mut name_lru = p.name_lru.borrow_mut();
      let mut idx = p.name_idx.borrow_mut();
      if let Some(prev) = name_lru.peek(&key).copied() {
        if prev != table_id {
          idx.untrack_kind(&key, prev);
          idx.track_kind(&key, table_id);
        }
        let _ = name_lru.insert_on_evict(key, table_id, 1, |ev_key, ev_val, _| {
          idx.untrack(&ev_key, ev_val);
        });
        return;
      }
      if name_lru
        .insert_on_evict(key.clone(), table_id, 1, |ev_key, ev_val, _| {
          idx.untrack(&ev_key, ev_val);
        })
        .is_ok()
      {
        idx.track(&key, table_id);
      }
    });
  }

  /// Drops one name hint so the next lookup rescans the directory.
  pub fn name_forget(&self, org_id: u64, db_id: u64, schema_id: u64, name: &str) -> bool {
    let removed = self
      .with_payload(|p| {
        let key = NameKey::new(org_id, db_id, schema_id, name);
        let removed = p
          .name_lru
          .borrow_mut()
          .remove(&key)
          .map(|(_, hint, _)| hint);
        if let Some(hint) = removed {
          p.name_idx.borrow_mut().untrack(&key, hint);
        }
        removed.is_some()
      })
      .is_some_and(|b| b);
    self.bump_name_gen();
    removed
  }

  /// Returns the current invalidation watermark observed for `key`.
  #[inline]
  pub fn observed_epoch(&self, key: TableKey) -> u64 {
    self.fence.observed_epoch(key)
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
    if !self.payload_enabled.get() {
      return None;
    }
    let key = TableKey::new(meta.org_id, meta.db_id, meta.schema_id, meta.table_id);
    self.insert_entry(key, Rc::new(CachedTable::new(meta, ext_li)))
  }

  /// Inserts one table and its extensions only when still fresh.
  pub fn put_with_ext_if_fresh(
    &self,
    meta: TableMeta,
    ext_li: TableExtList,
    observed: u64,
  ) -> bool {
    let key = TableKey::new(meta.org_id, meta.db_id, meta.schema_id, meta.table_id);
    if self.fence.observed_epoch(key) != observed {
      return false;
    }
    if self.payload_enabled.get() {
      let _ = self.insert_entry(key, Rc::new(CachedTable::new(meta, ext_li)));
    }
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
    if self.fence.observed_epoch(key) != observed {
      return false;
    }
    if self.payload_enabled.get() {
      let _ = self.insert_entry(key, cached);
    }
    true
  }

  fn insert_entry(
    &self,
    key: TableKey,
    cached: Rc<CachedTable>,
  ) -> Option<(TableKey, Rc<CachedTable>)> {
    self
      .ensure_payload(|p| {
        let mut evicted = None;
        let inserted = p
          .entry
          .borrow_mut()
          .insert_on_evict(key, cached, 1, |ev_key, ev_val, _| {
            evicted = Some((ev_key, ev_val));
          })
          .is_ok();
        if !inserted {
          return None;
        }
        let mut idx = p.entry_idx.borrow_mut();
        if let Some((ev_key, _)) = &evicted {
          idx.untrack(*ev_key);
        }
        idx.track(key);
        evicted
      })
      .flatten()
  }

  /// Drops one table.
  #[inline]
  pub fn remove(&self, key: TableKey) -> Option<Rc<CachedTable>> {
    self.remove_advancing(key)
  }

  /// Drops one table and advances its invalidation watermark.
  fn remove_advancing(&self, key: TableKey) -> Option<Rc<CachedTable>> {
    self.fence.advance_key(key);
    self.bump_name_gen();
    self
      .with_payload(|p| {
        let removed = p.entry.borrow_mut().remove(&key).map(|(_, val, _)| val);
        if removed.is_some() {
          p.entry_idx.borrow_mut().untrack(key);
        }
        let keys = p.name_idx.borrow_mut().take_table_in_schema(
          key.org_id,
          key.db_id,
          key.schema_id,
          key.table_id,
        );
        let mut name_lru = p.name_lru.borrow_mut();
        for name_key in keys {
          let _ = name_lru.remove(&name_key);
        }
        removed
      })
      .flatten()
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
      } => self.remove_advancing(TableKey {
        org_id,
        db_id,
        schema_id,
        table_id,
      }),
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

  /// Drops every table of one schema in O(k) and returns the evicted count.
  pub fn remove_schema(&self, org_id: u64, db_id: u64, schema_id: u64) -> usize {
    self.fence.advance_schema(org_id, db_id, schema_id);
    self.bump_name_gen();
    self
      .with_payload(|p| {
        let name_keys = p
          .name_idx
          .borrow_mut()
          .take_schema(org_id, db_id, schema_id);
        Self::remove_taken_names(p, name_keys);
        let mut entry = p.entry.borrow_mut();
        let mut removed = 0_usize;
        p.entry_idx
          .borrow_mut()
          .take_schema(org_id, db_id, schema_id, |key| {
            if entry.remove(&key).is_some() {
              removed = removed.saturating_add(1);
            }
          });
        removed
      })
      .unwrap_or_default()
  }

  /// Drops every table of one database in O(k) and returns the evicted count.
  pub fn remove_db(&self, org_id: u64, db_id: u64) -> usize {
    self.fence.advance_db(org_id, db_id);
    self.bump_name_gen();
    self
      .with_payload(|p| {
        let name_keys = p.name_idx.borrow_mut().take_db(org_id, db_id);
        Self::remove_taken_names(p, name_keys);
        let mut entry = p.entry.borrow_mut();
        let mut removed = 0_usize;
        p.entry_idx.borrow_mut().take_db(org_id, db_id, |key| {
          if entry.remove(&key).is_some() {
            removed = removed.saturating_add(1);
          }
        });
        removed
      })
      .unwrap_or_default()
  }

  /// Drops every cached table and name hint of one org in O(k).
  pub fn remove_org(&self, org_id: u64) -> usize {
    self.fence.advance_org(org_id);
    self.bump_name_gen();
    self
      .with_payload(|p| {
        let name_keys = p.name_idx.borrow_mut().take_org(org_id);
        Self::remove_taken_names(p, name_keys);
        let mut entry = p.entry.borrow_mut();
        let mut removed = 0_usize;
        p.entry_idx.borrow_mut().take_org(org_id, |key| {
          if entry.remove(&key).is_some() {
            removed = removed.saturating_add(1);
          }
        });
        removed
      })
      .unwrap_or_default()
  }

  /// Drops every cached schema entry of one table in O(k) and returns the evicted count.
  pub fn remove_table_id(&self, org_id: OrgId, db_id: DatabaseId, table_id: TableId) -> usize {
    self
      .fence
      .advance_table_id(org_id.get(), db_id.get(), table_id.get());
    self.bump_name_gen();
    self
      .with_payload(|p| {
        let name_keys =
          p.name_idx
            .borrow_mut()
            .take_table_in_db(org_id.get(), db_id.get(), table_id.get());
        let mut name_lru = p.name_lru.borrow_mut();
        for name_key in name_keys {
          let _ = name_lru.remove(&name_key);
        }
        drop(name_lru);
        let mut entry = p.entry.borrow_mut();
        let mut removed = 0_usize;
        p.entry_idx
          .borrow_mut()
          .take_table(org_id.get(), db_id.get(), table_id.get(), |key| {
            if entry.remove(&key).is_some() {
              removed = removed.saturating_add(1);
            }
          });
        removed
      })
      .unwrap_or_default()
  }

  /// Trims the cache to half its capacity while keeping secondary indexes exact.
  pub fn reclaim(&self) {
    self.with_payload(|p| {
      let evicted = {
        let mut entry = p.entry.borrow_mut();
        let target = entry.max_entry() / 2;
        entry.trim_to_len(target)
      };
      let mut idx = p.entry_idx.borrow_mut();
      for (key, ..) in evicted {
        idx.untrack(key);
      }
    });
  }

  /// Drops every resident table and advances the invalidation watermark.
  pub fn clear(&self) {
    self.clear_at();
  }

  /// Drops every resident table and advances the local fence by one tick.
  fn clear_at(&self) {
    self.fence.advance_all();
    self.bump_name_gen();
    self.with_payload(|p| {
      p.name_lru.borrow_mut().clear();
      p.name_idx.borrow_mut().clear();
      p.entry.borrow_mut().clear();
      p.entry_idx.borrow_mut().clear();
    });
  }
}
