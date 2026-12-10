//! Per-core shared parameterized plan cache.
//!
//! A plan is reusable only when every session fact that changes name
//! resolution or row security matches, so the key pins the catalog epoch, the
//! tenant/database/role identity, the row-security bypass, the effective
//! `search_path`, the session time zone, the bind-parameter types and the
//! normalized statement text. The cache lives behind one [`Rc`] per reactor;
//! owners never share it across cores.
//!
//! Lookups borrow every key component through [`PlanKeyRef`], so a probe never
//! allocates and each stored key exists exactly once.

use core::{
  cell::RefCell,
  hash::{Hash, Hasher},
};
use std::rc::Rc;

use anydb_base::{DatabaseId, EngineKind, RoleId, SqlType, TenantId};
use hashbrown::HashTable;
use ihash::IHasher;

/// Everything that makes a cached plan invalid when it changes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PlanKey {
  /// Engine that produced the plan.
  ///
  /// One shared cache can serve several dialects of the same core, so the
  /// engine must be part of the key even when every other fact matches.
  pub engine: EngineKind,
  /// Catalog epoch; a DDL or statistics change bumps it.
  pub epoch: u64,
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Current database.
  pub db_id: DatabaseId,
  /// Authenticated role.
  pub role_id: RoleId,
  /// Whether the role bypasses row security.
  pub bypass_rls: bool,
  /// Effective `search_path` joined by `,`.
  pub schema_path: String,
  /// Session time zone.
  pub time_zone: String,
  /// Bind-parameter types in placeholder order.
  pub param_type_li: Vec<SqlType>,
  /// Statement text with literals replaced by placeholders.
  pub normalized_sql: String,
}

/// Borrowed lookup form of [`PlanKey`] that never clones a field.
#[derive(Debug, Clone, Copy)]
pub struct PlanKeyRef<'a> {
  /// Engine that produced the plan.
  pub engine: EngineKind,
  /// Catalog epoch.
  pub epoch: u64,
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Current database.
  pub db_id: DatabaseId,
  /// Authenticated role.
  pub role_id: RoleId,
  /// Whether the role bypasses row security.
  pub bypass_rls: bool,
  /// Effective `search_path`.
  pub schema_path: &'a str,
  /// Session time zone.
  pub time_zone: &'a str,
  /// Bind-parameter types.
  pub param_type_li: &'a [SqlType],
  /// Normalized statement text.
  pub normalized_sql: &'a str,
}

impl Hash for PlanKeyRef<'_> {
  fn hash<H: Hasher>(&self, state: &mut H) {
    // Field order matches the derived `Hash` of `PlanKey`; `String` and `Vec`
    // hash exactly like their borrowed `str` and slice forms.
    self.engine.hash(state);
    self.epoch.hash(state);
    self.tenant_id.hash(state);
    self.db_id.hash(state);
    self.role_id.hash(state);
    self.bypass_rls.hash(state);
    self.schema_path.hash(state);
    self.time_zone.hash(state);
    self.param_type_li.hash(state);
    self.normalized_sql.hash(state);
  }
}

impl PlanKey {
  /// Builds a key from a normalized statement and its parameter types.
  pub fn new(scope: PlanScope, param_type_li: Vec<SqlType>, normalized_sql: &str) -> Self {
    Self {
      engine: scope.engine,
      epoch: scope.epoch,
      tenant_id: scope.tenant_id,
      db_id: scope.db_id,
      role_id: scope.role_id,
      bypass_rls: scope.bypass_rls,
      schema_path: scope.schema_path,
      time_zone: scope.time_zone,
      param_type_li,
      normalized_sql: normalized_sql.to_owned(),
    }
  }

  /// Borrows this key for an allocation-free lookup.
  #[inline]
  pub fn as_ref(&self) -> PlanKeyRef<'_> {
    PlanKeyRef {
      engine: self.engine,
      epoch: self.epoch,
      tenant_id: self.tenant_id,
      db_id: self.db_id,
      role_id: self.role_id,
      bypass_rls: self.bypass_rls,
      schema_path: &self.schema_path,
      time_zone: &self.time_zone,
      param_type_li: &self.param_type_li,
      normalized_sql: &self.normalized_sql,
    }
  }

  /// Whether this key equals a borrowed probe.
  #[inline]
  fn eq_ref(&self, other: &PlanKeyRef<'_>) -> bool {
    self.engine == other.engine
      && self.epoch == other.epoch
      && self.tenant_id == other.tenant_id
      && self.db_id == other.db_id
      && self.role_id == other.role_id
      && self.bypass_rls == other.bypass_rls
      && self.schema_path == other.schema_path
      && self.time_zone == other.time_zone
      && self.param_type_li == other.param_type_li
      && self.normalized_sql == other.normalized_sql
  }
}

/// Session identity part of a [`PlanKey`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PlanScope {
  /// Engine whose dialect bound the statement.
  pub engine: EngineKind,
  /// Catalog epoch.
  pub epoch: u64,
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Current database.
  pub db_id: DatabaseId,
  /// Authenticated role.
  pub role_id: RoleId,
  /// Whether the role bypasses row security.
  pub bypass_rls: bool,
  /// Effective `search_path` joined by `,`.
  pub schema_path: String,
  /// Session time zone.
  pub time_zone: String,
}

impl PlanScope {
  /// Builds a scope for `engine` with an empty search path and the `UTC` time
  /// zone.
  ///
  /// The engine is explicit because one cache can serve several dialects; a
  /// default would silently tag a non-PostgreSQL plan as `Pg`.
  pub fn new(
    engine: EngineKind,
    epoch: u64,
    tenant_id: TenantId,
    db_id: DatabaseId,
    role_id: RoleId,
    bypass_rls: bool,
  ) -> Self {
    Self {
      engine,
      epoch,
      tenant_id,
      db_id,
      role_id,
      bypass_rls,
      schema_path: String::new(),
      time_zone: String::from("UTC"),
    }
  }

  /// Replaces the engine that owns the plan.
  #[must_use]
  pub const fn with_engine(mut self, engine: EngineKind) -> Self {
    self.engine = engine;
    self
  }

  /// Replaces the effective search path.
  #[must_use]
  pub fn with_path(mut self, schema_path: &str) -> Self {
    self.schema_path = schema_path.to_owned();
    self
  }

  /// Replaces the session time zone.
  #[must_use]
  pub fn with_time_zone(mut self, time_zone: &str) -> Self {
    self.time_zone = time_zone.to_owned();
    self
  }
}

/// One cached value and its CLOCK reference bit.
#[derive(Debug)]
struct KeySlot<V> {
  key: PlanKey,
  hash: u64,
  value: Rc<V>,
  referenced: bool,
}

/// Bounded cache with CLOCK eviction.
///
/// The hash index stores only a slot number, so every [`PlanKey`] lives once
/// in `slot_li`; a lookup probes with [`PlanKeyRef`] and touches the stored key
/// only to confirm a hash match. `hashbrown` maintains the index load factor,
/// so deletions never leave tombstones behind.
#[derive(Debug)]
pub struct PlanCache<V> {
  slot_li: Vec<Option<KeySlot<V>>>,
  free_li: Vec<u32>,
  table: HashTable<u32>,
  ring: Vec<u32>,
  hand: usize,
  capacity: usize,
  live_cnt: usize,
  hit_cnt: u64,
  miss_cnt: u64,
}

impl<V> PlanCache<V> {
  /// Builds a cache holding at most `capacity` plans.
  pub fn new(capacity: usize) -> Self {
    let capacity = capacity.max(1);
    Self {
      slot_li: Vec::with_capacity(capacity),
      free_li: Vec::new(),
      table: HashTable::with_capacity(capacity),
      ring: Vec::with_capacity(capacity),
      hand: 0,
      capacity,
      live_cnt: 0,
      hit_cnt: 0,
      miss_cnt: 0,
    }
  }

  /// Maximum number of cached plans.
  #[inline]
  pub const fn capacity(&self) -> usize {
    self.capacity
  }

  /// Number of cached plans.
  #[inline]
  pub const fn len(&self) -> usize {
    self.live_cnt
  }

  /// Whether the cache holds no plan.
  #[inline]
  pub const fn is_empty(&self) -> bool {
    self.live_cnt == 0
  }

  /// Successful lookups since construction.
  #[inline]
  pub const fn hit_cnt(&self) -> u64 {
    self.hit_cnt
  }

  /// Failed lookups since construction.
  #[inline]
  pub const fn miss_cnt(&self) -> u64 {
    self.miss_cnt
  }

  /// Fraction of lookups that hit; zero before the first lookup.
  pub fn hit_rate(&self) -> f64 {
    let total = self.hit_cnt.saturating_add(self.miss_cnt);
    if total == 0 {
      return 0.0;
    }
    self.hit_cnt as f64 / total as f64
  }

  /// Looks up one owned key and marks its entry referenced.
  pub fn get(&mut self, key: &PlanKey) -> Option<Rc<V>> {
    self.get_ref(key.as_ref())
  }

  /// Looks up one borrowed key without allocating.
  pub fn get_ref(&mut self, key: PlanKeyRef<'_>) -> Option<Rc<V>> {
    let Some(slot) = self.find(&key) else {
      self.miss_cnt = self.miss_cnt.saturating_add(1);
      return None;
    };
    self.hit_cnt = self.hit_cnt.saturating_add(1);
    let slot = self.slot_li[slot as usize].as_mut()?;
    slot.referenced = true;
    Some(Rc::clone(&slot.value))
  }

  /// Returns the cached plan or builds, stores and returns a new one.
  ///
  /// A builder that returns `None` leaves the cache unchanged and still
  /// counts as a miss.
  pub fn get_or_insert(
    &mut self,
    key: PlanKey,
    build: impl FnOnce(&PlanKey) -> Option<Rc<V>>,
  ) -> Option<Rc<V>> {
    if let Some(value) = self.get(&key) {
      return Some(value);
    }
    let value = build(&key)?;
    self.insert(key, Rc::clone(&value));
    Some(value)
  }

  /// Stores one value, evicting the first unreferenced CLOCK slot when full.
  pub fn insert(&mut self, key: PlanKey, value: Rc<V>) {
    let hash = hash_key(&key);
    if let Some(slot) = self.find_hash(&key.as_ref(), hash) {
      if let Some(entry) = self.slot_li[slot as usize].as_mut() {
        entry.value = value;
        entry.referenced = true;
      }
      return;
    }
    let slot = if self.live_cnt >= self.capacity {
      self.evict_slot()
    } else {
      let slot = self.alloc_slot();
      self.live_cnt = self.live_cnt.saturating_add(1);
      slot
    };
    self.write_slot(slot, key, hash, value);
  }

  /// Drops every plan whose key is not from `epoch`.
  pub fn retain_epoch(&mut self, epoch: u64) {
    if self
      .slot_li
      .iter()
      .flatten()
      .all(|slot| slot.key.epoch == epoch)
    {
      return;
    }
    let mut live_cnt = 0;
    for (index, slot) in self.slot_li.iter_mut().enumerate() {
      match slot {
        Some(entry) if entry.key.epoch == epoch => live_cnt += 1,
        Some(_) => {
          *slot = None;
          self.free_li.push(index as u32);
        }
        None => {}
      }
    }
    self.live_cnt = live_cnt;
    self
      .ring
      .retain(|slot| self.slot_li[*slot as usize].is_some());
    let slot_li = &self.slot_li;
    self.table.retain(|slot| slot_li[*slot as usize].is_some());
    self.hand = 0;
  }

  /// Drops every cached plan.
  pub fn clear(&mut self) {
    self.slot_li.clear();
    self.free_li.clear();
    self.table.clear();
    self.ring.clear();
    self.hand = 0;
    self.live_cnt = 0;
  }

  /// Probes the index for one borrowed key.
  fn find(&self, key: &PlanKeyRef<'_>) -> Option<u32> {
    self.find_hash(key, hash_ref(key))
  }

  /// Probes the index for a known hash and key.
  fn find_hash(&self, key: &PlanKeyRef<'_>, hash: u64) -> Option<u32> {
    self
      .table
      .find(hash, |&slot| {
        self.slot_li[slot as usize]
          .as_ref()
          .is_some_and(|entry| entry.key.eq_ref(key))
      })
      .copied()
  }

  /// Reserves one key slot.
  fn alloc_slot(&mut self) -> u32 {
    if let Some(index) = self.free_li.pop() {
      return index;
    }
    let index = self.slot_li.len() as u32;
    self.slot_li.push(None);
    index
  }

  /// Stores one key and value in a reserved slot and indexes it.
  fn write_slot(&mut self, slot: u32, key: PlanKey, hash: u64, value: Rc<V>) {
    if self.slot_li[slot as usize].is_none() {
      self.ring.push(slot);
    }
    self.slot_li[slot as usize] = Some(KeySlot {
      key,
      hash,
      value,
      referenced: false,
    });
    let slot_li = &self.slot_li;
    self.table.insert_unique(hash, slot, |&index| {
      slot_li[index as usize]
        .as_ref()
        .map_or(0, |entry| entry.hash)
    });
  }

  /// Finds a ring slot to overwrite, clearing reference bits on the way.
  ///
  /// The victim is returned without leaving the ring or clearing its key slot;
  /// the caller overwrites it in place, so the ring never shifts and the hand
  /// always advances past exactly one entry.
  fn evict_slot(&mut self) -> u32 {
    loop {
      let position = self.hand;
      self.hand = (self.hand + 1) % self.ring.len();
      let slot = self.ring[position];
      let entry = match self.slot_li[slot as usize].as_mut() {
        Some(entry) => entry,
        None => continue,
      };
      if entry.referenced {
        entry.referenced = false;
        continue;
      }
      let hash = entry.hash;
      if let Ok(removed) = self.table.find_entry(hash, |&index| index == slot) {
        removed.remove();
      }
      return slot;
    }
  }
}

/// Hashes one owned key.
fn hash_key(key: &PlanKey) -> u64 {
  let mut hasher = IHasher::new();
  key.hash(&mut hasher);
  hasher.finish()
}

/// Hashes one borrowed key with the same field order.
fn hash_ref(key: &PlanKeyRef<'_>) -> u64 {
  let mut hasher = IHasher::new();
  key.hash(&mut hasher);
  hasher.finish()
}

/// Handle shared by every session on one reactor.
pub type SharedPlanCache<V> = Rc<RefCell<PlanCache<V>>>;

/// Builds a per-core shared plan cache.
pub fn shared_plan_cache<V>(capacity: usize) -> SharedPlanCache<V> {
  Rc::new(RefCell::new(PlanCache::new(capacity)))
}
