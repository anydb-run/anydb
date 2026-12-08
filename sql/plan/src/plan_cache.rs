//! Per-core shared parameterized plan cache.
//!
//! A plan is reusable only when every session fact that changes name
//! resolution or row security matches, so the key pins the catalog epoch, the
//! tenant/database/role identity, the row-security bypass, the effective
//! `search_path`, the session time zone, the bind-parameter types and the
//! normalized statement text. The cache lives behind one [`Rc`] per reactor;
//! owners never share it across cores.

use core::{cell::RefCell, mem};
use std::rc::Rc;

use anydb_base::{DatabaseId, EngineKind, RoleId, SqlType, TenantId};
use ihash::{HashMap, HashMapExt};

use crate::ir::PlanIr;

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
}

/// One cached plan and its CLOCK reference bit.
#[derive(Debug)]
struct Entry {
  plan: Rc<PlanIr>,
  referenced: bool,
}

/// Bounded cache with CLOCK eviction.
#[derive(Debug)]
pub struct PlanCache {
  entry_li: HashMap<PlanKey, Entry>,
  ring: Vec<PlanKey>,
  hand: usize,
  capacity: usize,
  hit_cnt: u64,
  miss_cnt: u64,
}

impl PlanCache {
  /// Builds a cache holding at most `capacity` plans.
  pub fn new(capacity: usize) -> Self {
    Self {
      entry_li: HashMap::new(),
      ring: Vec::new(),
      hand: 0,
      capacity: capacity.max(1),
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
  pub fn len(&self) -> usize {
    self.entry_li.len()
  }

  /// Whether the cache holds no plan.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.entry_li.is_empty()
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

  /// Looks up one plan and marks its entry referenced.
  pub fn get(&mut self, key: &PlanKey) -> Option<Rc<PlanIr>> {
    match self.entry_li.get_mut(key) {
      Some(entry) => {
        entry.referenced = true;
        self.hit_cnt = self.hit_cnt.saturating_add(1);
        Some(Rc::clone(&entry.plan))
      }
      None => {
        self.miss_cnt = self.miss_cnt.saturating_add(1);
        None
      }
    }
  }

  /// Returns the cached plan or builds, stores and returns a new one.
  ///
  /// A builder that returns `None` leaves the cache unchanged and still
  /// counts as a miss.
  pub fn get_or_insert(
    &mut self,
    key: PlanKey,
    build: impl FnOnce(&PlanKey) -> Option<Rc<PlanIr>>,
  ) -> Option<Rc<PlanIr>> {
    if let Some(plan) = self.get(&key) {
      return Some(plan);
    }
    let plan = build(&key)?;
    self.insert(key, Rc::clone(&plan));
    Some(plan)
  }

  /// Stores one plan, evicting the first unreferenced CLOCK slot when full.
  pub fn insert(&mut self, key: PlanKey, plan: Rc<PlanIr>) {
    if let Some(entry) = self.entry_li.get_mut(&key) {
      entry.plan = plan;
      entry.referenced = true;
      return;
    }
    if self.entry_li.len() >= self.capacity {
      let slot = self.evict_slot();
      let old = mem::replace(&mut self.ring[slot], key.clone());
      self.entry_li.remove(&old);
    } else {
      self.ring.push(key.clone());
    }
    self.entry_li.insert(
      key,
      Entry {
        plan,
        referenced: false,
      },
    );
  }

  /// Drops every plan whose key is not from `epoch`.
  pub fn retain_epoch(&mut self, epoch: u64) {
    self.entry_li.retain(|key, _| key.epoch == epoch);
    let mut ring: Vec<PlanKey> = self.entry_li.keys().cloned().collect();
    ring.sort_unstable_by(|left, right| left.normalized_sql.cmp(&right.normalized_sql));
    self.ring = ring;
    self.hand = 0;
  }

  /// Drops every cached plan.
  pub fn clear(&mut self) {
    self.entry_li.clear();
    self.ring.clear();
    self.hand = 0;
  }

  /// Finds a ring slot to overwrite, clearing reference bits on the way.
  fn evict_slot(&mut self) -> usize {
    loop {
      let slot = self.hand;
      self.hand = (self.hand + 1) % self.ring.len();
      let key = &self.ring[slot];
      match self.entry_li.get_mut(key) {
        Some(entry) if entry.referenced => entry.referenced = false,
        Some(_) => return slot,
        // An entry removed by `retain_epoch` leaves a stale ring slot.
        None => return slot,
      }
    }
  }
}

/// Handle shared by every session on one reactor.
pub type SharedPlanCache = Rc<RefCell<PlanCache>>;

/// Builds a per-core shared plan cache.
pub fn shared_plan_cache(capacity: usize) -> SharedPlanCache {
  Rc::new(RefCell::new(PlanCache::new(capacity)))
}
