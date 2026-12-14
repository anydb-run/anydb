//! Per-core shared parameterized plan cache.
//!
//! A plan is reusable only when every session fact that changes name
//! resolution or row security matches, so the key pins the catalog epoch, the
//! tenant/database/role identity, the row-security bypass, the SQL mode bits,
//! the effective `search_path`, the session time zone, the bind-parameter types
//! and the normalized statement text. The cache lives behind one [`Rc`] per
//! reactor; owners never share it across cores.
//!
//! Lookups borrow every key component through [`PlanKeyRef`], so a probe never
//! allocates and each stored key exists exactly once. [`PlanScopeRef`] adds a
//! borrowed form of the session identity, so building a probe never has to own
//! the search path or the time zone. Eviction and the idle reclaim hook come
//! from [`BoundedLru`].

use core::{
  hash::{Hash, Hasher},
  mem::size_of,
};
use std::{cell::RefCell, rc::Rc};

use anydb_base::{BoundedLru, DatabaseId, EngineKind, RoleId, SqlType, TableId, TenantId};
use anydb_sql_dialect::MariaDbSqlMode;
use ihash::IHasher;
use smallvec::SmallVec;

use crate::ir::{Name, PlanIr, PlanNode, Slot};

mod normalize;

pub use normalize::{NormalizedSql, normalize_sql};

/// Largest plan count a [`BoundedLru`] accepts.
const MAX_CAP: usize = u32::MAX as usize - 1;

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
  /// SQL `sql_mode` bits that change parsing or evaluation.
  pub mode_bits: u64,
  /// Effective `search_path` joined by `,`.
  pub schema_path: String,
  /// Session time zone.
  pub time_zone: String,
  /// Bind-parameter types in placeholder order.
  pub param_type_li: Vec<SqlType>,
  /// Statement text with literals replaced by placeholders.
  pub normalized_sql: String,
  /// Table-version vector of every relation the plan reads.
  ///
  /// A plan is stale only when one of its own tables changes, so a DDL on one
  /// table no longer invalidates every cached plan in the database.
  pub table_ver_li: SmallVec<[(TableId, u64); 4]>,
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
  /// SQL `sql_mode` bits.
  pub mode_bits: u64,
  /// Effective `search_path`.
  pub schema_path: &'a str,
  /// Session time zone.
  pub time_zone: &'a str,
  /// Bind-parameter types.
  pub param_type_li: &'a [SqlType],
  /// Normalized statement text.
  pub normalized_sql: &'a str,
  /// Table-version vector of the plan.
  pub table_ver_li: &'a [(TableId, u64)],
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
    self.mode_bits.hash(state);
    self.schema_path.hash(state);
    self.time_zone.hash(state);
    self.param_type_li.hash(state);
    self.normalized_sql.hash(state);
    self.table_ver_li.hash(state);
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
      mode_bits: scope.mode_bits,
      schema_path: scope.schema_path,
      time_zone: scope.time_zone,
      param_type_li,
      normalized_sql: normalized_sql.to_owned(),
      table_ver_li: SmallVec::new(),
    }
  }

  /// Attaches the table-version vector the plan was compiled against.
  #[must_use]
  pub fn with_table_ver_li(
    mut self,
    table_ver_li: impl IntoIterator<Item = (TableId, u64)>,
  ) -> Self {
    self.table_ver_li = table_ver_li.into_iter().collect();
    self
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
      mode_bits: self.mode_bits,
      schema_path: &self.schema_path,
      time_zone: &self.time_zone,
      param_type_li: &self.param_type_li,
      normalized_sql: &self.normalized_sql,
      table_ver_li: &self.table_ver_li,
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
      && self.mode_bits == other.mode_bits
      && self.schema_path == other.schema_path
      && self.time_zone == other.time_zone
      && self.param_type_li == other.param_type_li
      && self.normalized_sql == other.normalized_sql
      && self.table_ver_li.as_slice() == other.table_ver_li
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
  /// SQL `sql_mode` bits that change parsing or evaluation.
  pub mode_bits: u64,
  /// Effective `search_path` joined by `,`.
  pub schema_path: String,
  /// Session time zone.
  pub time_zone: String,
}

impl PlanScope {
  /// Builds a scope for `engine` with an empty search path, no SQL mode bits
  /// and the `UTC` time zone.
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
      mode_bits: 0,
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

  /// Replaces the SQL mode bits.
  #[must_use]
  pub const fn with_mode_bits(mut self, mode_bits: u64) -> Self {
    self.mode_bits = mode_bits;
    self
  }

  /// Replaces the SQL mode bits with the flags parsed from `sql_mode` text.
  ///
  /// Names outside the modelled flag set do not change the key, while two
  /// spellings of the same modelled flags share one cache entry.
  #[must_use]
  pub fn with_sql_mode(mut self, mode_text: &str) -> Self {
    self.mode_bits = u64::from(MariaDbSqlMode::parse(mode_text).0.bits());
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

  /// Borrows the scope for an allocation-free cache probe.
  #[inline]
  pub fn as_ref(&self) -> PlanScopeRef<'_> {
    PlanScopeRef {
      engine: self.engine,
      epoch: self.epoch,
      tenant_id: self.tenant_id,
      db_id: self.db_id,
      role_id: self.role_id,
      bypass_rls: self.bypass_rls,
      mode_bits: self.mode_bits,
      schema_path: &self.schema_path,
      time_zone: &self.time_zone,
    }
  }
}

/// Borrowed form of [`PlanScope`] used by zero-allocation cache probes.
#[derive(Debug, Clone, Copy)]
pub struct PlanScopeRef<'a> {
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
  /// SQL `sql_mode` bits that change parsing or evaluation.
  pub mode_bits: u64,
  /// Effective `search_path` joined by `,`.
  pub schema_path: &'a str,
  /// Session time zone.
  pub time_zone: &'a str,
}

impl<'a> PlanScopeRef<'a> {
  /// Completes the probe with the statement-specific key components.
  #[inline]
  pub fn key_ref(
    self,
    param_type_li: &'a [SqlType],
    normalized_sql: &'a str,
    table_ver_li: &'a [(TableId, u64)],
  ) -> PlanKeyRef<'a> {
    PlanKeyRef {
      engine: self.engine,
      epoch: self.epoch,
      tenant_id: self.tenant_id,
      db_id: self.db_id,
      role_id: self.role_id,
      bypass_rls: self.bypass_rls,
      mode_bits: self.mode_bits,
      schema_path: self.schema_path,
      time_zone: self.time_zone,
      param_type_li,
      normalized_sql,
      table_ver_li,
    }
  }
}

/// Bounded plan cache with LRU eviction and an idle reclaim hook.
///
/// [`BoundedLru`] stores every key once and probes borrowed keys through a
/// precomputed hash, so a lookup never clones a key. The idle hook trims the
/// cache to half its capacity instead of letting a large session load pin
/// plans until the next miss.
pub struct PlanCache<V> {
  lru: BoundedLru<PlanKey, Rc<V>>,
  hit_cnt: u64,
  miss_cnt: u64,
  max_bytes: usize,
  size_bytes: usize,
  /// Heap-byte measurer of one plan value behind its inline slot.
  value_heap: fn(&V) -> usize,
}

impl<V: 'static> PlanCache<V> {
  /// Builds a cache holding at most `capacity` plans.
  pub fn new(capacity: usize) -> Self {
    let cap = capacity.clamp(1, MAX_CAP);
    // `cap` is inside the accepted range, so only an impossible registry
    // failure could reject the hook; the map still caches without one.
    let lru = match BoundedLru::with_reclaim(cap) {
      Ok(lru) => lru,
      Err(_) => BoundedLru::with_const_cap::<1>(),
    };
    Self {
      lru,
      hit_cnt: 0,
      miss_cnt: 0,
      max_bytes: usize::MAX,
      size_bytes: 0,
      value_heap: no_heap,
    }
  }

  /// Builds a cache holding at most `max_bytes` of plan bytes.
  ///
  /// The byte quota replaces a bare entry count: `value_heap` reports the
  /// heap bytes behind one plan value, so the quota covers what `Rc<V>`
  /// allocates instead of only the inline slot. A handful of very large plans
  /// is evicted by memory pressure, while many small OLTP plans live side by
  /// side. The entry cap still bounds the slot table.
  pub fn new_bytes(max_bytes: usize, value_heap: fn(&V) -> usize) -> Self {
    let mut cache = Self::new(MAX_CAP);
    cache.max_bytes = max_bytes.max(1);
    cache.value_heap = value_heap;
    cache
  }

  /// Maximum number of cached plans.
  #[inline]
  pub fn capacity(&self) -> usize {
    self.lru.capacity()
  }

  /// Byte budget of the cache.
  #[inline]
  pub const fn max_bytes(&self) -> usize {
    self.max_bytes
  }

  /// Approximate bytes currently held.
  #[inline]
  pub const fn size_bytes(&self) -> usize {
    self.size_bytes
  }

  /// Number of cached plans.
  #[inline]
  pub fn len(&self) -> usize {
    self.lru.len()
  }

  /// Whether the cache holds no plan.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.lru.is_empty()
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

  /// Looks up one owned key and marks its entry most recently used.
  pub fn get(&mut self, key: &PlanKey) -> Option<Rc<V>> {
    match self.lru.get(key) {
      Some(value) => {
        self.hit_cnt = self.hit_cnt.saturating_add(1);
        Some(value)
      }
      None => {
        self.miss_cnt = self.miss_cnt.saturating_add(1);
        None
      }
    }
  }

  /// Looks up one borrowed key without allocating and marks it most recently
  /// used, exactly like [`Self::get`] does for an owned key.
  pub fn get_ref(&mut self, key: PlanKeyRef<'_>) -> Option<Rc<V>> {
    let hash = hash_ref(&key);
    let value = self
      .lru
      .touch_hashed(hash, |stored| stored.eq_ref(&key), Rc::clone);
    match value {
      Some(value) => {
        self.hit_cnt = self.hit_cnt.saturating_add(1);
        Some(value)
      }
      None => {
        self.miss_cnt = self.miss_cnt.saturating_add(1);
        None
      }
    }
  }

  /// Looks up a borrowed scope without owning the search path or time zone.
  ///
  /// The probe still refreshes recency counters through [`Self::get_ref`];
  /// use [`Self::probe_with_scope`] when the caller must not touch the cache
  /// state at all.
  pub fn get_with_scope(
    &mut self,
    scope: PlanScopeRef<'_>,
    param_type_li: &[SqlType],
    normalized_sql: &str,
    table_ver_li: &[(TableId, u64)],
  ) -> Option<Rc<V>> {
    self.get_ref(scope.key_ref(param_type_li, normalized_sql, table_ver_li))
  }

  /// Read-only borrowed lookup that leaves counters and recency untouched.
  ///
  /// This is the probe a plan cache can run while another borrow already holds
  /// the cache; it never allocates and never mutates.
  pub fn probe_with_scope(
    &self,
    scope: PlanScopeRef<'_>,
    param_type_li: &[SqlType],
    normalized_sql: &str,
    table_ver_li: &[(TableId, u64)],
  ) -> Option<Rc<V>> {
    let key = scope.key_ref(param_type_li, normalized_sql, table_ver_li);
    self
      .lru
      .probe_hashed(hash_ref(&key), |stored| stored.eq_ref(&key), Rc::clone)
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

  /// Stores one value, evicting the least recently used plan when full.
  ///
  /// An already resident key is replaced in place and [`BoundedLru::insert`]
  /// reports no pair for that path, so the old entry retires first to keep
  /// the byte count exact across repeated inserts of the same plan. The
  /// retired key is structurally equal to `key`, so its charged bytes come
  /// from the new key instance.
  pub fn insert(&mut self, key: PlanKey, value: Rc<V>) {
    if let Some(old_value) = self.lru.remove(&key) {
      let old_bytes = self.entry_bytes(&key, &old_value);
      self.size_bytes = self.size_bytes.saturating_sub(old_bytes);
    }
    let bytes = self.entry_bytes(&key, &value);
    self.size_bytes = self.size_bytes.saturating_add(bytes);
    if let Some((old_key, old_value)) = self.lru.insert(key, value) {
      let old_bytes = self.entry_bytes(&old_key, &old_value);
      self.size_bytes = self.size_bytes.saturating_sub(old_bytes);
    }
    self.trim_to_budget();
  }

  /// Evicts plans until the byte budget is met.
  ///
  /// The LRU reclaim hook trims to half the slot capacity, not to a byte
  /// target, so a byte-bound cache halves its resident entries here until the
  /// quota is satisfied.
  fn trim_to_budget(&mut self) {
    while self.size_bytes > self.max_bytes && !self.lru.is_empty() {
      let drop_cnt = (self.lru.len() / 2).max(1);
      self.evict_entries(drop_cnt);
    }
  }

  /// Removes `drop_cnt` least-recently-used entries and updates the byte count.
  fn evict_entries(&mut self, drop_cnt: usize) {
    for _ in 0..drop_cnt {
      let Some((key, value)) = self.lru.pop_tail() else {
        break;
      };
      let bytes = self.entry_bytes(&key, &value);
      self.size_bytes = self.size_bytes.saturating_sub(bytes);
    }
  }

  /// Key, inline value and measured heap bytes charged to the byte budget.
  fn entry_bytes(&self, key: &PlanKey, value: &V) -> usize {
    plan_key_bytes(key)
      .saturating_add(size_of::<V>())
      .saturating_add((self.value_heap)(value))
  }

  /// Subtracts the charged bytes of every dropped pair.
  fn release_bytes(&mut self, dropped: &[(PlanKey, Rc<V>)]) {
    let dropped_bytes: usize = dropped
      .iter()
      .map(|(key, value)| self.entry_bytes(key, value))
      .sum();
    self.size_bytes = self.size_bytes.saturating_sub(dropped_bytes);
  }

  /// Drops every plan whose key is not from `epoch`.
  pub fn retain_epoch(&mut self, epoch: u64) {
    let dropped = self.lru.remove_where(|key, _| key.epoch != epoch);
    self.release_bytes(&dropped);
  }

  /// Drops every plan whose own table-version vector no longer matches.
  ///
  /// A plan that read `t1` stays cached when `t2` changes; only a bump of a
  /// version the plan recorded invalidates it, and a table missing from
  /// `current` counts as dropped, so every plan that read it is invalidated
  /// too. A plan with an empty vector was compiled without table versions and
  /// is left untouched.
  pub fn retain_versions(&mut self, current: &[(TableId, u64)]) {
    let dropped = self.lru.remove_where(|key, _| {
      key.table_ver_li.iter().any(|(table_id, version)| {
        current
          .iter()
          .find(|(current_id, _)| current_id == table_id)
          .is_none_or(|(_, current_version)| current_version != version)
      })
    });
    self.release_bytes(&dropped);
  }

  /// Trims the cache to half its capacity, dropping the evicted plans.
  pub fn reclaim(&mut self) {
    let dropped = self.lru.reclaim();
    self.release_bytes(&dropped);
  }

  /// Drops every cached plan.
  pub fn clear(&mut self) {
    self.lru.clear();
    self.size_bytes = 0;
  }
}

/// Handle shared by every session on one reactor.
pub type SharedPlanCache<V> = Rc<RefCell<PlanCache<V>>>;

/// Builds a per-core shared plan cache.
pub fn shared_plan_cache<V: 'static>(capacity: usize) -> SharedPlanCache<V> {
  Rc::new(RefCell::new(PlanCache::new(capacity)))
}

/// Hashes one borrowed key with the same field order as [`PlanKey`].
fn hash_ref(key: &PlanKeyRef<'_>) -> u64 {
  let mut hasher = IHasher::new();
  key.hash(&mut hasher);
  hasher.finish()
}

/// Approximate heap and inline bytes of one cache key, excluding the value.
fn plan_key_bytes(key: &PlanKey) -> usize {
  size_of::<PlanKey>()
    .saturating_add(key.schema_path.len())
    .saturating_add(key.time_zone.len())
    .saturating_add(key.normalized_sql.len())
    .saturating_add(key.param_type_li.len() * size_of::<SqlType>())
    .saturating_add(key.table_ver_li.len() * size_of::<(TableId, u64)>())
}

/// Reports no heap behind a value; the measurer of an entry-count cache.
fn no_heap<V>(_value: &V) -> usize {
  0
}

/// Approximate heap bytes allocated behind one compiled plan.
///
/// The measurer sums the buffer capacity of every [`PlanIr`] vector, the body
/// of every slot literal, the boxed payload of every node together with the
/// vectors and owned text that payload holds, the nested carriers of its
/// hierarchy and sequence side tables and the heap payload behind every owned
/// name, so a byte-bound cache charges the bulk a plan actually occupies
/// instead of only its inline slot. An owned name charges its backend
/// capacity, which bills the inline buffer of a short name too; every such
/// bound errs high on purpose so a byte quota can never be bypassed.
#[must_use]
pub fn plan_ir_heap_bytes(plan: &PlanIr) -> usize {
  vec_heap_bytes(&plan.node_li)
    .saturating_add(vec_heap_bytes(&plan.expr_node_li))
    .saturating_add(vec_heap_bytes(&plan.expr_arg_li))
    .saturating_add(vec_heap_bytes(&plan.expr_ty_li))
    .saturating_add(vec_heap_bytes(&plan.expr_ref_li))
    .saturating_add(vec_heap_bytes(&plan.plan_ref_li))
    .saturating_add(vec_heap_bytes(&plan.project_item_li))
    .saturating_add(vec_heap_bytes(&plan.sort_key_li))
    .saturating_add(vec_heap_bytes(&plan.agg_item_li))
    .saturating_add(vec_heap_bytes(&plan.agg_ref_li))
    .saturating_add(vec_heap_bytes(&plan.window_item_li))
    .saturating_add(vec_heap_bytes(&plan.window_ref_li))
    .saturating_add(vec_heap_bytes(&plan.assignment_li))
    .saturating_add(vec_heap_bytes(&plan.col_ref_li))
    .saturating_add(vec_heap_bytes(&plan.fk_scan_li))
    .saturating_add(vec_heap_bytes(&plan.merge_when_li))
    .saturating_add(vec_heap_bytes(&plan.slot_li))
    .saturating_add(vec_heap_bytes(&plan.param_li))
    .saturating_add(vec_heap_bytes(&plan.output_li))
    .saturating_add(vec_heap_bytes(&plan.source_li))
    .saturating_add(vec_heap_bytes(&plan.rls_scan_li))
    .saturating_add(vec_heap_bytes(&plan.lock_li))
    .saturating_add(vec_heap_bytes(&plan.recursive_cte_li))
    .saturating_add(vec_heap_bytes(&plan.dml_cte_li))
    .saturating_add(vec_heap_bytes(&plan.hierarchy_li))
    .saturating_add(vec_heap_bytes(&plan.sequence_li))
    .saturating_add(vec_heap_bytes(&plan.dml_sequence_li))
    .saturating_add(vec_heap_bytes(&plan.merge_delete_where_li))
    .saturating_add(vec_heap_bytes(&plan.dml_rownum_limit_li))
    .saturating_add(vec_heap_bytes(&plan.hierarchy_index))
    .saturating_add(vec_heap_bytes(&plan.sequence_index))
    .saturating_add(vec_heap_bytes(&plan.dml_sequence_index))
    .saturating_add(vec_heap_bytes(&plan.dml_rownum_limit_index))
    .saturating_add(vec_heap_bytes(&plan.merge_delete_where_index))
    .saturating_add(vec_heap_bytes(&plan.merge_delete_where_chain_li))
    .saturating_add(vec_heap_bytes(&plan.recursive_cte_index))
    .saturating_add(vec_heap_bytes(&plan.rls_scan_flag))
    .saturating_add(vec_heap_bytes(&plan.name_li))
    .saturating_add(vec_heap_bytes(&plan.func_name_li))
    .saturating_add(vec_heap_bytes(&plan.func_name_index))
    .saturating_add(
      plan
        .dml_cte_li
        .iter()
        .map(|(_, type_li)| vec_heap_bytes(type_li))
        .sum::<usize>(),
    )
    .saturating_add(
      plan
        .hierarchy_li
        .iter()
        .map(|(_, hierarchy)| hierarchy.heap_bytes())
        .sum::<usize>(),
    )
    .saturating_add(
      plan
        .sequence_li
        .iter()
        .map(|(_, sequence)| sequence.heap_bytes())
        .sum::<usize>(),
    )
    .saturating_add(
      plan
        .dml_sequence_li
        .iter()
        .map(|(_, sequence)| sequence.heap_bytes())
        .sum::<usize>(),
    )
    // A boxed node payload lives in its own allocation beside the node
    // table, and a literal body lives beside the slot table.
    .saturating_add(plan.node_li.iter().map(PlanNode::heap_bytes).sum::<usize>())
    .saturating_add(
      plan
        .slot_li
        .iter()
        .map(slot_literal_heap_bytes)
        .sum::<usize>(),
    )
    .saturating_add(plan.name_li.iter().map(name_heap_bytes).sum::<usize>())
    .saturating_add(plan.func_name_li.iter().map(name_heap_bytes).sum::<usize>())
}

/// Heap bytes behind the body of one slot literal.
fn slot_literal_heap_bytes(slot: &Slot) -> usize {
  match slot {
    Slot::Literal(value) => value.heap_bytes(),
    _ => 0,
  }
}

/// Heap bytes behind one owned plan name.
///
/// The backend capacity charges the inline buffer of a short name too, so a
/// heap-resident payload is never missed.
fn name_heap_bytes(name: &Name) -> usize {
  name.capacity()
}

/// Heap bytes of one vector buffer.
fn vec_heap_bytes<T>(vec: &Vec<T>) -> usize {
  vec.capacity() * size_of::<T>()
}
