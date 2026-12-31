//! Per-core shared parameterized plan cache.
//!
//! A plan is reusable only when every session fact that changes name
//! resolution or row security matches, so the key pins the catalog epoch, the
//! org/database/role identity, the row-security bypass, the SQL mode bits,
//! the effective `search_path`, the session time zone, the bind-parameter types
//! and the normalized statement text. The cache lives behind one [`Rc`] per
//! reactor; owners never share it across cores.
//!
//! Lookups borrow every key component through [`PlanKeyRef`], so a probe never
//! allocates and each stored key exists exactly once. [`PlanScopeRef`] adds a
//! borrowed form of the session identity, so building a probe never has to own
//! the search path or the time zone. Eviction uses [`WSieve`] and an idle
//! reclaim hook trims the cache on `hio_exec` executor idle ticks.

use core::hash::{Hash, Hasher};
use std::{cell::RefCell, rc::Rc};

use anydb_base::{DatabaseId, OrgId, RoleId, TableId};
use anydb_spi_type::{EngineId, SqlType};
use anydb_sql_dialect::MariaDbSqlMode;
use hio_exec::{ReclaimId, unregister_reclaim};
use smallvec::SmallVec;
use wsieve::WSieve;

mod cache;
mod heap;
mod in_fold;
mod normalize;

pub use heap::plan_ir_heap_bytes;
pub use normalize::{NormalizedSql, normalize_sql, normalize_sql_key};

/// Largest plan count a [`WSieve`] accepts.
const MAX_CAP: usize = u32::MAX as usize - 1;

/// Everything that makes a cached plan invalid when it changes.
///
/// Identity excludes [`Self::table_ver_li`]: table versions are retention
/// metadata checked by [`PlanCache::retain_table_versions`] and by the owning engine
/// on a hit, so a probe can still locate a plan without knowing its tables.
#[derive(Debug, Clone)]
pub struct PlanKey {
  /// Engine that produced the plan.
  ///
  /// One shared cache can serve several dialects of the same core, so the
  /// engine must be part of the key even when every other fact matches.
  pub engine: EngineId,
  /// Catalog epoch; a DDL or statistics change bumps it.
  pub epoch: u64,
  /// Owning org.
  pub org_id: OrgId,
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

impl PartialEq for PlanKey {
  fn eq(&self, other: &Self) -> bool {
    self.eq_ref(&other.as_ref())
  }
}

impl Eq for PlanKey {}

impl Hash for PlanKey {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.as_ref().hash(state);
  }
}

/// Borrowed lookup form of [`PlanKey`] that never clones a field.
#[derive(Debug, Clone, Copy)]
pub struct PlanKeyRef<'a> {
  /// Engine that produced the plan.
  pub engine: EngineId,
  /// Catalog epoch.
  pub epoch: u64,
  /// Owning org.
  pub org_id: OrgId,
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
    self.org_id.hash(state);
    self.db_id.hash(state);
    self.role_id.hash(state);
    self.bypass_rls.hash(state);
    self.mode_bits.hash(state);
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
      org_id: scope.org_id,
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
      org_id: self.org_id,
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
  ///
  /// `table_ver_li` is validated separately by the owner, so it does not take
  /// part in key identity.
  #[inline]
  fn eq_ref(&self, other: &PlanKeyRef<'_>) -> bool {
    self.engine == other.engine
      && self.epoch == other.epoch
      && self.org_id == other.org_id
      && self.db_id == other.db_id
      && self.role_id == other.role_id
      && self.bypass_rls == other.bypass_rls
      && self.mode_bits == other.mode_bits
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
  pub engine: EngineId,
  /// Catalog epoch.
  pub epoch: u64,
  /// Owning org.
  pub org_id: OrgId,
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
    engine: EngineId,
    epoch: u64,
    org_id: OrgId,
    db_id: DatabaseId,
    role_id: RoleId,
    bypass_rls: bool,
  ) -> Self {
    Self {
      engine,
      epoch,
      org_id,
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
  pub const fn with_engine(mut self, engine: EngineId) -> Self {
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
      org_id: self.org_id,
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
  pub engine: EngineId,
  /// Catalog epoch.
  pub epoch: u64,
  /// Owning org.
  pub org_id: OrgId,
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
      org_id: self.org_id,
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

pub(super) struct CachedPlan<V> {
  pub(super) val: Rc<V>,
}

/// Bounded plan cache with weighted SIEVE eviction and an idle reclaim hook.
///
/// [`WSieve`] stores every key once and probes borrowed keys through a
/// precomputed hash, so a lookup never clones a key. Entry weight carries the
/// approximate plan bytes, so the cache enforces its byte budget natively.
/// The idle hook trims the cache to half its capacity and byte budget instead
/// of letting a large session load pin plans until the next miss.
pub struct PlanCache<V> {
  lru: Rc<RefCell<WSieve<PlanKey, CachedPlan<V>>>>,
  reclaim: Option<ReclaimId>,
  hit_cnt: u64,
  miss_cnt: u64,
  max_bytes: usize,
  /// Heap-byte measurer of one plan value behind its inline slot.
  value_heap: fn(&V) -> usize,
}

impl<V> Drop for PlanCache<V> {
  fn drop(&mut self) {
    if let Some(id) = self.reclaim.take() {
      unregister_reclaim(id);
    }
  }
}

/// Handle shared by every session on one reactor.
pub type SharedPlanCache<V> = Rc<RefCell<PlanCache<V>>>;

/// Builds a per-core shared plan cache.
pub fn shared_plan_cache<V: 'static>(capacity: usize) -> anydb_base::Result<SharedPlanCache<V>> {
  Ok(Rc::new(RefCell::new(PlanCache::new(capacity)?)))
}

/// Builds a per-core shared plan cache bounded by approximate plan bytes.
pub fn shared_plan_cache_bytes<V: 'static>(
  max_bytes: usize,
  value_heap: fn(&V) -> usize,
) -> anydb_base::Result<SharedPlanCache<V>> {
  Ok(Rc::new(RefCell::new(PlanCache::new_bytes(
    max_bytes, value_heap,
  )?)))
}
