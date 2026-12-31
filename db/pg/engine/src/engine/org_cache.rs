//! Bounded dual-limit org authentication cache with domain-separated
//! generation fencing.
//!
//! One unified LRU holds both `_sys` role/membership snapshots and `_pg`
//! single-database authentication entries. Eviction enforces both an entry-count
//! ceiling and a total-byte ceiling so memory per core stays bounded across
//! high org and database counts. `_sys` and `_pg` invalidation generations
//! stay strictly separate so a database DDL never drops the role graph and a
//! role grant never drops unaffected database entries.

use core::{
  cell::{Cell, RefCell},
  mem::size_of,
};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, RoleId};
use anydb_catalog::DatabaseMeta;
use hio_ctrl::SingleFlight;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet};
use wsieve::WSieve;

use super::{OrgSnapshot, RoleSetting, TableAclGrant, normalize_db_name};

/// Default maximum entry count retained in one worker core's `org_cache`.
pub const DEFAULT_ORG_CACHE_ENTRY_CAP: usize = 16_384;
/// Default maximum estimated byte footprint of one worker core's `org_cache`.
pub const DEFAULT_ORG_CACHE_BYTE_CAP: usize = 64 * 1024 * 1024;
/// Maximum cached frozen-account login probes kept per worker core.
const FROZEN_CACHE_CAP: usize = 65_536;
/// Bound at which sparse per-org generation maps prune to prevent unbounded growth.
const GEN_TRACK_BOUND: usize = 4_096;

/// Key for cached frozen-account login probes.
type FrozenKey = (OrgId, LocalHipStr<'static>);
/// Bounded cache for frozen-account login probes.
type FrozenCache = WSieve<FrozenKey, FrozenEntry>;

/// Cached frozen-account state fenced by the admin plane's local generation.
#[derive(Debug, Clone, Copy)]
struct FrozenEntry {
  frozen: bool,
  epoch: u64,
}

/// Cached `_pg` single-database descriptor and `CONNECT` privilege set.
#[derive(Debug)]
pub(crate) struct PgDbAuth {
  /// Database metadata row.
  pub meta: DatabaseMeta,
  /// Roles granted `PRIV_DB_CONNECT` explicitly on this database.
  pub connect_role_set: HashSet<RoleId>,
  /// Estimated resident byte size of this entry.
  pub byte_cnt: usize,
}

impl PgDbAuth {
  /// Constructs a single-database auth entry and computes its byte footprint.
  pub(crate) fn new(meta: DatabaseMeta, grant_li: &[TableAclGrant], connect_priv: u16) -> Self {
    let mut connect_role_set = HashSet::default();
    for grant in grant_li {
      if grant.bits & connect_priv != 0 {
        connect_role_set.insert(grant.role_id);
      }
    }
    let byte_cnt = size_of::<Self>()
      + meta.name.len()
      + meta.datlocale.len()
      + meta.collate.len()
      + meta.ctype.len()
      + connect_role_set.len() * size_of::<RoleId>();
    Self {
      meta,
      connect_role_set,
      byte_cnt,
    }
  }
}

/// Cached `_pg` startup `ALTER ROLE ... SET role` resolution for one `(org, role, scope_db)`.
#[derive(Debug)]
pub(crate) struct PgRoleDefault {
  /// Startup settings of the login role for this scope.
  pub setting: RoleSetting,
  /// `PgAclState::role_default_gen` observed when this entry was populated.
  pub acl_default_gen: u64,
  /// Estimated resident byte size of this entry.
  pub byte_cnt: usize,
}

impl PgRoleDefault {
  /// Constructs one startup-role entry and computes its byte footprint.
  pub(crate) fn new(setting: RoleSetting, acl_default_gen: u64) -> Self {
    let str_len = setting.target.as_ref().map_or(0, |(_, name)| name.len())
      + setting.search_path.as_ref().map_or(0, |path| path.len());
    Self {
      setting,
      acl_default_gen,
      byte_cnt: size_of::<Self>() + str_len,
    }
  }
}

/// Captured `_sys` invalidation generation before an async control-plane read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SysObserved {
  pub clear_gen: u64,
  pub org_id: OrgId,
  pub org_gen: u64,
}

/// Captured `_pg` invalidation generation before an async catalog read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PgObserved {
  pub clear_gen: u64,
  pub org_id: OrgId,
  pub org_gen: u64,
  pub acl_default_gen: u64,
}

/// Unified key inside `OrgAuthCache`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum OrgCacheKey {
  SysOrg(OrgId),
  PgRoleSnapshot(OrgId, RoleId),
  PgRoleOid(OrgId, RoleId),
  PgDb(OrgId, DatabaseId),
  PgRoleDefault(OrgId, RoleId, Option<DatabaseId>),
}

/// Unified value inside `OrgAuthCache`.
#[derive(Clone)]
enum OrgCacheVal {
  SysOrg(Rc<OrgSnapshot>),
  PgRoleSnapshot(Rc<OrgSnapshot>),
  PgRoleOid(u32),
  PgDb(Rc<PgDbAuth>),
  PgRoleDefault(Rc<PgRoleDefault>),
}

impl OrgCacheVal {
  #[inline]
  fn byte_cnt(&self) -> usize {
    match self {
      Self::SysOrg(snapshot) => snapshot.approx_bytes(),
      Self::PgRoleSnapshot(snapshot) => snapshot.approx_bytes(),
      Self::PgRoleOid(_) => size_of::<u32>(),
      Self::PgDb(db) => db.byte_cnt,
      Self::PgRoleDefault(entry) => entry.byte_cnt,
    }
  }
}

/// Bounded dual-limit cache for `_sys` role graphs, `_pg` single-database auth entries,
/// and frozen-account markers.
pub(crate) struct OrgAuthCache {
  lru: RefCell<Option<WSieve<OrgCacheKey, OrgCacheVal>>>,
  frozen_lru: RefCell<Option<FrozenCache>>,
  pub(crate) sys_flight: Rc<SingleFlight<OrgId>>,
  pub(crate) role_flight: Rc<SingleFlight<(OrgId, RoleId)>>,
  pg_name_index: HashMap<(OrgId, LocalHipStr<'static>), DatabaseId>,
  role_name_index: HashMap<(OrgId, LocalHipStr<'static>), RoleId>,
  max_entry_cnt: usize,
  max_byte_cnt: usize,
  sys_clear_gen: u64,
  pg_clear_gen: u64,
  sys_gen_map: HashMap<OrgId, u64>,
  pg_gen_map: HashMap<OrgId, u64>,
  sys_org_epoch: u64,
  frozen_gen: Cell<u64>,
  tenant_meta_epoch: u64,
  dirty_tenant_meta: HashSet<OrgId>,
  clean_tenant_meta: HashMap<OrgId, u64>,
}

impl Default for OrgAuthCache {
  fn default() -> Self {
    Self::new(DEFAULT_ORG_CACHE_ENTRY_CAP, DEFAULT_ORG_CACHE_BYTE_CAP)
  }
}

impl OrgAuthCache {
  /// Builds an empty cache bounded by both entry count and total resident bytes.
  pub(crate) fn new(max_entry_cnt: usize, max_byte_cnt: usize) -> Self {
    let entry_cap = max_entry_cnt.clamp(1, u32::MAX as usize);
    let byte_cap = max_byte_cnt.max(1);
    Self {
      lru: RefCell::new(WSieve::try_new(entry_cap, byte_cap).ok()),
      frozen_lru: RefCell::new(WSieve::try_new(FROZEN_CACHE_CAP, FROZEN_CACHE_CAP).ok()),
      sys_flight: Rc::new(SingleFlight::new()),
      role_flight: Rc::new(SingleFlight::new()),
      pg_name_index: HashMap::default(),
      role_name_index: HashMap::default(),
      max_entry_cnt,
      max_byte_cnt,
      sys_clear_gen: 0,
      pg_clear_gen: 0,
      sys_gen_map: HashMap::default(),
      pg_gen_map: HashMap::default(),
      sys_org_epoch: 0,
      frozen_gen: Cell::new(1),
      tenant_meta_epoch: 0,
      dirty_tenant_meta: HashSet::default(),
      clean_tenant_meta: HashMap::default(),
    }
  }

  /// Marks `org_id`'s cached tenant metadata entry stale so the next lookup reloads from KV.
  pub(crate) fn mark_tenant_meta_dirty(&mut self, org_id: OrgId) {
    if self.dirty_tenant_meta.len() >= GEN_TRACK_BOUND && !self.dirty_tenant_meta.contains(&org_id)
    {
      self.mark_all_tenant_meta_dirty();
      return;
    }
    self.dirty_tenant_meta.insert(org_id);
    self.clean_tenant_meta.remove(&org_id);
  }

  /// Marks every cached tenant metadata entry stale after a global invalidation.
  pub(crate) fn mark_all_tenant_meta_dirty(&mut self) {
    self.tenant_meta_epoch = self.tenant_meta_epoch.saturating_add(1);
    self.dirty_tenant_meta.clear();
    self.clean_tenant_meta.clear();
  }

  /// Returns `true` if `org_id`'s cached tenant metadata entry needs reloading from KV.
  #[inline]
  pub(crate) fn is_tenant_meta_dirty(&self, org_id: OrgId) -> bool {
    self.dirty_tenant_meta.contains(&org_id)
      || (self.tenant_meta_epoch > 0
        && self.clean_tenant_meta.get(&org_id).copied() != Some(self.tenant_meta_epoch))
  }

  /// Records that `org_id`'s cached tenant metadata entry has been reloaded from KV.
  pub(crate) fn mark_tenant_meta_clean(&mut self, org_id: OrgId) {
    self.dirty_tenant_meta.remove(&org_id);
    if self.tenant_meta_epoch > 0 {
      if self.clean_tenant_meta.len() >= GEN_TRACK_BOUND
        && !self.clean_tenant_meta.contains_key(&org_id)
      {
        self.clean_tenant_meta.clear();
      }
      self
        .clean_tenant_meta
        .insert(org_id, self.tenant_meta_epoch);
    }
  }

  /// Current local generation of frozen-account updates.
  #[inline]
  pub(crate) fn frozen_gen(&self) -> u64 {
    self.frozen_gen.get()
  }

  /// Advances the local frozen-account generation and updates the cached marker.
  #[inline]
  pub(crate) fn bump_frozen(&self, org_id: OrgId, login: &str, frozen: bool) {
    let cur_gen = self.frozen_gen.get().saturating_add(1);
    self.frozen_gen.set(cur_gen);
    self.set_frozen(org_id, login, frozen, cur_gen);
  }

  /// Reads a resident frozen-account entry when its generation matches `cur_gen`.
  #[inline]
  pub(crate) fn get_frozen(&self, org_id: OrgId, login: &str, cur_gen: u64) -> Option<bool> {
    let hash = FrozenCache::hash_key(&(org_id, login));
    self
      .frozen_lru
      .borrow_mut()
      .as_mut()?
      .touch_hashed(
        hash,
        |(tid, stored)| *tid == org_id && stored.as_str() == login,
        |entry| (entry.epoch == cur_gen).then_some(entry.frozen),
      )
      .flatten()
  }

  /// Stores a frozen-account probe only when no local freeze/unfreeze raced the read.
  #[inline]
  pub(crate) fn insert_frozen_if_fresh(
    &self,
    org_id: OrgId,
    login: &str,
    frozen: bool,
    observed_gen: u64,
    cur_gen: u64,
  ) -> bool {
    if observed_gen != cur_gen {
      return false;
    }
    self.set_frozen(org_id, login, frozen, cur_gen);
    true
  }

  /// Updates one cached frozen-account entry directly (e.g. from CDC).
  #[inline]
  pub(crate) fn set_frozen(&self, org_id: OrgId, login: &str, frozen: bool, cur_gen: u64) {
    let hash = FrozenCache::hash_key(&(org_id, login));
    let mut borrow = self.frozen_lru.borrow_mut();
    let Some(lru) = borrow.as_mut() else {
      return;
    };
    if lru
      .touch_hashed_mut(
        hash,
        |(tid, stored)| *tid == org_id && stored.as_str() == login,
        |entry| {
          entry.frozen = frozen;
          entry.epoch = cur_gen;
        },
      )
      .is_some()
    {
      return;
    }
    let _ = lru.insert(
      (org_id, LocalHipStr::from(login)),
      FrozenEntry {
        frozen,
        epoch: cur_gen,
      },
      1,
    );
  }

  /// Captures the `_sys` generation of `org_id` prior to an async load.
  #[inline]
  pub(crate) fn observe_sys(&self, org_id: OrgId) -> SysObserved {
    SysObserved {
      clear_gen: self.sys_clear_gen,
      org_id,
      org_gen: self.sys_gen_map.get(&org_id).copied().unwrap_or(0),
    }
  }

  /// Captures the `_pg` generation of `org_id` prior to an async load.
  #[inline]
  pub(crate) fn observe_pg(&self, org_id: OrgId, acl_default_gen: u64) -> PgObserved {
    PgObserved {
      clear_gen: self.pg_clear_gen,
      org_id,
      org_gen: self.pg_gen_map.get(&org_id).copied().unwrap_or(0),
      acl_default_gen,
    }
  }

  /// Whether no `_sys` invalidation arrived since `observed`.
  #[inline]
  pub(crate) fn is_sys_fresh(&self, observed: SysObserved) -> bool {
    self.sys_clear_gen == observed.clear_gen
      && self.sys_gen_map.get(&observed.org_id).copied().unwrap_or(0) == observed.org_gen
  }

  /// Whether no `_pg` database/ACL invalidation arrived since `observed`.
  #[inline]
  pub(crate) fn is_pg_db_fresh(&self, observed: PgObserved) -> bool {
    self.pg_clear_gen == observed.clear_gen
      && self.pg_gen_map.get(&observed.org_id).copied().unwrap_or(0) == observed.org_gen
  }

  /// Whether no `_pg` or local startup-role invalidation arrived since `observed`.
  #[inline]
  pub(crate) fn is_pg_default_fresh(&self, observed: PgObserved, cur_acl_default_gen: u64) -> bool {
    self.is_pg_db_fresh(observed) && cur_acl_default_gen == observed.acl_default_gen
  }

  /// Reads a cached principal identifier by exact role name.
  #[inline]
  pub(crate) fn get_role_id_by_name(&self, org_id: OrgId, name: &str) -> Option<RoleId> {
    self
      .role_name_index
      .get(&(org_id, LocalHipStr::from(name)))
      .copied()
  }

  /// Caches `(org_id, name) -> role_id` if no `_sys` invalidation raced the lookup.
  #[inline]
  pub(crate) fn insert_role_id_if_fresh(
    &mut self,
    org_id: OrgId,
    name: &str,
    role_id: RoleId,
    observed: SysObserved,
  ) {
    if self.is_sys_fresh(observed) {
      if self.role_name_index.len() >= FROZEN_CACHE_CAP {
        self.role_name_index.clear();
      }
      self
        .role_name_index
        .insert((org_id, LocalHipStr::from(name)), role_id);
    }
  }

  /// Reads a resident `_sys` snapshot and refreshes SIEVE visited status.
  pub(crate) fn get_sys(&self, org_id: OrgId) -> Option<Rc<OrgSnapshot>> {
    match self
      .lru
      .borrow_mut()
      .as_mut()?
      .get(&OrgCacheKey::SysOrg(org_id))?
    {
      OrgCacheVal::SysOrg(snapshot) => Some(Rc::clone(snapshot)),
      _ => None,
    }
  }

  /// Peeks a resident `_sys` snapshot without mutating SIEVE visited status.
  pub(crate) fn peek_sys(&self, org_id: OrgId) -> Option<Rc<OrgSnapshot>> {
    match self
      .lru
      .borrow()
      .as_ref()?
      .peek(&OrgCacheKey::SysOrg(org_id))?
    {
      OrgCacheVal::SysOrg(snapshot) => Some(Rc::clone(snapshot)),
      _ => None,
    }
  }

  /// Reads a resident scoped PG role snapshot and refreshes SIEVE visited status.
  pub(crate) fn get_pg_role_snapshot(
    &self,
    org_id: OrgId,
    role_id: RoleId,
  ) -> Option<Rc<OrgSnapshot>> {
    match self
      .lru
      .borrow_mut()
      .as_mut()?
      .get(&OrgCacheKey::PgRoleSnapshot(org_id, role_id))?
    {
      OrgCacheVal::PgRoleSnapshot(snapshot) => Some(Rc::clone(snapshot)),
      _ => None,
    }
  }

  /// Reads one cached role `pg_oid` by `(org_id, role_id)`.
  pub(crate) fn get_pg_role_oid(&self, org_id: OrgId, role_id: RoleId) -> Option<u32> {
    match self
      .lru
      .borrow_mut()
      .as_mut()?
      .get(&OrgCacheKey::PgRoleOid(org_id, role_id))?
    {
      OrgCacheVal::PgRoleOid(oid) => Some(*oid),
      _ => None,
    }
  }

  /// Caches `(org_id, role_id) -> pg_oid` inside the bounded LRU.
  pub(crate) fn insert_pg_role_oid(&mut self, org_id: OrgId, role_id: RoleId, pg_oid: u32) {
    if pg_oid == 0 {
      return;
    }
    self.insert_entry(
      OrgCacheKey::PgRoleOid(org_id, role_id),
      OrgCacheVal::PgRoleOid(pg_oid),
    );
  }

  /// Drops the cached `pg_oid` of `(org_id, role_id)`.
  pub(crate) fn evict_pg_role_oid(&mut self, org_id: OrgId, role_id: RoleId) {
    self.remove_key(&OrgCacheKey::PgRoleOid(org_id, role_id));
  }

  /// Reads a resident `_pg` single-database entry by identifier and refreshes visited status.
  pub(crate) fn get_pg_db_by_id(&self, org_id: OrgId, db_id: DatabaseId) -> Option<Rc<PgDbAuth>> {
    match self
      .lru
      .borrow_mut()
      .as_mut()?
      .get(&OrgCacheKey::PgDb(org_id, db_id))?
    {
      OrgCacheVal::PgDb(entry) => Some(Rc::clone(entry)),
      _ => None,
    }
  }

  /// Reads a resident `_pg` single-database entry by normalized name and refreshes visited status.
  pub(crate) fn get_pg_db_by_name(
    &mut self,
    org_id: OrgId,
    normalized_name: &str,
  ) -> Option<Rc<PgDbAuth>> {
    let key = (org_id, LocalHipStr::from(normalized_name));
    let db_id = *self.pg_name_index.get(&key)?;
    match self.get_pg_db_by_id(org_id, db_id) {
      Some(entry) if normalize_db_name(entry.meta.name.as_str()) == normalized_name => Some(entry),
      _ => {
        self.pg_name_index.remove(&key);
        None
      }
    }
  }

  /// Reads a resident `_pg` startup role default when `acl_default_gen` still matches.
  pub(crate) fn get_pg_role_default(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    scope_db: Option<DatabaseId>,
    cur_acl_default_gen: u64,
  ) -> Option<Rc<PgRoleDefault>> {
    let key = OrgCacheKey::PgRoleDefault(org_id, role_id, scope_db);
    let mut borrow = self.lru.borrow_mut();
    let lru = borrow.as_mut()?;
    let entry = match lru.get(&key)? {
      OrgCacheVal::PgRoleDefault(entry) => Rc::clone(entry),
      _ => return None,
    };
    (entry.acl_default_gen == cur_acl_default_gen).then_some(entry)
  }

  /// Installs a `_sys` snapshot if its pre-read observation is still current.
  pub(crate) fn insert_sys_if_fresh(
    &mut self,
    org_id: OrgId,
    snapshot: Rc<OrgSnapshot>,
    observed: SysObserved,
  ) -> bool {
    if !self.is_sys_fresh(observed) {
      return false;
    }
    self.insert_entry(OrgCacheKey::SysOrg(org_id), OrgCacheVal::SysOrg(snapshot))
  }

  /// Installs a scoped PG role snapshot if its pre-read observation is current.
  pub(crate) fn insert_pg_role_snapshot_if_fresh(
    &mut self,
    org_id: OrgId,
    role_id: RoleId,
    snapshot: Rc<OrgSnapshot>,
    observed: SysObserved,
  ) -> bool {
    if !self.is_sys_fresh(observed) {
      return false;
    }
    self.insert_entry(
      OrgCacheKey::PgRoleSnapshot(org_id, role_id),
      OrgCacheVal::PgRoleSnapshot(snapshot),
    )
  }

  /// Installs a `_pg` database entry if its pre-read observation is still current.
  pub(crate) fn insert_pg_db_if_fresh(
    &mut self,
    org_id: OrgId,
    entry: Rc<PgDbAuth>,
    observed: PgObserved,
  ) -> bool {
    if !self.is_pg_db_fresh(observed) {
      return false;
    }
    let db_id = entry.meta.db_id;
    self.insert_entry(OrgCacheKey::PgDb(org_id, db_id), OrgCacheVal::PgDb(entry))
  }

  /// Installs a `_pg` startup-role entry if its pre-read observation is still current.
  pub(crate) fn insert_pg_role_default_if_fresh(
    &mut self,
    role_id: RoleId,
    scope_db: Option<DatabaseId>,
    entry: Rc<PgRoleDefault>,
    observed: PgObserved,
    cur_acl_default_gen: u64,
  ) -> bool {
    if !self.is_pg_default_fresh(observed, cur_acl_default_gen) {
      return false;
    }
    self.insert_entry(
      OrgCacheKey::PgRoleDefault(observed.org_id, role_id, scope_db),
      OrgCacheVal::PgRoleDefault(entry),
    )
  }

  /// Clears cached frozen-account entries for `org_id` and advances `frozen_gen`.
  pub(crate) fn invalidate_frozen_org(&self, org_id: OrgId) {
    self.frozen_gen.set(self.frozen_gen.get().saturating_add(1));
    if let Some(frozen) = self.frozen_lru.borrow_mut().as_mut() {
      let _ = frozen.remove_where(|(tid, _), _| *tid == org_id);
    }
  }

  /// Monotonic generation bumped on any `_sys` org/role snapshot invalidation.
  #[inline]
  pub(crate) fn sys_org_epoch(&self) -> u64 {
    self.sys_org_epoch
  }

  /// Invalidates only the `_sys` domain of `org_id`, leaving `_pg` entries intact.
  pub(crate) fn invalidate_sys_org(&mut self, org_id: OrgId) {
    self.sys_org_epoch = self.sys_org_epoch.wrapping_add(1);
    Self::bump_gen_map(&mut self.sys_gen_map, &mut self.sys_clear_gen, org_id);
    self.invalidate_frozen_org(org_id);
    self.role_name_index.retain(|(tid, _), _| *tid != org_id);
    if let Some(lru) = self.lru.get_mut() {
      let removed_li = lru.remove_where(|key, _| {
        matches!(
          key,
          OrgCacheKey::SysOrg(tid) | OrgCacheKey::PgRoleSnapshot(tid, _) if *tid == org_id
        )
      });
      for (key, val, _) in removed_li {
        Self::unlink_name_index(&mut self.pg_name_index, &key, &val);
      }
    }
  }

  /// Drops every cached scoped PG role snapshot of `org_id`, leaving `_sys` intact.
  pub(crate) fn evict_pg_role_snapshots_org(&mut self, org_id: OrgId) {
    if let Some(lru) = self.lru.get_mut() {
      let removed_li = lru.remove_where(
        |key, _| matches!(key, OrgCacheKey::PgRoleSnapshot(tid, _) if *tid == org_id),
      );
      for (key, val, _) in removed_li {
        Self::unlink_name_index(&mut self.pg_name_index, &key, &val);
      }
    }
  }

  /// Invalidates only one `_pg` database of `org_id`, leaving `_sys` intact.
  pub(crate) fn invalidate_pg_db(&mut self, org_id: OrgId, db_id: DatabaseId) {
    Self::bump_gen_map(&mut self.pg_gen_map, &mut self.pg_clear_gen, org_id);
    self.remove_key(&OrgCacheKey::PgDb(org_id, db_id));
  }

  /// Invalidates all `_pg` entries of `org_id`, leaving `_sys` intact.
  pub(crate) fn invalidate_pg_org(&mut self, org_id: OrgId) {
    Self::bump_gen_map(&mut self.pg_gen_map, &mut self.pg_clear_gen, org_id);
    if let Some(lru) = self.lru.get_mut() {
      let removed_li = lru.remove_where(|key, _| {
        matches!(
          key,
          OrgCacheKey::PgDb(tid, _) | OrgCacheKey::PgRoleDefault(tid, _, _) if *tid == org_id
        )
      });
      for (key, val, _) in removed_li {
        Self::unlink_name_index(&mut self.pg_name_index, &key, &val);
      }
    }
  }

  /// Drops every `_sys`, `_pg`, and frozen-account cache entry owned by `org_id`.
  pub(crate) fn evict_org_all(&mut self, org_id: OrgId) {
    self.sys_org_epoch = self.sys_org_epoch.wrapping_add(1);
    Self::bump_gen_map(&mut self.sys_gen_map, &mut self.sys_clear_gen, org_id);
    Self::bump_gen_map(&mut self.pg_gen_map, &mut self.pg_clear_gen, org_id);
    if let Some(lru) = self.lru.get_mut() {
      let removed_li = lru.remove_where(|key, _| {
        matches!(
          key,
          OrgCacheKey::SysOrg(tid)
            | OrgCacheKey::PgRoleSnapshot(tid, _)
            | OrgCacheKey::PgRoleOid(tid, _)
            | OrgCacheKey::PgDb(tid, _)
            | OrgCacheKey::PgRoleDefault(tid, _, _)
            if *tid == org_id
        )
      });
      for (key, val, _) in removed_li {
        Self::unlink_name_index(&mut self.pg_name_index, &key, &val);
      }
    }
    if let Some(frozen) = self.frozen_lru.borrow_mut().as_mut() {
      let _ = frozen.remove_where(|(tid, _), _| *tid == org_id);
    }
    self.role_name_index.retain(|(tid, _), _| *tid != org_id);
  }

  /// Drops every entry across both domains and advances both clear generations.
  pub(crate) fn clear_all(&mut self) {
    self.sys_org_epoch = self.sys_org_epoch.wrapping_add(1);
    self.sys_clear_gen = self.sys_clear_gen.saturating_add(1);
    self.pg_clear_gen = self.pg_clear_gen.saturating_add(1);
    self.sys_gen_map.clear();
    self.pg_gen_map.clear();
    if let Some(lru) = self.lru.get_mut() {
      lru.clear();
    }
    if let Some(frozen) = self.frozen_lru.get_mut() {
      frozen.clear();
    }
    self.pg_name_index.clear();
    self.role_name_index.clear();
  }

  /// Advances one domain's per-org generation, pruning the map when bounded.
  fn bump_gen_map(map: &mut HashMap<OrgId, u64>, clear_gen: &mut u64, org_id: OrgId) {
    if map.len() >= GEN_TRACK_BOUND && !map.contains_key(&org_id) {
      map.clear();
      *clear_gen = clear_gen.saturating_add(1);
    }
    let epoch = map.entry(org_id).or_default();
    *epoch = epoch.saturating_add(1);
  }

  /// Inserts one entry while enforcing both `max_entry_cnt` and `max_byte_cnt`.
  ///
  /// Returns whether the entry is resident after the insert attempt.
  fn insert_entry(&mut self, key: OrgCacheKey, val: OrgCacheVal) -> bool {
    self.remove_key(&key);
    let db_name_entry =
      if let (OrgCacheKey::PgDb(org_id, db_id), OrgCacheVal::PgDb(db)) = (&key, &val) {
        let name_key = (
          *org_id,
          LocalHipStr::from(normalize_db_name(db.meta.name.as_str())),
        );
        if let Some(&old_db_id) = self.pg_name_index.get(&name_key)
          && old_db_id != *db_id
        {
          self.remove_key(&OrgCacheKey::PgDb(*org_id, old_db_id));
        }
        Some((name_key, *db_id))
      } else {
        None
      };
    let add_bytes = val.byte_cnt();
    if self.max_entry_cnt == 0 || add_bytes > self.max_byte_cnt {
      return false;
    }
    let Some(lru) = self.lru.get_mut() else {
      return false;
    };
    let pg_name_index = &mut self.pg_name_index;
    let Ok(replaced) = lru.insert_on_evict(key, val, add_bytes, |evicted_key, evicted_val, _| {
      Self::unlink_name_index(pg_name_index, &evicted_key, &evicted_val);
    }) else {
      return false;
    };
    if let Some((rk, rv, _)) = replaced {
      Self::unlink_name_index(pg_name_index, &rk, &rv);
    }
    if let Some((name_key, db_id)) = db_name_entry {
      self.pg_name_index.insert(name_key, db_id);
    }
    true
  }

  /// Removes one explicit key without counting it as a capacity eviction.
  fn remove_key(&mut self, key: &OrgCacheKey) {
    if let Some(lru) = self.lru.get_mut()
      && let Some((k, val, _)) = lru.remove(key)
    {
      Self::unlink_name_index(&mut self.pg_name_index, &k, &val);
    }
  }

  /// Reconciles the database name index after entry removal or eviction.
  fn unlink_name_index(
    pg_name_index: &mut HashMap<(OrgId, LocalHipStr<'static>), DatabaseId>,
    key: &OrgCacheKey,
    val: &OrgCacheVal,
  ) {
    if let (OrgCacheKey::PgDb(org_id, db_id), OrgCacheVal::PgDb(db)) = (key, val) {
      let name_key = (
        *org_id,
        LocalHipStr::from(normalize_db_name(db.meta.name.as_str())),
      );
      if pg_name_index.get(&name_key) == Some(db_id) {
        pg_name_index.remove(&name_key);
      }
    }
  }
}
