//! Targeted `_sys` role-graph and `_pg` single-database authentication lookups.

use core::{mem::size_of, str::from_utf8};
use std::rc::Rc;

use anydb_base::{
  DatabaseId, EngineKind, RoleId, RoleScope, TenantId, TimeoutBudget,
};
use anydb_catalog::{DatabaseMeta, MetaKind, MetaObject, MetaObjectKey};
use anydb_kv::KvClient;
use anydb_pg_err::{
  PgDiag, SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_UNDEFINED_OBJECT,
};
use anydb_pg_proto::pg_error;
use anydb_plan::resolve_role_member;
use anydb_runtime::{Error as RuntimeError, Result as RuntimeResult};
use anydb_tenant::{RoleMember, TenantRole};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet, HashSetExt};

use super::{
  EngineCtx, ObjAclKind, PRIV_DB_CONNECT, PUBLIC_ROLE_ID, PgDbAuth, PgRoleDefault, SchemaId,
  TableAclGrant, TenantCacheStat, seed_id,
};

/// Bounded reload attempts when a concurrent invalidation lands across an await.
const AUTH_RELOAD_RETRY: u32 = 3;
/// Reserved schema identifier of tenant-wide ACL rows in `SYS_META_EXT`.
const ACL_SCHEMA_ID: SchemaId = SchemaId::new(0);
/// Reserved database identifier of tenant-wide ACL rows in `SYS_META_EXT`.
const TENANT_ACL_DB_ID: DatabaseId = DatabaseId::new(0);
/// Payload format version across `SYS_META_EXT` rows.
const EXT_PAYLOAD_VER: u8 = 1;
/// Discriminant for startup `ALTER ROLE ... SET role` payloads.
const EXT_TAG_ROLE_DEFAULT_ROLE: u8 = 6;
/// Discriminant for non-table object ACL payloads.
const EXT_TAG_OBJ_ACL: u8 = 9;

/// Cached `_sys` role and membership graph of one tenant.
///
/// Database descriptors are deliberately excluded so neither cold nor warm
/// logins load or clone all `D` databases of a tenant; full database listing
/// lives exclusively in [`EngineCtx::ensure_tenant_dbs_loaded`] for `pg_database`.
#[derive(Debug)]
pub(crate) struct TenantSnapshot {
  /// Live roles of the tenant.
  pub role_li: Vec<TenantRole>,
  /// Role membership edges of the tenant.
  pub role_member_li: Vec<RoleMember>,
  /// Position of each role id in `role_li` (first occurrence wins).
  role_pos_by_id: HashMap<RoleId, usize>,
  /// `Pg` membership adjacency; one BFS walk is `O(V + E)` without rebuilds.
  pg_edge_map: HashMap<RoleId, Vec<RoleId>>,
  /// `(granted, member)` name pairs of `Pg` roles, built once at load.
  pg_pair_li: Vec<(LocalHipStr<'static>, LocalHipStr<'static>)>,
  /// Estimated resident byte size of this snapshot and its indices.
  byte_cnt: usize,
}

impl TenantSnapshot {
  /// Builds one `_sys` role/membership snapshot and computes its byte footprint.
  fn from_sys(role_li: Vec<TenantRole>, role_member_li: Vec<RoleMember>) -> Self {
    // Role IDs are local to an engine, even in a shared tenant snapshot.
    let role_pos_by_id = role_li
      .iter()
      .enumerate()
      .filter(|(_, role)| role.engine == EngineKind::Pg)
      .map(|(index, role)| (role.role_id, index))
      .collect();
    let pg_edge_map = role_member_li.iter().fold(
      HashMap::default(),
      |mut map: HashMap<RoleId, Vec<RoleId>>, member| {
        if member.engine == EngineKind::Pg {
          map
            .entry(member.member_id)
            .or_default()
            .push(member.role_id);
        }
        map
      },
    );
    let mut name_by_id: HashMap<RoleId, LocalHipStr<'static>> = HashMap::default();
    for role in role_li.iter().filter(|role| role.engine == EngineKind::Pg) {
      name_by_id.insert(role.role_id, role.name.clone());
    }
    let pg_pair_li: Vec<(LocalHipStr<'static>, LocalHipStr<'static>)> = role_member_li
      .iter()
      .filter(|edge| edge.engine == EngineKind::Pg)
      .filter_map(|edge| {
        Some((
          name_by_id.get(&edge.role_id)?.clone(),
          name_by_id.get(&edge.member_id)?.clone(),
        ))
      })
      .collect();
    let byte_cnt = snapshot_byte_cnt(&role_li, &role_member_li, &pg_pair_li);
    Self {
      role_li,
      role_member_li,
      role_pos_by_id,
      pg_edge_map,
      pg_pair_li,
      byte_cnt,
    }
  }

  /// Estimated resident byte footprint of this snapshot.
  #[inline]
  pub(crate) fn byte_cnt(&self) -> usize {
    self.byte_cnt
  }

  /// Role of one id, resolved through the resident position index.
  pub(crate) fn role_of(&self, role_id: RoleId) -> Option<&TenantRole> {
    self
      .role_pos_by_id
      .get(&role_id)
      .and_then(|pos| self.role_li.get(*pos))
  }

  /// `Pg` role of one id, resolved through the resident position index.
  pub(crate) fn pg_role_of(&self, role_id: RoleId) -> Option<&TenantRole> {
    self
      .role_of(role_id)
      .filter(|role| role.engine == EngineKind::Pg)
  }
}

/// Estimates resident bytes of one `_sys` role/membership snapshot.
fn snapshot_byte_cnt(
  role_li: &[TenantRole],
  role_member_li: &[RoleMember],
  pg_pair_li: &[(LocalHipStr<'static>, LocalHipStr<'static>)],
) -> usize {
  let mut total = size_of::<TenantSnapshot>();
  for role in role_li {
    total += size_of::<TenantRole>()
      + role.name.len()
      + role.scram_verifier().map_or(0, <[u8]>::len)
      + size_of::<(RoleId, usize)>();
  }
  total += role_member_li.len() * (size_of::<RoleMember>() + size_of::<RoleId>());
  for (granted, member) in pg_pair_li {
    total += size_of::<(LocalHipStr<'static>, LocalHipStr<'static>)>()
      + granted.len()
      + member.len();
  }
  total
}

/// Targeted lookup key for a single `_pg` database.
#[derive(Clone, Copy)]
pub(crate) enum DbLookupKey<'a> {
  Name(&'a str),
  Id(DatabaseId),
}

/// Rejection reason of a configured `ALTER ROLE ... SET role` target.
pub(crate) enum StartupRoleReject<'a> {
  /// The configured target role no longer exists in the tenant.
  Missing(&'a str),
  /// The login role is no longer a member of the configured target role.
  NotGranted,
  /// The configured target role belongs to another database.
  DatabaseScope,
}

/// `(granted role, member role)` name pairs of one tenant snapshot.
pub(crate) fn role_member_pair_li(
  snapshot: &TenantSnapshot,
) -> &[(LocalHipStr<'static>, LocalHipStr<'static>)] {
  &snapshot.pg_pair_li
}

/// Whether `role` may open `database` through ownership or membership.
pub(crate) fn role_can_access_db(
  role: &TenantRole,
  database: &DatabaseMeta,
  snapshot: &TenantSnapshot,
  connect_role_set: &HashSet<RoleId>,
) -> bool {
  if matches!(
    role.scope,
    RoleScope::ClusterSuperuser | RoleScope::TenantAdmin
  ) || database.owner_role_id == role.role_id
    || role.allowed_db_id == Some(database.db_id)
    || connect_role_set.contains(&role.role_id)
    || connect_role_set.contains(&PUBLIC_ROLE_ID)
  {
    return true;
  }
  let mut visited: HashSet<RoleId> = HashSet::new();
  let mut queue = vec![role.role_id];
  visited.insert(role.role_id);
  while let Some(cur) = queue.pop() {
    let Some(next_li) = snapshot.pg_edge_map.get(&cur) else {
      continue;
    };
    for &next in next_li {
      if !visited.insert(next) {
        continue;
      }
      if connect_role_set.contains(&next)
        || next == database.owner_role_id
        || snapshot
          .pg_role_of(next)
          .is_some_and(|granted| granted.allowed_db_id == Some(database.db_id))
      {
        return true;
      }
      queue.push(next);
    }
  }
  false
}

/// Rechecks a configured startup role before a session may assume it.
pub(crate) fn validate_startup_role<'a>(
  login: &TenantRole,
  db_id: DatabaseId,
  snapshot: &TenantSnapshot,
  target: Option<(RoleId, &'a str)>,
) -> Result<(), StartupRoleReject<'a>> {
  let Some((target_id, target_name)) = target else {
    return Ok(());
  };
  let role = snapshot
    .pg_role_of(target_id)
    .ok_or(StartupRoleReject::Missing(target_name))?;
  if login.scope != RoleScope::ClusterSuperuser {
    if role.scope == RoleScope::ClusterSuperuser {
      return Err(StartupRoleReject::NotGranted);
    }
    if !resolve_role_member(
      &snapshot.pg_pair_li,
      login.name.as_str(),
      role.name.as_str(),
    ) {
      return Err(StartupRoleReject::NotGranted);
    }
  }
  if let Some(allowed) = role.allowed_db_id
    && allowed != db_id
    && role.scope != RoleScope::ClusterSuperuser
  {
    return Err(StartupRoleReject::DatabaseScope);
  }
  Ok(())
}

/// Renders one startup-role rejection with its exact SQLSTATE.
pub(crate) fn startup_role_diag(reject: StartupRoleReject<'_>, db_name: &str) -> Box<PgDiag> {
  match reject {
    StartupRoleReject::Missing(name) => pg_error(
      SQLSTATE_UNDEFINED_OBJECT,
      format!("role \"{name}\" configured by ALTER ROLE ... SET role does not exist"),
    ),
    StartupRoleReject::NotGranted => pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "permission denied: the configured startup role is no longer granted to this login",
    ),
    StartupRoleReject::DatabaseScope => pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("cannot set the configured startup role in database \"{db_name}\""),
    ),
  }
}

impl<B: KvClient> EngineCtx<B> {
  /// Updates the entry-count and byte-count limits of this core's `tenant_cache`.
  #[doc(hidden)]
  pub fn set_tenant_cache_limit(&self, max_entry_cnt: usize, max_byte_cnt: usize) {
    self
      .inval
      .tenant_cache
      .borrow_mut()
      .set_limit(max_entry_cnt, max_byte_cnt);
  }

  /// Returns sizing, eviction and domain-generation metrics of `tenant_cache`.
  #[doc(hidden)]
  pub fn tenant_cache_stat(&self) -> TenantCacheStat {
    self.inval.tenant_cache.borrow().stat()
  }

  /// Returns the cached `_sys` role and membership snapshot of one tenant.
  ///
  /// # Errors
  ///
  /// Returns the first `_sys` control-plane read failure.
  pub(crate) async fn tenant_snapshot(
    &self,
    tenant_id: TenantId,
    budget: TimeoutBudget,
  ) -> RuntimeResult<Rc<TenantSnapshot>> {
    if let Some(snapshot) = self.inval.tenant_cache.borrow_mut().get_sys(tenant_id) {
      return Ok(snapshot);
    }
    let store = self.tenant_store()?;
    let mut latest = None;
    for _ in 0..AUTH_RELOAD_RETRY {
      let observed = self.inval.tenant_cache.borrow().observe_sys(tenant_id);
      let role_li = store.list_role_li(tenant_id, budget).await?;
      let role_member_li = store.list_role_member_li(tenant_id, budget).await?;
      let snapshot = Rc::new(TenantSnapshot::from_sys(role_li, role_member_li));
      if self
        .inval
        .tenant_cache
        .borrow_mut()
        .insert_sys_if_fresh(tenant_id, Rc::clone(&snapshot), observed)
      {
        return Ok(snapshot);
      }
      latest = Some(snapshot);
    }
    match latest {
      Some(snapshot) => Ok(snapshot),
      None => {
        let role_li = store.list_role_li(tenant_id, budget).await?;
        let role_member_li = store.list_role_member_li(tenant_id, budget).await?;
        Ok(Rc::new(TenantSnapshot::from_sys(role_li, role_member_li)))
      }
    }
  }

  /// Returns the resident `_sys` tenant snapshot without hitting storage.
  pub(crate) fn cached_tenant_snapshot(&self, tenant_id: TenantId) -> Option<Rc<TenantSnapshot>> {
    self.inval.tenant_cache.borrow().peek_sys(tenant_id)
  }

  /// Resolves one `_pg` database descriptor and its `CONNECT` ACL by point reads.
  pub(crate) async fn resolve_pg_db_auth(
    &self,
    tenant_id: TenantId,
    target: DbLookupKey<'_>,
    budget: TimeoutBudget,
  ) -> RuntimeResult<Option<Rc<PgDbAuth>>> {
    {
      let mut cache = self.inval.tenant_cache.borrow_mut();
      let hit = match target {
        DbLookupKey::Name(name) => cache.get_pg_db_by_name(tenant_id, name),
        DbLookupKey::Id(db_id) => cache.get_pg_db_by_id(tenant_id, db_id),
      };
      if let Some(entry) = hit {
        return Ok(Some(entry));
      }
    }
    let mut latest: Option<Rc<PgDbAuth>> = None;
    for _ in 0..AUTH_RELOAD_RETRY {
      let observed = self.inval.tenant_cache.borrow().observe_pg(tenant_id, 0);
      let (meta_opt, read_ts) = match target {
        DbLookupKey::Name(name) => {
          self
            .catalog
            .kv
            .get_database_by_name_with_ts(tenant_id, name, budget)
            .await?
        }
        DbLookupKey::Id(db_id) => {
          self
            .catalog
            .kv
            .get_database_with_ts(tenant_id, db_id, budget)
            .await?
        }
      };
      let Some(meta) = meta_opt else {
        if self.inval.tenant_cache.borrow().is_pg_db_fresh(observed) {
          return Ok(None);
        }
        latest = None;
        continue;
      };
      if self.is_db_dropped_at_or_after(tenant_id, meta.db_id, read_ts) {
        latest = None;
        continue;
      }
      let acl_key = db_obj_acl_meta_key(tenant_id, meta.db_id);
      let grant_li = match self.catalog.kv.get_meta_object(acl_key, budget).await? {
        Some(obj) => decode_db_obj_acl_payload(&obj)?,
        None => Vec::new(),
      };
      let entry = Rc::new(PgDbAuth::new(meta.clone(), &grant_li, PRIV_DB_CONNECT));
      if self
        .inval
        .tenant_cache
        .borrow_mut()
        .insert_pg_db_if_fresh(tenant_id, Rc::clone(&entry), observed)
      {
        self.record_db_created(tenant_id, meta.db_id, read_ts);
        return Ok(Some(entry));
      }
      latest = Some(entry);
    }
    Ok(latest)
  }

  /// Resolves one role's startup `ALTER ROLE ... SET role` target by point reads.
  pub(crate) async fn resolve_pg_role_default(
    &self,
    tenant_id: TenantId,
    role_id: RoleId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> RuntimeResult<Option<(RoleId, LocalHipStr<'static>)>> {
    if let Some(target) = self
      .resolve_one_role_default(tenant_id, role_id, Some(db_id), budget)
      .await?
    {
      return Ok(Some(target));
    }
    self
      .resolve_one_role_default(tenant_id, role_id, None, budget)
      .await
  }

  /// Resolves one `(tenant_id, role_id, scope_db)` startup-role slot and syncs `catalog.acl`.
  async fn resolve_one_role_default(
    &self,
    tenant_id: TenantId,
    role_id: RoleId,
    scope_db: Option<DatabaseId>,
    budget: TimeoutBudget,
  ) -> RuntimeResult<Option<(RoleId, LocalHipStr<'static>)>> {
    let cur_gen = self.catalog.acl.borrow().role_default_gen(tenant_id);
    if let Some(cached) = self
      .inval
      .tenant_cache
      .borrow_mut()
      .get_pg_role_default(tenant_id, role_id, scope_db, cur_gen)
    {
      self
        .catalog
        .acl
        .borrow_mut()
        .sync_role_default_role(tenant_id, role_id, scope_db, cached.target.clone());
      return Ok(cached.target.clone());
    }
    let mut latest = None;
    for _ in 0..AUTH_RELOAD_RETRY {
      let acl_gen = self.catalog.acl.borrow().role_default_gen(tenant_id);
      let observed = self
        .inval
        .tenant_cache
        .borrow()
        .observe_pg(tenant_id, acl_gen);
      let key = role_default_meta_key(tenant_id, role_id, scope_db);
      let target = match self.catalog.kv.get_meta_object(key, budget).await? {
        Some(obj) => Some(decode_role_default_payload(&obj)?),
        None => None,
      };
      let after_gen = self.catalog.acl.borrow().role_default_gen(tenant_id);
      let entry = Rc::new(PgRoleDefault::new(target.clone(), after_gen));
      if self
        .inval
        .tenant_cache
        .borrow_mut()
        .insert_pg_role_default_if_fresh(role_id, scope_db, entry, observed, after_gen)
      {
        self
          .catalog
          .acl
          .borrow_mut()
          .sync_role_default_role(tenant_id, role_id, scope_db, target.clone());
        return Ok(target);
      }
      latest = target;
    }
    Ok(latest)
  }

  /// Drops `_pg` cached database auth entries and the database-list residency
  /// mark of one tenant after a database DDL or database-level ACL change.
  pub fn invalidate_tenant_cache(&self, tenant_id: TenantId) {
    self.invalidate_pg_tenant_cache(tenant_id);
  }

  /// Drops only the `_sys` role and membership snapshot of `tenant_id`.
  pub(crate) fn invalidate_sys_tenant_cache(&self, tenant_id: TenantId) {
    self
      .inval
      .tenant_cache
      .borrow_mut()
      .invalidate_sys_tenant(tenant_id);
  }

  /// Drops one `_pg` database auth entry of `tenant_id` without touching `_sys`.
  pub(crate) fn invalidate_pg_db_cache(&self, tenant_id: TenantId, db_id: DatabaseId) {
    self
      .inval
      .tenant_cache
      .borrow_mut()
      .invalidate_pg_db(tenant_id, db_id);
  }

  /// Drops every `_pg` auth entry and complete-list mark of `tenant_id`.
  pub(crate) fn invalidate_pg_tenant_cache(&self, tenant_id: TenantId) {
    self
      .inval
      .tenant_cache
      .borrow_mut()
      .invalidate_pg_tenant(tenant_id);
    self
      .catalog
      .dir
      .borrow_mut()
      .clear_tenant_dbs_loaded(tenant_id);
  }
}

/// Builds the `SYS_META_EXT` key of one database's `ObjAclKind::Database` row.
fn db_obj_acl_meta_key(tenant_id: TenantId, db_id: DatabaseId) -> MetaObjectKey {
  let name = format!("acl:o:{}:{}", ObjAclKind::Database.tag(), db_id.get());
  let object_id = u64::MAX - seed_id("acl:obj", &name);
  MetaObjectKey {
    kind: MetaKind::Extension,
    tenant_id,
    db_id: TENANT_ACL_DB_ID,
    schema_id: ACL_SCHEMA_ID,
    object_id,
  }
}

/// Builds the `SYS_META_EXT` key of one role's startup `SET role` row.
fn role_default_meta_key(
  tenant_id: TenantId,
  role_id: RoleId,
  scope_db: Option<DatabaseId>,
) -> MetaObjectKey {
  let name = format!(
    "acl:r:{}:{}",
    role_id.get(),
    scope_db.map_or(0, DatabaseId::get)
  );
  let object_id = u64::MAX - seed_id("acl:role_default", &name);
  MetaObjectKey {
    kind: MetaKind::Extension,
    tenant_id,
    db_id: TENANT_ACL_DB_ID,
    schema_id: ACL_SCHEMA_ID,
    object_id,
  }
}

/// Decodes one persisted `ObjAclKind::Database` payload from `SYS_META_EXT`.
fn decode_db_obj_acl_payload(obj: &MetaObject) -> RuntimeResult<Vec<TableAclGrant>> {
  let mut buf = obj.payload.as_slice();
  if take_u8(&mut buf)? != EXT_PAYLOAD_VER {
    return Err(corrupt_ext("unsupported catalog object payload version"));
  }
  if take_u8(&mut buf)? != EXT_TAG_OBJ_ACL {
    return Err(corrupt_ext("unexpected extension tag for database acl"));
  }
  if ObjAclKind::from_tag(take_u8(&mut buf)?) != Some(ObjAclKind::Database) {
    return Err(corrupt_ext("unexpected object acl kind for database"));
  }
  let _obj_id = take_u64(&mut buf)?;
  let grant_cnt = take_u32(&mut buf)? as usize;
  if grant_cnt > buf.len() / 24 {
    return Err(corrupt_ext("database acl length exceeds remaining bytes"));
  }
  let mut grant_li = Vec::with_capacity(grant_cnt);
  for _ in 0..grant_cnt {
    let role_id = RoleId::new(take_u64(&mut buf)?);
    let bits = u16::try_from(take_u32(&mut buf)?).map_err(|_| corrupt_ext("invalid acl bits"))?;
    let grant_option_bits =
      u16::try_from(take_u32(&mut buf)?).map_err(|_| corrupt_ext("invalid acl grant option"))?
        & bits;
    let grantor = RoleId::new(take_u64(&mut buf)?);
    grant_li.push(TableAclGrant {
      role_id,
      bits,
      grant_option_bits,
      grantor,
    });
  }
  if !buf.is_empty() {
    return Err(corrupt_ext("trailing bytes in database acl payload"));
  }
  Ok(grant_li)
}

/// Decodes one persisted `RoleDefaultPayload` from `SYS_META_EXT`.
fn decode_role_default_payload(
  obj: &MetaObject,
) -> RuntimeResult<(RoleId, LocalHipStr<'static>)> {
  let mut buf = obj.payload.as_slice();
  if take_u8(&mut buf)? != EXT_PAYLOAD_VER {
    return Err(corrupt_ext("unsupported catalog object payload version"));
  }
  if take_u8(&mut buf)? != EXT_TAG_ROLE_DEFAULT_ROLE {
    return Err(corrupt_ext("unexpected extension tag for role default"));
  }
  let _role_id = RoleId::new(take_u64(&mut buf)?);
  let target_role_id = RoleId::new(take_u64(&mut buf)?);
  let str_len = take_u32(&mut buf)? as usize;
  let str_raw = take_slice(&mut buf, str_len)?;
  let target_str =
    from_utf8(str_raw).map_err(|_| corrupt_ext("invalid utf-8 in role default payload"))?;
  let target_name = LocalHipStr::from(target_str);
  if !buf.is_empty() {
    match take_u8(&mut buf)? {
      0 => {}
      1 => {
        let _ = take_u64(&mut buf)?;
      }
      _ => return Err(corrupt_ext("invalid opt u64 tag in role default payload")),
    }
  }
  if !buf.is_empty() {
    return Err(corrupt_ext("trailing bytes in role default payload"));
  }
  Ok((target_role_id, target_name))
}

fn corrupt_ext(reason: &'static str) -> RuntimeError {
  RuntimeError::Config(Box::new(String::from(reason)))
}

fn take_slice<'a>(buf: &mut &'a [u8], len: usize) -> RuntimeResult<&'a [u8]> {
  let (head, tail) = buf
    .split_at_checked(len)
    .ok_or_else(|| corrupt_ext("truncated catalog object payload"))?;
  *buf = tail;
  Ok(head)
}

fn take_u8(buf: &mut &[u8]) -> RuntimeResult<u8> {
  Ok(take_slice(buf, 1)?[0])
}

fn take_u32(buf: &mut &[u8]) -> RuntimeResult<u32> {
  let raw: [u8; 4] = take_slice(buf, 4)?
    .try_into()
    .map_err(|_| corrupt_ext("u32 slice mismatch"))?;
  Ok(u32::from_be_bytes(raw))
}

fn take_u64(buf: &mut &[u8]) -> RuntimeResult<u64> {
  let raw: [u8; 8] = take_slice(buf, 8)?
    .try_into()
    .map_err(|_| corrupt_ext("u64 slice mismatch"))?;
  Ok(u64::from_be_bytes(raw))
}
