//! Per-core tenant-plane login routing and connection admission.
//!
//! [`PgTenantAuth`] binds one [`TenantPlane`] to the PostgreSQL database
//! namespace of one worker core. The plane owns tenant routing, negative
//! caching, TLS policy, engine allocation, login privilege, credential
//! verification and the durable `SYS_CONN_LEASE` quotas; this module only
//! resolves the PostgreSQL database row and maps the shared lookup onto the
//! wire-protocol payload.

use std::{io, rc::Rc};

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, Error as BaseError, LeaseOwnerId, RoleId, RoleScope,
  TenantId, TimeoutBudget, Tso,
};
use anydb_catalog::{DatabaseMeta, Error as CatalogError};
use anydb_engine_spi::{ConnLease, EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_kv::{KvClient, TiKvClient};
use anydb_pg_err::{
  PgDiag, SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
  SQLSTATE_INVALID_CATALOG_NAME, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_OBJECT_NOT_IN_PREREQUISITE_STATE, SQLSTATE_UNDEFINED_OBJECT,
};
use anydb_pg_proto::{AuthLookup, pg_error};
use anydb_plan::resolve_role_member;
use anydb_runtime::Error as RuntimeError;
use anydb_tenant::{
  AuthLookup as TenantAuthLookup, Error as TenantError, RoleMember, TenantMeta, TenantPlane,
  TenantRole, TiKvTenantStore,
};
use hio_sync::AbortToken;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet, HashSetExt};

use crate::{
  catalog_store,
  engine::{EngineCtx, ObjAclKind, ObjAclTarget, PRIV_DB_CONNECT, PUBLIC_ROLE_ID},
  sql::exec_bridge::engine_diag,
};

/// Tenant snapshots one worker core keeps resident.
const DEFAULT_TENANT_CACHE_CAP: usize = 1_024;

/// Per-core tenant plane over the shared TiKV-backed `<prefix>_sys` store.
pub type EmbedTenantPlane<B = TiKvClient> = TenantPlane<TiKvTenantStore<B>, TiKvTenantStore<B>>;

/// Cached roles, memberships and database descriptors of one tenant.
///
/// A login reuses this snapshot instead of firing `list_role_li`,
/// `list_role_member_li` and `list_database_li` on every connection. It is
/// dropped only by a tenant invalidation or a database DDL of that tenant.
///
/// The `Pg` membership adjacency, the `(granted, member)` name pairs and the
/// per-database grant sets are built once at load time, so repeated logins and
/// access checks never rebuild the indexes.
#[derive(Debug)]
pub(crate) struct TenantSnapshot {
  /// Live roles of the tenant.
  pub role_li: Vec<TenantRole>,
  /// Role membership edges of the tenant.
  pub role_member_li: Vec<RoleMember>,
  /// Database descriptors of the tenant.
  pub database_li: Vec<DatabaseMeta>,
  /// Position of each database name in `database_li`.
  db_by_name: HashMap<Box<str>, usize>,
  /// Position of each database id in `database_li`.
  db_by_id: HashMap<DatabaseId, usize>,
  /// Position of each role id in `role_li` (first occurrence wins).
  role_pos_by_id: HashMap<RoleId, usize>,
  /// `Pg` membership adjacency; one BFS walk is `O(V + E)` without rebuilds.
  pg_edge_map: HashMap<RoleId, Vec<RoleId>>,
  /// `(granted, member)` name pairs of `Pg` roles, built once at load.
  pg_pair_li: Vec<(LocalHipStr<'static>, LocalHipStr<'static>)>,
  /// `Pg` roles granted direct access per database id.
  pg_db_grant_map: HashMap<DatabaseId, HashSet<RoleId>>,
}

/// PostgreSQL authentication adapter over one worker core's tenant plane.
#[derive(Clone)]
pub struct PgTenantAuth<B: KvClient = TiKvClient> {
  plane: Rc<EmbedTenantPlane<B>>,
  engine: Rc<EngineCtx<B>>,
  default_tenant: Option<LocalHipStr<'static>>,
}

impl<B: KvClient> PgTenantAuth<B> {
  /// Builds one worker core's tenant plane and registers it for invalidation.
  ///
  /// Every worker core must pass its own `core_id`; two cores sharing an
  /// identity would overwrite each other's `SYS_CONN_LEASE` slice.
  ///
  /// # Errors
  ///
  /// Returns a worker identity or tenant cache construction failure.
  pub fn new(
    engine: Rc<EngineCtx<B>>,
    core_id: u32,
    default_tenant: Option<&str>,
  ) -> anydb_runtime::Result<Self> {
    let plane = Rc::new(TenantPlane::with_node(
      DEFAULT_TENANT_CACHE_CAP,
      engine.tenant_store()?,
      engine.tenant_store()?,
      engine.node_id_wire(),
      core_id,
      LeaseOwnerId::generate().map_err(|err| RuntimeError::Runtime(Box::new(err.to_string())))?,
    )?);
    engine.register_tenant_plane(&plane);
    Ok(Self {
      plane,
      engine,
      default_tenant: default_tenant.map(LocalHipStr::from),
    })
  }

  /// Tenant plane owned by this worker core.
  #[inline]
  pub fn plane(&self) -> &EmbedTenantPlane<B> {
    self.plane.as_ref()
  }

  /// Number of quota scopes currently holding at least one connection.
  #[inline]
  pub fn active_lease_cnt(&self) -> usize {
    self.plane.active_lease_cnt()
  }

  /// Renews or re-fences every active durable lease slice.
  ///
  /// # Errors
  ///
  /// Returns the PD clock, `SYS_CONN_LEASE` or cancellation failure.
  pub async fn renew_active_lease_li(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> anydb_tenant::Result<usize> {
    self.plane.renew_active_lease_li(budget, abort).await
  }

  /// Releases every idle slice whose disconnect grace has elapsed.
  ///
  /// # Errors
  ///
  /// Returns the `SYS_CONN_LEASE` release failure.
  pub async fn flush_disconnect_grace(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> anydb_tenant::Result<usize> {
    self.plane.flush_disconnect_grace(budget, abort).await
  }

  /// Fills the deployment default tenant into the routing request.
  #[inline]
  fn effective_req<'a>(&'a self, req: &'a EngineLoginReq<'a>) -> EngineLoginReq<'a> {
    EngineLoginReq {
      default_tenant: req.default_tenant.or(self.default_tenant.as_deref()),
      ..*req
    }
  }

  /// Resolves the PostgreSQL database row named by the login.
  ///
  /// The tenant database list comes from the cached tenant snapshot, so a
  /// repeated login of a `DatabaseScoped` role performs no control-plane RPC.
  fn resolve_database<'a>(
    role: &TenantRole,
    name: &str,
    snapshot: &'a TenantSnapshot,
  ) -> Result<&'a DatabaseMeta, BaseError> {
    if !role.can_login {
      return Err(BaseError::Auth);
    }
    let index = if name.is_empty() {
      let db_id = role.allowed_db_id.ok_or(BaseError::Auth)?;
      snapshot.db_by_id.get(&db_id)
    } else {
      snapshot.db_by_name.get(name)
    };
    let database = index
      .and_then(|index| snapshot.database_li.get(*index))
      .ok_or(BaseError::Catalog("database"))?;
    if !database.allow_connections {
      return Err(BaseError::Auth);
    }
    // Like PostgreSQL, a cluster superuser may open every database of its
    // tenant even though the role row names one home database. Non-superusers
    // may open their assigned database, databases they own, or databases whose
    // owner/grantee role they are a member of.
    if !role_can_access_db(role, database, snapshot) {
      return Err(BaseError::Auth);
    }
    Ok(database)
  }
}

impl<B: KvClient> EngineCtx<B> {
  /// Returns the cached role, membership and database snapshot of one tenant.
  ///
  /// # Errors
  ///
  /// Returns the first control-plane read failure.
  pub(crate) async fn tenant_snapshot(
    &self,
    tenant_id: TenantId,
    budget: TimeoutBudget,
  ) -> anydb_runtime::Result<Rc<TenantSnapshot>> {
    if let Some(snapshot) = self.inval.tenant_cache.borrow().get(&tenant_id) {
      return Ok(Rc::clone(snapshot));
    }
    let store = self.tenant_store()?;
    let role_li = store.list_role_li(tenant_id, budget).await?;
    let role_member_li = store.list_role_member_li(tenant_id, budget).await?;
    let database_li = self.catalog.kv.list_database_li(tenant_id, budget).await?;
    let tso = self.kv_backend().tso().await?;
    let (_, db_acl_li) =
      catalog_store::load_tenant_acl_li_at(&self.catalog.kv, tenant_id, Tso(tso), budget).await?;
    {
      let mut acl = self.catalog.acl.borrow_mut();
      for entry in &db_acl_li {
        let db_id = DatabaseId::new(entry.obj_id);
        acl.set_obj_acl(
          ObjAclTarget {
            tenant_id,
            db_id,
            kind: ObjAclKind::Database,
            obj_id: entry.obj_id,
          },
          &entry.grant_li,
          true,
        );
      }
    }
    let db_by_name = database_li
      .iter()
      .enumerate()
      .map(|(index, db)| (db.name.as_str().into(), index))
      .collect();
    let db_by_id = database_li
      .iter()
      .enumerate()
      .map(|(index, db)| (db.db_id, index))
      .collect();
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
    let pg_pair_li = role_member_li
      .iter()
      .filter(|edge| edge.engine == EngineKind::Pg)
      .filter_map(|edge| {
        Some((
          name_by_id.get(&edge.role_id)?.clone(),
          name_by_id.get(&edge.member_id)?.clone(),
        ))
      })
      .collect();
    let mut pg_db_grant_map: HashMap<DatabaseId, HashSet<RoleId>> = HashMap::default();
    for role in role_li.iter().filter(|role| role.engine == EngineKind::Pg) {
      if let Some(db_id) = role.allowed_db_id {
        pg_db_grant_map
          .entry(db_id)
          .or_default()
          .insert(role.role_id);
      }
    }
    for entry in &db_acl_li {
      let db_id = DatabaseId::new(entry.obj_id);
      let set = pg_db_grant_map.entry(db_id).or_default();
      for grant in &entry.grant_li {
        if grant.bits & PRIV_DB_CONNECT != 0 {
          set.insert(grant.role_id);
        }
      }
    }
    let snapshot = Rc::new(TenantSnapshot {
      role_li,
      role_member_li,
      database_li,
      db_by_name,
      db_by_id,
      role_pos_by_id,
      pg_edge_map,
      pg_pair_li,
      pg_db_grant_map,
    });
    self
      .inval
      .tenant_cache
      .borrow_mut()
      .insert(tenant_id, Rc::clone(&snapshot));
    Ok(snapshot)
  }

  /// Returns the resident tenant snapshot without hitting storage.
  pub(crate) fn cached_tenant_snapshot(&self, tenant_id: TenantId) -> Option<Rc<TenantSnapshot>> {
    self.inval.tenant_cache.borrow().get(&tenant_id).cloned()
  }

  /// Validates connection, database access, membership, and optional replication privilege.
  ///
  /// Every failure keeps its own SQLSTATE: a KV read fault keeps the storage
  /// layer's recovery class instead of collapsing into an internal error, a
  /// missing database is `3D000`, a disabled login is `28000` and a database
  /// refusing connections is `55000`.
  pub async fn validate_session_access(
    &self,
    auth: &SessionIdentity,
    require_repl: bool,
    budget: TimeoutBudget,
  ) -> anydb_pg_proto::PgResult<()> {
    self
      .ensure_db_loaded(auth.tenant_id, auth.db_id, budget)
      .await
      .map_err(engine_diag)?;
    if self
      .catalog
      .dir
      .borrow()
      .database_name(auth.tenant_id, auth.db_id)
      .is_none()
    {
      return Err(pg_error(
        SQLSTATE_INVALID_CATALOG_NAME,
        format!("database \"{}\" does not exist", auth.db_name),
      ));
    }
    let snapshot = self
      .tenant_snapshot(auth.tenant_id, budget)
      .await
      .map_err(engine_diag)?;
    let role = snapshot
      .pg_role_of(auth.role_id)
      .filter(|r| r.tenant_id == auth.tenant_id)
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_UNDEFINED_OBJECT,
          format!("role \"{}\" does not exist", auth.role_name),
        )
      })?;
    if !role.can_login {
      return Err(pg_error(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        format!("role \"{}\" is not permitted to log in", auth.role_name),
      ));
    }
    let database = snapshot
      .db_by_id
      .get(&auth.db_id)
      .and_then(|pos| snapshot.database_li.get(*pos))
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_INVALID_CATALOG_NAME,
          format!("database \"{}\" does not exist", auth.db_name),
        )
      })?;
    if !database.allow_connections {
      return Err(pg_error(
        SQLSTATE_OBJECT_NOT_IN_PREREQUISITE_STATE,
        format!(
          "database \"{}\" is not currently accepting connections",
          database.name
        ),
      ));
    }
    if !role_can_access_db(role, database, &snapshot) {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "permission denied for database",
      ));
    }
    if require_repl && role.scope != RoleScope::ClusterSuperuser && !role.can_replicate {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "must be superuser or replication role to start replication",
      ));
    }
    let startup_role =
      self
        .catalog
        .acl
        .borrow()
        .role_default_role(auth.tenant_id, auth.role_id, auth.db_id);
    validate_startup_role(
      role,
      auth.db_id,
      &snapshot,
      startup_role.as_ref().map(|(id, name)| (*id, name.as_str())),
    )
    .map_err(|reject| startup_role_diag(reject, auth.db_name.as_str()))?;
    Ok(())
  }

  /// Drops the cached tenant snapshot after a database DDL of that tenant.
  ///
  /// A database create, drop or `ALLOW_CONNECTIONS` change also changes the
  /// tenant's database list, so the complete-list residency mark is cleared
  /// with the snapshot.
  pub fn invalidate_tenant_cache(&self, tenant_id: TenantId) {
    self.inval.tenant_cache.borrow_mut().remove(&tenant_id);
    self
      .catalog
      .dir
      .borrow_mut()
      .clear_tenant_dbs_loaded(tenant_id);
  }
}

/// Role of one id, resolved through the resident position index.
impl TenantSnapshot {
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

/// Whether `role` may open `database` through ownership or membership.
fn role_can_access_db(
  role: &TenantRole,
  database: &DatabaseMeta,
  snapshot: &TenantSnapshot,
) -> bool {
  // Only tenant-wide scopes may open every database without an explicit
  // boundary. A database-scoped role with `allowed_db_id == None` has no
  // direct access at all; ownership or a granted role membership is required.
  if matches!(
    role.scope,
    RoleScope::ClusterSuperuser | RoleScope::TenantAdmin
  ) || database.owner_role_id == role.role_id
    || role.allowed_db_id == Some(database.db_id)
  {
    return true;
  }
  // Walk the snapshot's resident adjacency toward every grant role of this
  // database, so the check is one O(V + E) pass with no rebuild per login.
  let empty = HashSet::new();
  let granted = snapshot
    .pg_db_grant_map
    .get(&database.db_id)
    .unwrap_or(&empty);
  if granted.contains(&role.role_id) || granted.contains(&PUBLIC_ROLE_ID) {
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
      if granted.contains(&next) || next == database.owner_role_id {
        return true;
      }
      queue.push(next);
    }
  }
  false
}

/// Rejection reason of a configured `ALTER ROLE ... SET role` target.
enum StartupRoleReject<'a> {
  /// The configured target role no longer exists in the tenant.
  Missing(&'a str),
  /// The login role is no longer a member of the configured target role.
  NotGranted,
  /// The configured target role belongs to another database.
  DatabaseScope,
}

/// `(granted role, member role)` name pairs of one tenant snapshot.
///
/// The pairs are precomputed when the snapshot loads, so membership checks
/// never rebuild the name map.
pub(crate) fn role_member_pair_li(
  snapshot: &TenantSnapshot,
) -> &[(LocalHipStr<'static>, LocalHipStr<'static>)] {
  &snapshot.pg_pair_li
}

/// Rechecks a configured startup role before a session may assume it.
///
/// A role that vanished, lost its membership edge or belongs to another
/// database is rejected instead of silently leaving the session on the login
/// role, because the stored configuration would otherwise grant a stale
/// escalation.
fn validate_startup_role<'a>(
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
fn startup_role_diag(reject: StartupRoleReject<'_>, db_name: &str) -> Box<PgDiag> {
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

/// Maps one control-plane read failure onto the authentication error contract.
///
/// A failover window must never be reported as a bad password. Only a missing
/// tenant, role or database maps onto [`BaseError::Auth`]; cancellation,
/// deadlines and storage failures keep their own category so the connection
/// pool reconnects or retries instead of answering `28000`.
pub fn resolve_auth_error(err: RuntimeError) -> BaseError {
  match err {
    RuntimeError::Tenant(err) => match *err {
      TenantError::UnknownTenant
      | TenantError::EngineDisabled { .. }
      | TenantError::TlsRequired { .. }
      | TenantError::RoleNotAuthorized => BaseError::Auth,
      other => other.to_base(),
    },
    RuntimeError::Catalog(err) => match *err {
      CatalogError::DatabaseNotFound { .. } => BaseError::Auth,
      other => other.into(),
    },
    RuntimeError::Kv(err) => (*err).into(),
    other => BaseError::Io(io::Error::other(other.to_string())),
  }
}

impl<B: KvClient> EngineAuthSpi for PgTenantAuth<B> {
  type Lookup = AuthLookup;

  /// Resolves one login inside the tenant named by the request.
  ///
  /// A role is authoritative only inside its own tenant: the tenant plane
  /// answers an absent or foreign role with [`BaseError::Auth`], which renders
  /// `28000` and never falls back to the deployment default tenant or an empty
  /// placeholder role. The password path stays separate: a present role with a
  /// verifier proceeds to SCRAM, whose mismatch renders `28P01`.
  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Self::Lookup, BaseError> {
    if abort.is_aborted() {
      return Err(BaseError::Canceled);
    }
    let effective = self.effective_req(req);
    let tenant_lookup = self.plane.resolve_auth(&effective, timeout, abort).await?;
    let tenant_id = tenant_lookup.identity.tenant_id;
    let snapshot = self
      .engine
      .tenant_snapshot(tenant_id, timeout)
      .await
      .map_err(resolve_auth_error)?;
    // The role row must belong to the resolved tenant; an identifier owned by
    // another tenant never authorizes this session.
    let role = snapshot
      .pg_role_of(tenant_lookup.identity.role_id)
      .filter(|role| role.tenant_id == tenant_id)
      .ok_or(BaseError::Auth)?;
    let database = Self::resolve_database(role, req.database_name, &snapshot)?;
    {
      let mut dir = self.engine.catalog.dir.borrow_mut();
      for db in &snapshot.database_li {
        dir.insert_database_meta(tenant_id, db.clone());
      }
    }
    // The database scope is loaded after SCRAM succeeds, inside
    // `validate_session_access`, so an unauthenticated peer cannot trigger
    // catalog reads.
    let startup_role =
      self
        .engine
        .catalog
        .acl
        .borrow()
        .role_default_role(tenant_id, role.role_id, database.db_id);
    validate_startup_role(
      role,
      database.db_id,
      &snapshot,
      startup_role.as_ref().map(|(id, name)| (*id, name.as_str())),
    )
    .map_err(|reject| match reject {
      StartupRoleReject::Missing(_) | StartupRoleReject::NotGranted => BaseError::Permission,
      StartupRoleReject::DatabaseScope => {
        BaseError::InvalidParameter("configured startup role is bound to another database")
      }
    })?;
    let role_cap = tenant_lookup.role_cap();
    let identity = SessionIdentity {
      db_id: database.db_id,
      db_name: database.name.clone(),
      db_ceiling: database.timeout_ceiling,
      ..tenant_lookup.identity
    };
    Ok(AuthLookup {
      identity,
      valid_until_us: tenant_lookup.valid_until_us,
      credential: tenant_lookup.credential,
      bypass_rls: tenant_lookup.bypass_rls,
      tenant_cap: tenant_lookup.tenant_cap,
      engine_cap: tenant_lookup.engine_cap,
      db_cap: database.max_conn,
      role_cap,
    })
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<ConnLease, BaseError> {
    // The shared plane recomputes every layer from its resident snapshot, so
    // the mapped payload only has to carry the identity and database cap.
    let tenant_lookup = TenantAuthLookup {
      identity: lookup.identity.clone(),
      valid_until_us: lookup.valid_until_us,
      credential: lookup.credential.clone(),
      bypass_rls: lookup.bypass_rls,
      tenant_cap: lookup.tenant_cap,
      engine_cap: lookup.engine_cap,
      db_cap: lookup.db_cap,
      role_conn_limit: role_conn_limit(lookup.role_cap),
      // The lease path only needs identity and caps; ACLs stay on the
      // authenticated wire lookup rather than the quota request.
      acl_li: Vec::new(),
    };
    self
      .plane
      .acquire_conn_lease(&tenant_lookup, timeout, abort)
      .await
  }

  async fn release_conn_lease(&self, lease: ConnLease) -> Result<(), BaseError> {
    self.plane.release_conn_lease(lease).await
  }
}

/// Converts the normalized access-layer role cap back into `rolconnlimit`.
///
/// `None` restores the inheriting `-1`, while `Some(0)` stays a denial and must
/// never be widened to the unlimited sentinel.
#[inline]
fn role_conn_limit(role_cap: Option<u32>) -> i32 {
  match role_cap {
    None => -1,
    Some(cap) => i32::try_from(cap).unwrap_or(i32::MAX),
  }
}

/// Normalizes one `pg_authid.rolconnlimit` value.
///
/// A negative value inherits the outer layers, zero forbids every login and a
/// positive value is a hard cap.
#[inline]
fn role_cap_from_conn_limit(conn_limit: i32) -> Option<u32> {
  match conn_limit {
    0 => Some(0),
    limit if limit > 0 => Some(u32::try_from(limit).unwrap_or(u32::MAX)),
    _ => None,
  }
}

/// Builds the shared identity of one catalog role.
///
/// The embedded tests and the seeded instance share this conversion so the
/// identity fields never drift from the catalog descriptors.
#[must_use]
pub fn session_identity(
  tenant: &TenantMeta,
  database: &DatabaseMeta,
  role: &TenantRole,
) -> SessionIdentity {
  SessionIdentity {
    user_id: role.user_id,
    engine: EngineKind::Pg,
    tenant_id: tenant.tenant_id,
    tenant_name: tenant.name.clone(),
    db_id: database.db_id,
    db_name: database.name.clone(),
    role_id: role.role_id,
    role_name: role.name.clone(),
    scope: role.scope,
    is_superuser: role.scope == RoleScope::ClusterSuperuser,
    can_replicate: role.can_replicate,
    require_tls: tenant.require_tls,
    tenant_ceiling: tenant.timeout_ceiling,
    db_ceiling: database.timeout_ceiling,
    role_ceiling: role.timeout_ceiling,
  }
}

/// Builds one resolved login from catalog descriptors.
#[must_use]
pub fn auth_lookup(tenant: TenantMeta, database: DatabaseMeta, role: TenantRole) -> AuthLookup {
  let identity = session_identity(&tenant, &database, &role);
  let credential = role.scram_verifier().map_or(AuthCredential::None, |raw| {
    AuthCredential::ScramSha256(raw.to_vec())
  });
  AuthLookup {
    identity,
    valid_until_us: role.valid_until_us,
    credential,
    bypass_rls: role.bypass_rls,
    tenant_cap: tenant.max_conn,
    engine_cap: 0,
    db_cap: database.max_conn,
    role_cap: role_cap_from_conn_limit(role.conn_limit),
  }
}

/// Converts one protocol-neutral login error back into a wire diagnostic.
pub fn auth_diag(err: BaseError) -> Box<PgDiag> {
  match err {
    BaseError::Catalog(_) => pg_error(SQLSTATE_INVALID_CATALOG_NAME, "database does not exist"),
    other => Box::new(other.to_diag()),
  }
}
