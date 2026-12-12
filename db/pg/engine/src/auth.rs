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
  TenantId, TimeoutBudget, TimeoutCeiling,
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
  AuthLookup as TenantAuthLookup, Error as TenantError, RoleMember, TenantLoader, TenantMeta,
  TenantPlane, TenantRole, TiKvTenantStore,
};
use hio_sync::AbortToken;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet, HashSetExt};

use crate::{engine::EngineCtx, sql::exec_bridge::engine_diag};

/// Tenant snapshots one worker core keeps resident.
const DEFAULT_TENANT_CACHE_CAP: usize = 1_024;

/// Per-core tenant plane over the shared TiKV-backed `<prefix>_sys` store.
pub type EmbedTenantPlane<B = TiKvClient> = TenantPlane<TiKvTenantStore<B>, TiKvTenantStore<B>>;

/// Cached roles, memberships and database descriptors of one tenant.
///
/// A login reuses this snapshot instead of firing `list_role_li`,
/// `list_role_member_li` and `list_database_li` on every connection. It is
/// dropped only by a tenant invalidation or a database DDL of that tenant.
#[derive(Debug)]
pub(crate) struct TenantSnapshot {
  /// Live roles of the tenant.
  pub role_li: Vec<TenantRole>,
  /// Role membership edges of the tenant.
  pub role_member_li: Vec<RoleMember>,
  /// Database descriptors of the tenant.
  pub database_li: Vec<DatabaseMeta>,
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
      LeaseOwnerId::generate().map_err(|err| RuntimeError::Runtime(err.to_string()))?,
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
    tenant_id: TenantId,
    snapshot: &'a TenantSnapshot,
  ) -> Result<&'a DatabaseMeta, BaseError> {
    if !role.can_login {
      return Err(BaseError::Auth);
    }
    let database = if name.is_empty() {
      let db_id = role.allowed_db_id.ok_or(BaseError::Auth)?;
      snapshot
        .database_li
        .iter()
        .find(|db| db.db_id == db_id)
        .ok_or(BaseError::Catalog("database"))?
    } else {
      snapshot
        .database_li
        .iter()
        .find(|db| db.name.as_str() == name)
        .ok_or(BaseError::Catalog("database"))?
    };
    let _ = tenant_id;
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
    if let Some(snapshot) = self.tenant_cache.borrow().get(&tenant_id) {
      return Ok(Rc::clone(snapshot));
    }
    let store = self.tenant_store()?;
    let role_li = store.list_role_li(tenant_id, budget).await?;
    let role_member_li = store.list_role_member_li(tenant_id, budget).await?;
    let database_li = self.catalog.list_database_li(tenant_id, budget).await?;
    let snapshot = Rc::new(TenantSnapshot {
      role_li,
      role_member_li,
      database_li,
    });
    self
      .tenant_cache
      .borrow_mut()
      .insert(tenant_id, Rc::clone(&snapshot));
    Ok(snapshot)
  }

  /// Returns the resident tenant snapshot without hitting storage.
  pub(crate) fn cached_tenant_snapshot(&self, tenant_id: TenantId) -> Option<Rc<TenantSnapshot>> {
    self.tenant_cache.borrow().get(&tenant_id).cloned()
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
    let Some(role) = snapshot
      .role_li
      .iter()
      .find(|r| r.engine == EngineKind::Pg && r.role_id == auth.role_id)
    else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("role \"{}\" does not exist", auth.role_name),
      ));
    };
    if !role.can_login {
      return Err(pg_error(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        format!("role \"{}\" is not permitted to log in", auth.role_name),
      ));
    }
    let Some(database) = snapshot
      .database_li
      .iter()
      .find(|db| db.db_id == auth.db_id)
    else {
      return Err(pg_error(
        SQLSTATE_INVALID_CATALOG_NAME,
        format!("database \"{}\" does not exist", auth.db_name),
      ));
    };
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
    self.tenant_cache.borrow_mut().remove(&tenant_id);
    self.dir.borrow_mut().clear_tenant_dbs_loaded(tenant_id);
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
  let mut visited: HashSet<RoleId> = HashSet::new();
  let mut queue = vec![role.role_id];
  visited.insert(role.role_id);
  while let Some(cur) = queue.pop() {
    for m in &snapshot.role_member_li {
      if m.engine == EngineKind::Pg && m.member_id == cur && visited.insert(m.role_id) {
        if m.role_id == database.owner_role_id
          || snapshot.role_li.iter().any(|r| {
            r.engine == EngineKind::Pg
              && r.role_id == m.role_id
              && r.allowed_db_id == Some(database.db_id)
          })
        {
          return true;
        }
        queue.push(m.role_id);
      }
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

/// Builds the `(granted role, member role)` name pairs of one tenant snapshot.
pub(crate) fn role_member_pair_li(
  snapshot: &TenantSnapshot,
) -> Vec<(LocalHipStr<'static>, LocalHipStr<'static>)> {
  let mut name_by_id: HashMap<RoleId, LocalHipStr<'static>> = HashMap::default();
  for role in snapshot
    .role_li
    .iter()
    .filter(|role| role.engine == EngineKind::Pg)
  {
    name_by_id.insert(role.role_id, role.name.clone());
  }
  snapshot
    .role_member_li
    .iter()
    .filter(|edge| edge.engine == EngineKind::Pg)
    .filter_map(|edge| {
      Some((
        name_by_id.get(&edge.role_id)?.clone(),
        name_by_id.get(&edge.member_id)?.clone(),
      ))
    })
    .collect()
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
  let Some(role) = snapshot
    .role_li
    .iter()
    .find(|role| role.engine == EngineKind::Pg && role.role_id == target_id)
  else {
    return Err(StartupRoleReject::Missing(target_name));
  };
  if login.scope != RoleScope::ClusterSuperuser {
    if role.scope == RoleScope::ClusterSuperuser {
      return Err(StartupRoleReject::NotGranted);
    }
    let pair_li = role_member_pair_li(snapshot);
    if !resolve_role_member(&pair_li, login.name.as_str(), role.name.as_str()) {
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
/// pool reconnects or retries instead of answering `28P01`.
pub fn resolve_auth_error(err: RuntimeError) -> BaseError {
  match err {
    RuntimeError::Tenant(err) => match err {
      TenantError::UnknownTenant
      | TenantError::EngineDisabled { .. }
      | TenantError::TlsRequired { .. }
      | TenantError::RoleNotAuthorized => BaseError::Auth,
      other => other.to_base(),
    },
    RuntimeError::Catalog(err) => match err {
      CatalogError::DatabaseNotFound { .. } => BaseError::Auth,
      other => other.into(),
    },
    RuntimeError::Kv(err) => err.into(),
    other => BaseError::Io(io::Error::other(other.to_string())),
  }
}

impl<B: KvClient> PgTenantAuth<B> {
  /// Builds the verifier-less lookup that makes a missing role indistinguishable
  /// from a wrong password on the wire.
  ///
  /// An existing `NOLOGIN` role keeps its precise `28000`: the tenant plane
  /// authorizes it, and only an absent role collapses into `28P01`. The
  /// placeholder identity never reaches session admission because the wire
  /// layer rejects the missing verifier first.
  async fn denied_password_lookup(
    &self,
    req: &EngineLoginReq<'_>,
    timeout: TimeoutBudget,
  ) -> Option<AuthLookup> {
    if !self
      .plane
      .resolve_login(req)
      .is_err_and(|err| matches!(err, TenantError::RoleNotAuthorized))
    {
      return None;
    }
    let resolved = req.resolve();
    let name = resolved.tenant_name?;
    let snapshot = self
      .plane
      .store()
      .load_by_name(name, timeout)
      .await
      .ok()??;
    let role_exists = snapshot.role_li.iter().any(|role| {
      role.engine == EngineKind::Pg && role.name.as_str().eq_ignore_ascii_case(resolved.role_name)
    });
    if role_exists {
      return None;
    }
    let meta = &snapshot.meta;
    Some(AuthLookup {
      identity: SessionIdentity {
        engine: EngineKind::Pg,
        tenant_id: meta.tenant_id,
        tenant_name: meta.name.clone(),
        db_id: DatabaseId::new(0),
        db_name: LocalHipStr::from(req.database_name),
        role_id: RoleId::new(0),
        role_name: LocalHipStr::from(resolved.role_name),
        scope: RoleScope::DatabaseScoped,
        is_superuser: false,
        can_replicate: false,
        require_tls: meta.require_tls,
        tenant_ceiling: meta.timeout_ceiling,
        db_ceiling: TimeoutCeiling::default(),
        role_ceiling: TimeoutCeiling::default(),
      },
      valid_until_us: None,
      credential: AuthCredential::None,
      bypass_rls: false,
      tenant_cap: meta.max_conn,
      engine_cap: 0,
      db_cap: 0,
      role_cap: None,
    })
  }
}

impl<B: KvClient> EngineAuthSpi for PgTenantAuth<B> {
  type Lookup = AuthLookup;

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
    let tenant_lookup = match self.plane.resolve_auth(&effective, timeout, abort).await {
      Ok(lookup) => lookup,
      Err(err) => {
        // A role absent from the tenant keeps the password path's generic
        // `28P01`: without a verifier the wire handshake fails exactly like a
        // wrong password, so a client cannot enumerate role names.
        if matches!(&err, BaseError::Auth)
          && let Some(denied) = self.denied_password_lookup(&effective, timeout).await
        {
          return Ok(denied);
        }
        return Err(err);
      }
    };
    let tenant_id = tenant_lookup.identity.tenant_id;
    let snapshot = self
      .engine
      .tenant_snapshot(tenant_id, timeout)
      .await
      .map_err(resolve_auth_error)?;
    let role = snapshot
      .role_li
      .iter()
      .find(|role| role.engine == EngineKind::Pg && role.role_id == tenant_lookup.identity.role_id)
      .ok_or(BaseError::Auth)?;
    let database = Self::resolve_database(role, req.database_name, tenant_id, &snapshot)?;
    {
      let mut dir = self.engine.dir.borrow_mut();
      for db in &snapshot.database_li {
        dir.insert_database_meta(tenant_id, db.clone());
      }
    }
    self
      .engine
      .ensure_db_loaded(tenant_id, database.db_id, timeout)
      .await
      .map_err(resolve_auth_error)?;
    let startup_role =
      self
        .engine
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
