//! Login routing and connection-slot admission.

use core::future::Future;

use anydb_base::{
  DatabaseId, EngineKind, RoleId, RoleScope, TenantId, TimeoutCeiling, resolve_conn_limit,
};
use anydb_catalog::{DatabaseMeta, RoleMeta, TenantMeta};
use anydb_engine_spi::{EngineLoginReq, LoginRoute as EngineLoginRoute};
use anydb_pg_err::{PgDiag, SQLSTATE_TOO_MANY_CONNECTIONS};
use hipstr::LocalHipStr;

use crate::PgResult;

/// Physical table that stores tenant-scoped PostgreSQL roles.
pub const SYS_META_ROLE: i64 = anydb_catalog::SYS_META_ROLE;

/// Source of the tenant name selected for a login.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LoginRoute {
  /// Tenant from the TLS SNI name `<tenant>.domain`.
  Sni,
  /// Tenant from the `tenant` startup parameter or an `options -c` setting.
  TenantHint,
  /// Tenant from the compound role name `<role>@<tenant>`.
  Compound,
  /// Tenant from the configured default.
  Default,
  /// No tenant could be derived.
  #[default]
  Unresolved,
}

/// Login parameters extracted from `StartupMessage` and the TLS handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoginReq<'a> {
  /// Login role name, possibly in compound `<role>@<tenant>` form.
  pub role_name: &'a str,
  /// Requested database name; empty selects the role's default database.
  pub database_name: &'a str,
  /// Tenant from the startup `tenant` parameter, `options -c tenant=...` or
  /// `anydb.tenant=...`.
  pub tenant_hint: Option<&'a str>,
  /// TLS SNI host name, when the connection negotiated TLS.
  pub sni_host: Option<&'a str>,
  /// Whether the connection is protected by TLS.
  pub is_tls: bool,
  /// Optional default tenant used by single-tenant and embedded deployments.
  pub default_tenant: Option<&'a str>,
}

/// Role and tenant selected for one login attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedLogin<'a> {
  /// Bare role name without the `@tenant` suffix.
  pub role_name: &'a str,
  /// Selected tenant name, if any.
  pub tenant_name: Option<&'a str>,
  /// Precedence path that selected the tenant.
  pub route: LoginRoute,
}

impl From<EngineLoginRoute> for LoginRoute {
  #[inline]
  fn from(route: EngineLoginRoute) -> Self {
    match route {
      EngineLoginRoute::Sni => Self::Sni,
      EngineLoginRoute::TenantHint => Self::TenantHint,
      EngineLoginRoute::Compound => Self::Compound,
      EngineLoginRoute::Default => Self::Default,
      EngineLoginRoute::Unresolved => Self::Unresolved,
    }
  }
}

impl<'a> LoginReq<'a> {
  /// Views this PG startup login request as a shared [`EngineLoginReq`].
  #[inline]
  #[must_use]
  pub const fn as_engine_req(&self) -> EngineLoginReq<'a> {
    EngineLoginReq {
      engine: EngineKind::Pg,
      role_name: self.role_name,
      database_name: self.database_name,
      tenant_hint: self.tenant_hint,
      sni_host: self.sni_host,
      is_tls: self.is_tls,
      default_tenant: self.default_tenant,
    }
  }

  /// Returns the tenant label of a TLS SNI `<tenant>.domain` name.
  #[inline]
  pub fn sni_tenant(&self) -> Option<&'a str> {
    self.as_engine_req().sni_tenant()
  }

  /// Splits a compound `<role>@<tenant>` role name.
  #[inline]
  pub fn compound(&self) -> Option<(&'a str, &'a str)> {
    self.as_engine_req().compound()
  }

  /// Resolves the role and tenant using the documented precedence.
  ///
  /// TLS SNI wins over an explicit tenant hint, which wins over a compound
  /// role name, which wins over the optional default tenant.
  #[must_use]
  pub fn resolve(&self) -> ResolvedLogin<'a> {
    let resolved = self.as_engine_req().resolve();
    ResolvedLogin {
      role_name: resolved.role_name,
      tenant_name: resolved.tenant_name,
      route: resolved.route.into(),
    }
  }
}

/// Resolved tenant, database and role metadata for one login.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthLookup {
  /// Tenant owning the login.
  pub tenant: TenantMeta,
  /// Database selected for the session.
  pub database: DatabaseMeta,
  /// Role being authenticated.
  pub role: RoleMeta,
  /// Whether the tenant requires TLS for every session.
  pub require_tls: bool,
  /// Effective connection cap after the tenant, database and role layers.
  ///
  /// `None` is unlimited and `Some(0)` forbids every connection.
  pub effective_conn_limit: Option<u32>,
}

impl AuthLookup {
  /// Assembles a lookup and resolves the three policy layers.
  #[must_use]
  pub fn new(tenant: TenantMeta, database: DatabaseMeta, role: RoleMeta) -> Self {
    let effective_conn_limit =
      resolve_conn_limit(tenant.max_conn, database.max_conn, role.conn_limit);
    let require_tls = tenant.require_tls;
    Self {
      tenant,
      database,
      role,
      require_tls,
      effective_conn_limit,
    }
  }

  /// SCRAM-SHA-256 verifier bytes, or `None` when password login is disabled.
  #[inline]
  pub fn scram_verifier(&self) -> Option<&[u8]> {
    self.role.scram_verifier.as_deref()
  }
}

/// Immutable authentication facts carried by one session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionAuth {
  /// Tenant identifier.
  pub tenant_id: TenantId,
  /// Tenant name.
  pub tenant_name: LocalHipStr<'static>,
  /// Database identifier.
  pub db_id: DatabaseId,
  /// Database name.
  pub db_name: LocalHipStr<'static>,
  /// Role identifier.
  pub role_id: RoleId,
  /// Role name.
  pub role_name: LocalHipStr<'static>,
  /// Administrative breadth of the role.
  pub scope: RoleScope,
  /// Whether the role is a cluster superuser.
  pub is_superuser: bool,
  /// Whether the role bypasses row-level security.
  pub bypass_rls: bool,
  /// Whether the role may start logical replication.
  pub can_replicate: bool,
  /// Whether the tenant requires TLS for this session.
  pub require_tls: bool,
  /// Tenant timeout ceiling.
  pub tenant_ceiling: TimeoutCeiling,
  /// Database timeout ceiling.
  pub db_ceiling: TimeoutCeiling,
  /// Role timeout ceiling.
  pub role_ceiling: TimeoutCeiling,
}

impl SessionAuth {
  /// Copies the immutable facts of a successful lookup.
  #[must_use]
  pub fn new(auth: &AuthLookup) -> Self {
    Self {
      tenant_id: auth.tenant.tenant_id,
      tenant_name: auth.tenant.name.clone(),
      db_id: auth.database.db_id,
      db_name: auth.database.name.clone(),
      role_id: auth.role.role_id,
      role_name: auth.role.name.clone(),
      scope: auth.role.scope,
      is_superuser: auth.role.scope == RoleScope::ClusterSuperuser,
      bypass_rls: auth.role.bypass_rls,
      can_replicate: auth.role.can_replicate,
      require_tls: auth.require_tls,
      tenant_ceiling: auth.tenant.timeout_ceiling,
      db_ceiling: auth.database.timeout_ceiling,
      role_ceiling: auth.role.timeout_ceiling,
    }
  }
}

/// Token released through [`AuthLookupSpi::release_conn_slot`].
///
/// The guard is neither `Copy` nor `Clone`, so one acquisition can be released
/// exactly once; a duplicated token would drive the per-layer counters below
/// zero.
#[derive(Debug, PartialEq, Eq)]
#[must_use = "release the slot with `AuthLookupSpi::release_conn_slot`"]
pub struct ConnSlotGuard {
  tenant_id: TenantId,
  db_id: DatabaseId,
  role_id: RoleId,
}

impl ConnSlotGuard {
  /// Builds the token returned by [`AuthLookupSpi::acquire_conn_slot`].
  pub const fn new(tenant_id: TenantId, db_id: DatabaseId, role_id: RoleId) -> Self {
    Self {
      tenant_id,
      db_id,
      role_id,
    }
  }

  /// Tenant whose counter was incremented.
  #[inline]
  pub const fn tenant_id(&self) -> TenantId {
    self.tenant_id
  }

  /// Database whose counter was incremented.
  #[inline]
  pub const fn db_id(&self) -> DatabaseId {
    self.db_id
  }

  /// Role whose counter was incremented.
  #[inline]
  pub const fn role_id(&self) -> RoleId {
    self.role_id
  }
}

/// Canonical `53300` diagnostic for a rejected connection.
#[must_use]
pub fn conn_limit_exceeded() -> PgDiag {
  PgDiag::new(SQLSTATE_TOO_MANY_CONNECTIONS, "too many connections")
}

/// Resolves login metadata and enforces the connection caps.
pub trait AuthLookupSpi {
  /// Resolves the tenant, database and role selected by the login request.
  fn lookup(&mut self, req: &LoginReq<'_>) -> impl Future<Output = PgResult<AuthLookup>>;

  /// Reserves one connection slot across the tenant, database and role caps.
  ///
  /// Implementations return [`conn_limit_exceeded`] when any layer is full.
  fn acquire_conn_slot(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    role_id: RoleId,
  ) -> impl Future<Output = PgResult<ConnSlotGuard>>;

  /// Releases a slot previously reserved by [`Self::acquire_conn_slot`].
  fn release_conn_slot(&mut self, slot: ConnSlotGuard);
}
