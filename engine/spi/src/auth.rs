//! Multi-protocol login routing, tenant identity and linear connection leases.

use core::{future::Future, net::IpAddr};

use anydb_base::{DatabaseId, EngineKind, Error, RoleId, RoleScope, TenantId, TimeoutCeiling};
use hipstr::LocalHipStr;

/// Source of the tenant identifier selected for an authentication attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LoginRoute {
  /// Derived from the leftmost label of TLS SNI `<tenant>.domain`.
  Sni,
  /// Derived from an explicit startup hint (`options -c tenant=...` or connect attribute).
  TenantHint,
  /// Derived from the `<role>@<tenant>` username compound syntax.
  Compound,
  /// Derived from deployment default tenant configuration.
  Default,
  /// No tenant could be resolved.
  #[default]
  Unresolved,
}

/// Login parameters extracted before engine-specific authentication runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EngineLoginReq<'a> {
  /// Protocol engine handling this connection.
  pub engine: EngineKind,
  /// Wire role or ACL user name, possibly carrying `@<tenant>`.
  pub role_name: &'a str,
  /// Target logical database identifier or name.
  pub database_name: &'a str,
  /// Optional explicit tenant parameter supplied during handshake.
  pub tenant_hint: Option<&'a str>,
  /// TLS SNI host name when encrypted with SNI extension.
  pub sni_host: Option<&'a str>,
  /// Whether the socket transport is protected by TLS.
  pub is_tls: bool,
  /// Optional deployment default tenant fallback.
  pub default_tenant: Option<&'a str>,
}

/// Bare user name paired with the resolved tenant name and precedence source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedLogin<'a> {
  /// Username stripped of any `@<tenant>` suffix.
  pub role_name: &'a str,
  /// Resolved tenant name, if any.
  pub tenant_name: Option<&'a str>,
  /// Route that won precedence.
  pub route: LoginRoute,
}

impl<'a> EngineLoginReq<'a> {
  /// Extracts `<tenant>` from `<tenant>.<domain>` when TLS SNI is present and not an IP literal.
  #[inline]
  #[must_use]
  pub fn sni_tenant(&self) -> Option<&'a str> {
    if !self.is_tls {
      return None;
    }
    let host = self.sni_host?;
    if host.parse::<IpAddr>().is_ok() {
      return None;
    }
    let (tenant, domain) = host.split_once('.')?;
    (!tenant.is_empty() && !domain.is_empty()).then_some(tenant)
  }

  /// Splits `<role>@<tenant>` using the rightmost `@`.
  #[inline]
  #[must_use]
  pub fn compound(&self) -> Option<(&'a str, &'a str)> {
    let (role, tenant) = self.role_name.rsplit_once('@')?;
    (!role.is_empty() && !tenant.is_empty()).then_some((role, tenant))
  }

  /// Resolves role and tenant using fixed precedence:
  /// TLS SNI > explicit tenant hint > `<role>@<tenant>` > deployment default.
  #[must_use]
  pub fn resolve(&self) -> ResolvedLogin<'a> {
    let compound = self.compound();
    let role_name = compound.map_or(self.role_name, |(role, _)| role);
    let (tenant_name, route) = if let Some(tenant) = self.sni_tenant() {
      (Some(tenant), LoginRoute::Sni)
    } else if let Some(tenant) = nonempty(self.tenant_hint) {
      (Some(tenant), LoginRoute::TenantHint)
    } else if let Some((_, tenant)) = compound {
      (Some(tenant), LoginRoute::Compound)
    } else if let Some(tenant) = nonempty(self.default_tenant) {
      (Some(tenant), LoginRoute::Default)
    } else {
      (None, LoginRoute::Unresolved)
    };
    ResolvedLogin {
      role_name,
      tenant_name,
      route,
    }
  }
}

#[inline]
fn nonempty(val: Option<&str>) -> Option<&str> {
  val.filter(|s| !s.is_empty())
}

/// Immutable authenticated session identity and policy ceilings shared by all engines.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionIdentity {
  /// Engine serving this session.
  pub engine: EngineKind,
  /// Resolved tenant id.
  pub tenant_id: TenantId,
  /// Resolved tenant display name.
  pub tenant_name: LocalHipStr<'static>,
  /// Resolved database id inside `engine`.
  pub db_id: DatabaseId,
  /// Resolved database name.
  pub db_name: LocalHipStr<'static>,
  /// Authenticated role or ACL user id.
  pub role_id: RoleId,
  /// Bare authenticated user name.
  pub role_name: LocalHipStr<'static>,
  /// Role privilege tier.
  pub scope: RoleScope,
  /// Cluster superuser privilege flag.
  pub is_superuser: bool,
  /// Row-level security bypass flag.
  pub bypass_rls: bool,
  /// Logical replication privilege flag.
  pub can_replicate: bool,
  /// Whether the tenant requires TLS for all logins.
  pub require_tls: bool,
  /// Tenant timeout ceiling.
  pub tenant_ceiling: TimeoutCeiling,
  /// Database timeout ceiling.
  pub db_ceiling: TimeoutCeiling,
  /// Role timeout ceiling.
  pub role_ceiling: TimeoutCeiling,
  /// Effective connection limit resolved across tenant, database and role.
  ///
  /// `None` is unlimited and `Some(0)` forbids every connection.
  pub effective_conn_limit: Option<u32>,
}

/// Linear connection-slot token issued by [`EngineAuthSpi::acquire_conn_lease`].
///
/// Neither `Copy` nor `Clone` so each acquired slot is released exactly once.
#[derive(Debug, PartialEq, Eq)]
#[must_use = "release the slot with `EngineAuthSpi::release_conn_lease`"]
pub struct ConnLease {
  engine: EngineKind,
  tenant_id: TenantId,
  db_id: DatabaseId,
  role_id: RoleId,
}

impl ConnLease {
  /// Constructs a linear connection lease token.
  #[inline]
  pub const fn new(
    engine: EngineKind,
    tenant_id: TenantId,
    db_id: DatabaseId,
    role_id: RoleId,
  ) -> Self {
    Self {
      engine,
      tenant_id,
      db_id,
      role_id,
    }
  }

  /// Engine owning this slot.
  #[inline]
  #[must_use]
  pub const fn engine(&self) -> EngineKind {
    self.engine
  }

  /// Tenant whose slot counter was incremented.
  #[inline]
  #[must_use]
  pub const fn tenant_id(&self) -> TenantId {
    self.tenant_id
  }

  /// Database whose slot counter was incremented.
  #[inline]
  #[must_use]
  pub const fn db_id(&self) -> DatabaseId {
    self.db_id
  }

  /// Role whose slot counter was incremented.
  #[inline]
  #[must_use]
  pub const fn role_id(&self) -> RoleId {
    self.role_id
  }
}

/// Protocol-agnostic authentication lookup and connection-slot accounting boundary.
pub trait EngineAuthSpi {
  /// Engine-specific lookup payload containing tenant/db/role metadata and credentials.
  type Lookup;

  /// Resolves tenant, database, role metadata and credential verifier for a login attempt.
  fn resolve_auth(
    &mut self,
    req: &EngineLoginReq<'_>,
  ) -> impl Future<Output = Result<Self::Lookup, Error>>;

  /// Reserves one connection slot across tenant, database and role caps.
  fn acquire_conn_lease(
    &mut self,
    engine: EngineKind,
    tenant_id: TenantId,
    db_id: DatabaseId,
    role_id: RoleId,
  ) -> impl Future<Output = Result<ConnLease, Error>>;

  /// Releases a previously acquired [`ConnLease`].
  fn release_conn_lease(&mut self, lease: ConnLease);
}
