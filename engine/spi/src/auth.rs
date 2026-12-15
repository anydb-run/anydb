//! Multi-protocol login routing, tenant identity and linear connection leases.

use core::{future::Future, net::IpAddr};

use anydb_base::{
  DatabaseId, EngineKind, Error, RoleId, RoleScope, TenantId, TimeoutBudget, TimeoutCeiling, UserId,
};
use hio_sync::AbortToken;
use hipstr::LocalHipStr;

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

/// Bare user name paired with the tenant name resolved for one login attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedLogin<'a> {
  /// Username stripped of any `@<tenant>` suffix.
  pub role_name: &'a str,
  /// Resolved tenant name, if any.
  pub tenant_name: Option<&'a str>,
}

impl<'a> EngineLoginReq<'a> {
  /// Extracts `<tenant>` from `<tenant>.<domain>` when TLS SNI is present and not an IP literal.
  ///
  /// A trailing root dot is accepted exactly once, and bracketed IPv6 hosts,
  /// embedded ports and empty labels are rejected so a malformed SNI name can
  /// never route to a bogus tenant.
  #[inline]
  fn sni_tenant(&self) -> Option<&'a str> {
    if !self.is_tls {
      return None;
    }
    let raw = self.sni_host?;
    let host = raw.strip_suffix('.').unwrap_or(raw);
    if host.contains([':', '[', ']'])
      || host
        .bytes()
        .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
    {
      return None;
    }
    if host.parse::<IpAddr>().is_ok() {
      return None;
    }
    let (tenant, domain) = host.split_once('.')?;
    let valid = !tenant.is_empty() && domain.split('.').all(|label| !label.is_empty());
    valid.then_some(tenant)
  }

  /// Splits `<role>@<tenant>` using the rightmost `@`.
  #[inline]
  #[must_use]
  fn compound(&self) -> Option<(&'a str, &'a str)> {
    let (role, tenant) = self.role_name.rsplit_once('@')?;
    (!role.is_empty() && !tenant.is_empty()).then_some((role, tenant))
  }

  /// Resolves role and tenant using fixed precedence:
  /// TLS SNI > explicit tenant hint > `<role>@<tenant>` > deployment default.
  #[must_use]
  pub fn resolve(&self) -> ResolvedLogin<'a> {
    let compound = self.compound();
    let role_name = compound.map_or(self.role_name, |(role, _)| role);
    let tenant_name = if let Some(tenant) = self.sni_tenant() {
      Some(tenant)
    } else if let Some(tenant) = nonempty(self.tenant_hint) {
      Some(tenant)
    } else if let Some((_, tenant)) = compound {
      Some(tenant)
    } else {
      nonempty(self.default_tenant)
    };
    ResolvedLogin {
      role_name,
      tenant_name,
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
  /// Explicit cross-engine owner. Legacy and system roles have no implicit mapping.
  pub user_id: Option<UserId>,
  /// Bare authenticated user name.
  pub role_name: LocalHipStr<'static>,
  /// Role privilege tier.
  pub scope: RoleScope,
  /// Cluster superuser privilege flag.
  pub is_superuser: bool,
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
  /// Quota layers whose counter this lease incremented at acquisition.
  ///
  /// Order matches the tenant, engine, database and role scopes, so a release
  /// only decrements the layers that were finite when the lease was issued.
  counted: [bool; 4],
}

impl ConnLease {
  /// Constructs a linear connection lease token.
  ///
  /// Every layer is marked counted. Callers that know which layers were
  /// unlimited must use [`Self::with_counted_layers`] instead.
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
      counted: [true; 4],
    }
  }

  /// Constructs a lease that records the finite layers it actually counted.
  #[inline]
  pub const fn with_counted_layers(
    engine: EngineKind,
    tenant_id: TenantId,
    db_id: DatabaseId,
    role_id: RoleId,
    counted: [bool; 4],
  ) -> Self {
    Self {
      engine,
      tenant_id,
      db_id,
      role_id,
      counted,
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

  /// Layers this lease counted, in tenant, engine, database, role order.
  #[inline]
  #[must_use]
  pub const fn counted_layers(&self) -> [bool; 4] {
    self.counted
  }
}

/// Protocol-agnostic authentication lookup and connection-slot accounting boundary.
///
/// Every method takes `&self`: one per-core shared service is handed to many
/// concurrent handshake tasks, and a cache miss that awaits TiKV must not block
/// the other logins of the same core. Implementations keep mutable counters in
/// `Cell`/`RefCell` and never hold such a borrow across an await.
pub trait EngineAuthSpi {
  /// Engine-specific lookup payload containing tenant/db/role metadata and credentials.
  type Lookup;

  /// Resolves tenant, database, role metadata and credential verifier for a login attempt.
  ///
  /// `timeout` and `abort` cancel the underlying catalog or TiKV round trip; a
  /// caller whose startup deadline expires cannot leak a slot.
  fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<Self::Lookup, Error>>;

  /// Reserves one connection slot across tenant, database and role caps.
  ///
  /// The resolved caps come from [`Self::Lookup`], so an implementation
  /// performs no second catalog lookup. The durable lease lives in
  /// `SYS_CONN_LEASE` and is deleted asynchronously by
  /// [`Self::release_conn_lease`].
  fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<ConnLease, Error>>;

  /// Releases a previously acquired [`ConnLease`].
  ///
  /// The release is asynchronous and fallible because the durable
  /// `SYS_CONN_LEASE` row must be deleted on TiKV; callers that cannot report a
  /// failure must still observe it instead of silently leaking the slot.
  fn release_conn_lease(&self, lease: ConnLease) -> impl Future<Output = Result<(), Error>>;
}

impl SessionIdentity {
  /// Derives an identity with cluster-wide system privileges.
  ///
  /// Used by bootstrap and maintenance paths that must bypass row-level
  /// security without inventing an ad-hoc `bypass_rls` flag at each call site.
  #[must_use]
  pub fn as_system(mut self) -> Self {
    self.is_superuser = true;
    self.scope = RoleScope::ClusterSuperuser;
    self
  }

  /// Derives an identity that executes with definer rights.
  ///
  /// A definer is not the cluster superuser, but it acts with the owning
  /// object's privileges, so both policies bypass row-level security.
  #[must_use]
  pub fn with_definer(mut self) -> Self {
    self.scope = RoleScope::ClusterSuperuser;
    self
  }

  /// Whether row-level security must be bypassed for this identity.
  ///
  /// The decision stays inside the identity instead of a separate flag that
  /// each engine can default differently.
  #[inline]
  #[must_use]
  pub const fn bypass_rls(&self) -> bool {
    self.is_superuser || matches!(self.scope, RoleScope::ClusterSuperuser)
  }
}

/// Periodic durable connection-lease renewal of one engine authentication plane.
///
/// PostgreSQL, MariaDB and Valkey each own a per-core tenant plane with the
/// same renewal contract. This trait is the protocol-neutral seam a launcher
/// drives; an engine adapter forwards to its plane and maps the plane error
/// into the shared [`Error`].
pub trait LeaseRenewSpi {
  /// Number of quota scopes currently holding at least one connection.
  fn lease_cnt(&self) -> usize;

  /// Renews or re-fences every active durable lease slice.
  fn renew_li(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<usize, Error>>;

  /// Releases every idle slice whose disconnect grace has elapsed.
  fn flush_grace(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<usize, Error>>;
}

/// Borrows the lease plane of one engine authentication adapter.
///
/// A launcher holds one `Rc<A>` and drives [`LeaseRenewSpi`] through this
/// associated plane instead of downcasting the engine type.
pub trait TenantPlaneHost {
  /// Lease plane of this adapter.
  type Plane: LeaseRenewSpi;

  /// Borrows the shared lease plane.
  fn lease_plane(&self) -> &Self::Plane;
}
