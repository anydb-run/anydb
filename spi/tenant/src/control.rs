//! Multi-protocol login routing, control-plane lease renewal, and teardown traits.

use core::{future::Future, net::IpAddr, time::Duration};

use anydb_spi_type::{DatabaseId, DeadlineMs, EngineId, PrincipalId, ResourceId, TenantId};
use hio_sync::AbortToken;

use crate::{AuthSession, CapMask, ConnLease, TenantGate, TenantResult};

/// Login parameters extracted before engine-specific authentication runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EngineLoginReq<'a> {
  /// Protocol engine handling this connection.
  pub engine_id: EngineId,
  /// Wire principal name, possibly carrying `@<tenant>`.
  pub principal_name: &'a str,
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

/// Bare principal name paired with the tenant name resolved for one login attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedLogin<'a> {
  /// Principal name stripped of any `@<tenant>` suffix.
  pub principal_name: &'a str,
  /// Resolved tenant name, if any.
  pub tenant_name: Option<&'a str>,
}

impl<'a> EngineLoginReq<'a> {
  /// Extracts `<tenant>` from `<tenant>.<domain>` when TLS SNI is present and not an IP literal.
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

  /// Splits `<principal>@<tenant>` using the rightmost `@`.
  #[inline]
  #[must_use]
  fn compound(&self) -> Option<(&'a str, &'a str)> {
    let (principal, tenant) = self.principal_name.rsplit_once('@')?;
    (!principal.is_empty() && !tenant.is_empty()).then_some((principal, tenant))
  }

  /// Resolves principal and tenant using fixed precedence:
  /// TLS SNI > explicit tenant hint > `<principal>@<tenant>` > deployment default.
  #[must_use]
  pub fn resolve(&self) -> ResolvedLogin<'a> {
    let compound = self.compound();
    let principal_name = compound.map_or(self.principal_name, |(principal, _)| principal);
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
      principal_name,
      tenant_name,
    }
  }
}

#[inline]
fn nonempty(val: Option<&str>) -> Option<&str> {
  val.filter(|s| !s.is_empty())
}

/// Immutable authenticated session identity shared across protocol engines.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionIdentity {
  /// Engine serving this session.
  pub engine_id: EngineId,
  /// Resolved tenant identifier.
  pub tenant_id: TenantId,
  /// Resolved tenant display name.
  pub tenant_name: Box<str>,
  /// Resolved database identifier inside `engine_id`.
  pub db_id: DatabaseId,
  /// Resolved database name.
  pub db_name: Box<str>,
  /// Authenticated principal identifier.
  pub principal_id: PrincipalId,
  /// Bare authenticated principal name.
  pub principal_name: Box<str>,
  /// Cluster superuser privilege flag.
  pub is_superuser: bool,
  /// Built-in system identity flag.
  pub is_system: bool,
  /// Logical replication privilege flag.
  pub can_replicate: bool,
  /// Whether the tenant requires TLS for all logins.
  pub require_tls: bool,
  /// Effective timeout ceiling in milliseconds (`u64::MAX` means unset).
  pub timeout_ceiling_ms: u64,
}

/// Connection lease acquisition request decoupled from engine-specific lookup records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnLeaseReq {
  /// Protocol engine requesting the connection slot.
  pub engine_id: EngineId,
  /// Target tenant identifier.
  pub tenant_id: TenantId,
  /// Authenticated principal identifier.
  pub principal_id: PrincipalId,
}

impl ConnLeaseReq {
  /// Creates a connection lease request from an authenticated session identity.
  #[inline]
  #[must_use]
  pub const fn from_identity(identity: &SessionIdentity) -> Self {
    Self {
      engine_id: identity.engine_id,
      tenant_id: identity.tenant_id,
      principal_id: identity.principal_id,
    }
  }
}

/// Protocol-agnostic authentication lookup, authorization, and connection-slot accounting boundary.
pub trait EngineAuthSpi {
  /// Engine-specific lookup payload containing tenant, database, principal metadata, and verifier.
  type Lookup;

  /// Synchronous O(1) gate fast path with zero IO.
  fn check_gate(&self, tenant_id: TenantId) -> TenantGate;

  /// Resolves metadata and credential verifier for a login attempt.
  fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> impl Future<Output = TenantResult<Self::Lookup>>;

  /// Checks whether `session` may perform `cap` on `resource_id`.
  fn authorize(
    &self,
    session: &AuthSession,
    resource_id: ResourceId,
    cap: CapMask,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> impl Future<Output = TenantResult<bool>>;

  /// Reserves one connection slot using the caps resolved in [`Self::Lookup`].
  fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> impl Future<Output = TenantResult<ConnLease>>;

  /// Releases a previously acquired [`ConnLease`].
  fn release_conn_lease(&self, lease: ConnLease) -> impl Future<Output = TenantResult<()>>;
}

/// Periodic durable connection-lease renewal contract of one control plane.
pub trait LeaseRenewSpi {
  /// Number of quota scopes currently holding at least one connection.
  fn lease_cnt(&self) -> usize;

  /// Number of scopes currently waiting for a disconnect-grace release.
  fn pending_grace_cnt(&self) -> usize {
    0
  }

  /// Remaining duration until the earliest pending disconnect-grace slice expires.
  fn next_grace_delay(&self) -> Option<Duration> {
    None
  }

  /// Whether this control plane emits enqueue notifications via [`Self::wait_grace_enqueued`].
  fn has_grace_notify(&self) -> bool {
    false
  }

  /// Waits until a disconnected lease slice enters the disconnect-grace queue.
  fn wait_grace_enqueued(&self) -> impl Future<Output = ()> {
    async {}
  }

  /// Current lease clock timestamp in milliseconds, if the plane overrides wall-clock time.
  fn lease_now_ms(&self) -> Option<u64> {
    None
  }

  /// Renews or re-fences every active durable lease slice.
  fn renew_li(
    &self,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> impl Future<Output = TenantResult<usize>>;

  /// Releases every idle slice whose disconnect grace has elapsed.
  fn flush_grace(
    &self,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> impl Future<Output = TenantResult<usize>>;
}

/// Borrows the lease plane of one engine authentication adapter.
pub trait LeasePlaneHost {
  /// Lease plane owned by this adapter.
  type Plane: LeaseRenewSpi;

  /// Borrows the shared lease plane.
  fn lease_plane(&self) -> &Self::Plane;
}

/// Engine-side two-phase cleanup of one permanently retired tenant.
pub trait TenantDestroySpi {
  /// Freezes the engine namespace of `tenant_id` and returns its reclaim token.
  fn prepare_tenant_destroy(
    &self,
    tenant_id: TenantId,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = TenantResult<u64>>;

  /// Reclaims the exact engine state named by `reclaim_token`.
  fn finish_tenant_destroy(
    &self,
    tenant_id: TenantId,
    reclaim_token: u64,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = TenantResult<()>>;
}
