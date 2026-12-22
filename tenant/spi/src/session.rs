//! Authentication sessions, protocol-neutral credentials and linear leases.

use core::{fmt, future::Future, result::Result as CoreResult};

use crate::{
  CapMask, EngineId, EngineMask, EventScope, PrincipalId, ResourceId, Result, TenantGate, TenantId,
  TriggerCtx,
};

/// Credential policy advertised by one engine adapter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialMode {
  /// Resource provisioning always issues a dedicated credential.
  Required,
  /// Resource provisioning may attach a bucket-scoped credential or reuse tenant grants.
  Optional,
  /// Engine does not own per-resource credentials.
  None,
}

/// Protocol-neutral credential payload.
///
/// Debug output never renders secret bytes so accidental logging cannot leak
/// SCRAM verifiers, SigV4 keys or password hashes.
#[derive(Clone, PartialEq, Eq)]
pub struct CredentialPayload {
  /// Protocol-specific credential kind tag.
  pub kind: u8,
  /// Raw credential bytes in the owning engine's versioned encoding.
  pub bytes: Vec<u8>,
}

impl CredentialPayload {
  /// Creates one credential payload.
  #[inline]
  pub fn new(kind: u8, bytes: Vec<u8>) -> Self {
    Self { kind, bytes }
  }
}

impl fmt::Debug for CredentialPayload {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("CredentialPayload")
      .field("kind", &self.kind)
      .field("byte_len", &self.bytes.len())
      .finish()
  }
}

/// Per-tenant feature gate snapshot cached on the local core.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthSession {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Authenticated principal.
  pub principal_id: PrincipalId,
  /// Engine serving this session.
  pub engine_id: EngineId,
  /// Principal capability mask.
  pub cap_mask: CapMask,
  /// Causal trigger context.
  pub trigger_ctx: TriggerCtx,
  /// Whether the principal is a built-in system identity.
  pub is_system: bool,
}

/// Login request passed to [`TenantAuthSpi::authenticate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthReq<'a> {
  /// Engine receiving the login.
  pub engine_id: EngineId,
  /// Optional explicit tenant hint.
  pub tenant_hint: Option<TenantId>,
  /// Optional route slug used for global entry lookup.
  pub route_slug: Option<&'a str>,
  /// Principal name.
  pub principal_name: &'a str,
  /// Protocol credential kind tag.
  pub credential_kind: u8,
  /// Raw protocol credential bytes.
  pub credential: &'a [u8],
  /// Whether the transport is TLS protected.
  pub is_tls: bool,
  /// Optional TLS SNI host.
  pub sni_host: Option<&'a str>,
}

/// Linear connection lease token.
#[derive(Debug, PartialEq, Eq)]
#[must_use = "release the lease with TenantAuthSpi::release_lease"]
pub struct ConnLease {
  tenant_id: TenantId,
  principal_id: PrincipalId,
  engine_id: EngineId,
  lease_id: u64,
}

impl ConnLease {
  /// Creates one linear lease token.
  #[inline]
  pub const fn new(
    tenant_id: TenantId,
    principal_id: PrincipalId,
    engine_id: EngineId,
    lease_id: u64,
  ) -> Self {
    Self {
      tenant_id,
      principal_id,
      engine_id,
      lease_id,
    }
  }

  /// Borrows the tenant id.
  #[inline]
  pub const fn tenant_id(&self) -> TenantId {
    self.tenant_id
  }

  /// Borrows the principal id.
  #[inline]
  pub const fn principal_id(&self) -> PrincipalId {
    self.principal_id
  }

  /// Borrows the engine id.
  #[inline]
  pub const fn engine_id(&self) -> EngineId {
    self.engine_id
  }

  /// Returns the lease sequence number.
  #[inline]
  pub const fn lease_id(&self) -> u64 {
    self.lease_id
  }
}

/// Per-core `!Send` tenant authentication and authorization contract.
pub trait TenantAuthSpi {
  /// Backend error type.
  type Err;

  /// Synchronous gate fast path with zero IO.
  fn check_gate(&self, tenant_id: TenantId) -> TenantGate;

  /// Authenticates one protocol credential against a principal.
  fn authenticate(
    &self,
    req: &AuthReq<'_>,
  ) -> impl Future<Output = CoreResult<Option<AuthSession>, Self::Err>>;

  /// Checks whether `session` may perform `cap` on `resource_id`.
  fn authorize(
    &self,
    session: &AuthSession,
    resource_id: ResourceId,
    cap: CapMask,
  ) -> impl Future<Output = CoreResult<bool, Self::Err>>;

  /// Acquires a connection lease for an authenticated session.
  fn acquire_lease(
    &self,
    session: &AuthSession,
  ) -> impl Future<Output = CoreResult<ConnLease, Self::Err>>;

  /// Releases a previously acquired linear lease.
  fn release_lease(
    &self,
    lease: ConnLease,
  ) -> impl Future<Output = CoreResult<(), Self::Err>>;
}

/// Convenience helper for engines checking an event scope.
#[inline]
pub const fn scope_allows(scope: EventScope, origin: TenantId, owner: TenantId) -> bool {
  match scope {
    EventScope::SelfOnly => origin.get() == owner.get(),
    EventScope::Subtree => true,
  }
}

/// Convenience helper returning an engine mask with one engine bit.
#[inline]
pub const fn one_engine_mask(engine: EngineId) -> Result<EngineMask> {
  match EngineMask::one(engine) {
    Some(mask) => Ok(mask),
    None => Err(crate::Error::InvalidId("engine")),
  }
}
