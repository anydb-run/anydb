//! Authentication sessions, protocol-neutral credentials and linear leases.

use core::fmt;

use anydb_spi_type::{EngineId, PrincipalId, TenantId};

use crate::{CapMask, TriggerCtx};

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

/// Linear connection lease token.
#[derive(Debug, PartialEq, Eq)]
#[must_use = "release the lease with EngineAuthSpi::release_conn_lease"]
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
