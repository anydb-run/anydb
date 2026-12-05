//! Structured errors for the tenant control plane.

use core::result;

use anydb_base::{EngineKind, Error as BaseError, TenantId};
use thiserror::Error;

/// Result alias carrying [`Error`].
pub type Result<T> = result::Result<T, Error>;

/// Failure raised by tenant metadata, caching or authentication.
#[derive(Debug, Error)]
pub enum Error {
  /// A cache capacity is zero or cannot hold the requested entry count.
  #[error("tenant cache capacity {cap} is invalid")]
  Capacity {
    /// Requested capacity.
    cap: usize,
  },

  /// A tenant row holds fewer bytes than the codec expects.
  #[error("malformed tenant value")]
  CorruptValue,

  /// A tenant key does not match the reserved table layout.
  #[error("malformed tenant key")]
  CorruptKey,

  /// No tenant owns the requested routing name.
  #[error("unknown tenant")]
  UnknownTenant,

  /// The tenant snapshot is not resident in this core and must be reloaded
  /// from `<prefix>_sys`. This is a local-cache miss, not an authentication
  /// failure.
  #[error("tenant snapshot is not resident in this core")]
  TenantNotResident,

  /// The protocol engine is disabled or not allocated for the tenant.
  #[error("engine {engine} is disabled for tenant {tenant_id}")]
  EngineDisabled {
    /// Disabled engine.
    engine: EngineKind,
    /// Tenant whose policy disabled it.
    tenant_id: TenantId,
  },

  /// The tenant requires TLS and the login did not negotiate it.
  #[error("tenant {tenant_id} requires TLS")]
  TlsRequired {
    /// Tenant enforcing the requirement.
    tenant_id: TenantId,
  },

  /// The role is absent or not allowed to log in.
  #[error("role is not authorized to log in")]
  RoleNotAuthorized,

  /// A Valkey login named a non-numeric database index.
  #[error("invalid numeric database index")]
  InvalidDatabaseId,

  /// The tenant, engine or role connection cap is exhausted.
  #[error("connection limit exceeded for tenant {tenant_id}")]
  ConnLimitExceeded {
    /// Tenant whose cap was reached.
    tenant_id: TenantId,
    /// Effective connection cap.
    cap: u32,
    /// Slots already handed out.
    used: u32,
  },

  /// A release arrived without a matching acquisition.
  #[error("connection lease counter underflow")]
  LeaseUnderflow,
}

impl Error {
  /// Maps this failure onto the protocol-neutral [`BaseError`].
  ///
  /// Authentication failures intentionally collapse to [`BaseError::Auth`] so
  /// a wire protocol cannot distinguish an unknown tenant, a disabled engine
  /// and a bad role name. A local cache miss stays a protocol error so the
  /// async authentication seam can reload from `<prefix>_sys` instead of
  /// rejecting the client.
  pub fn to_base(&self) -> BaseError {
    match self {
      Self::Capacity { .. } => BaseError::LimitExceeded("tenant cache capacity"),
      Self::CorruptValue | Self::CorruptKey => BaseError::Codec("malformed tenant metadata"),
      Self::TenantNotResident => BaseError::Protocol("tenant snapshot is not resident"),
      Self::InvalidDatabaseId => BaseError::Protocol("invalid numeric database index"),
      Self::UnknownTenant
      | Self::EngineDisabled { .. }
      | Self::TlsRequired { .. }
      | Self::RoleNotAuthorized => BaseError::Auth,
      Self::ConnLimitExceeded { .. } => BaseError::LimitExceeded("tenant connection limit"),
      Self::LeaseUnderflow => BaseError::Protocol("connection lease counter underflow"),
    }
  }
}

impl From<Error> for BaseError {
  #[inline]
  fn from(error: Error) -> Self {
    error.to_base()
  }
}
