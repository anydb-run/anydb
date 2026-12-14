//! Structured errors for the tenant control plane.

use core::{convert::Infallible, result};
use std::time::Instant;

use anydb_base::{
  EngineKind, Error as BaseError, GuardedError, RoleId, TenantId, TimeoutBudget, TimeoutKind,
};
use thiserror::Error;

/// Result alias carrying [`Error`].
pub type Result<T> = result::Result<T, Error>;

/// Failure raised by tenant metadata, caching, leases or authentication.
#[derive(Debug, Error)]
pub enum Error {
  /// A shared core primitive failed.
  #[error(transparent)]
  Base(#[from] BaseError),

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

  /// A routing name is already owned by a different tenant.
  #[error("tenant name \"{name}\" is already owned by tenant {owner_id}")]
  TenantNameTaken {
    /// Requested routing name.
    name: String,
    /// Tenant currently owning the routing-name index.
    owner_id: TenantId,
  },

  /// A role name is already taken inside the same tenant namespace.
  #[error("role \"{name}\" already exists in tenant {tenant_id}")]
  RoleExists {
    /// Tenant owning the namespace.
    tenant_id: TenantId,
    /// Requested role name.
    name: String,
  },

  /// An update targets a role row that does not exist.
  #[error("role {role_id} does not exist in tenant {tenant_id}")]
  RoleNotFound {
    /// Tenant owning the namespace.
    tenant_id: TenantId,
    /// Requested role identifier.
    role_id: RoleId,
  },

  /// A role descriptor violates its connection or timeout policy.
  #[error("invalid role descriptor: {reason}")]
  InvalidRole {
    /// Human-readable reason.
    reason: &'static str,
  },

  /// A role timeout exceeds the tenant ceiling.
  #[error("timeout {kind:?} of {requested_ms} ms exceeds the tenant limit of {tenant_max_ms} ms")]
  LimitExceedsTenant {
    /// Timeout being widened.
    kind: TimeoutKind,
    /// Requested ceiling, in milliseconds.
    requested_ms: u64,
    /// Tenant ceiling, in milliseconds.
    tenant_max_ms: u64,
  },

  /// A role connection cap exceeds the tenant cap.
  #[error("connection limit {requested} exceeds the tenant limit of {tenant_max}")]
  ConnLimitExceedsTenant {
    /// Requested connection cap.
    requested: u32,
    /// Tenant connection cap.
    tenant_max: u32,
  },

  /// A Valkey login named a non-numeric database index.
  #[error("invalid numeric database index")]
  InvalidDatabaseId,

  /// The tenant, engine, database or role connection cap is exhausted.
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

  /// The durable lease row is owned by another process incarnation.
  #[error("connection lease owner mismatch")]
  LeaseLost,

  /// A lease was requested without a positive time-to-live.
  #[error("connection lease ttl must be positive")]
  InvalidLeaseTtl,

  /// The packed worker identity overflows the `NodeId` range.
  #[error("worker node id out of range")]
  InvalidWorkerId,

  /// A bounded statement, transaction or lock deadline expired.
  #[error("{0}")]
  Timeout(TimeoutKind),

  /// The caller aborted the operation cooperatively.
  #[error("operation canceled")]
  Canceled,

  /// A conditional update lost every retry to a concurrent writer.
  #[error("conditional update conflict after {attempt} attempts")]
  Conflict {
    /// Number of attempts that lost the optimistic CAS.
    attempt: u32,
  },

  /// The shared TiKV transaction kernel failed.
  #[error(transparent)]
  Kv(#[from] anydb_kv::KvError),
}

impl Error {
  /// ISO SQLSTATE code exposed by the server layer.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::ConnLimitExceeded { .. } => "53300",
      Self::UnknownTenant
      | Self::EngineDisabled { .. }
      | Self::TlsRequired { .. }
      | Self::RoleNotAuthorized => "28000",
      Self::RoleExists { .. } | Self::TenantNameTaken { .. } => "42710",
      Self::RoleNotFound { .. } => "42704",
      Self::LimitExceedsTenant { .. } | Self::ConnLimitExceedsTenant { .. } => "42501",
      Self::InvalidRole { .. } => "22023",
      Self::Timeout(kind) => kind.sqlstate(),
      Self::Canceled => "57014",
      Self::Conflict { .. } => "40001",
      // A local cache miss and a lost lease are protocol-state failures, not
      // serialization failures: both map onto `BaseError::Protocol`.
      Self::TenantNotResident | Self::LeaseUnderflow | Self::LeaseLost => "08P01",
      Self::Kv(err) => err.sqlstate(),
      Self::Base(err) => err.sqlstate(),
      Self::Capacity { .. } => "54000",
      Self::CorruptValue | Self::CorruptKey => "22000",
      Self::InvalidDatabaseId | Self::InvalidLeaseTtl | Self::InvalidWorkerId => "22023",
    }
  }

  /// Whether replaying the same operation may make progress.
  ///
  /// Only a conditional-update conflict and a retryable storage failure are
  /// replayable. A local cache miss is handled by the async reload seam, not by
  /// replaying the caller, so it is not retryable for an outside protocol.
  pub fn is_retryable(&self) -> bool {
    match self {
      Self::Conflict { .. } => true,
      Self::Kv(err) => err.is_retryable(),
      Self::Timeout(_)
      | Self::Canceled
      | Self::Base(_)
      | Self::Capacity { .. }
      | Self::CorruptValue
      | Self::CorruptKey
      | Self::UnknownTenant
      | Self::TenantNotResident
      | Self::EngineDisabled { .. }
      | Self::TlsRequired { .. }
      | Self::RoleNotAuthorized
      | Self::InvalidDatabaseId
      | Self::ConnLimitExceeded { .. }
      | Self::LeaseUnderflow
      | Self::LeaseLost
      | Self::InvalidLeaseTtl
      | Self::InvalidWorkerId
      | Self::TenantNameTaken { .. }
      | Self::RoleExists { .. }
      | Self::RoleNotFound { .. }
      | Self::InvalidRole { .. }
      | Self::LimitExceedsTenant { .. }
      | Self::ConnLimitExceedsTenant { .. } => false,
    }
  }

  /// Timeout kind carried by this failure, if any.
  pub fn timeout_kind(&self) -> Option<TimeoutKind> {
    match self {
      Self::Timeout(kind) => Some(*kind),
      Self::Kv(err) => err.timeout_kind(),
      _ => None,
    }
  }

  /// Maps this failure onto the protocol-neutral [`BaseError`].
  ///
  /// Authentication failures intentionally collapse to [`BaseError::Auth`] so
  /// a wire protocol cannot distinguish an unknown tenant, a disabled engine
  /// and a bad role name. A local cache miss stays a protocol error so the
  /// async authentication seam can reload from `<prefix>_sys` instead of
  /// rejecting the client.
  pub fn to_base(self) -> BaseError {
    match self {
      Self::Capacity { .. } => BaseError::LimitExceeded("tenant cache capacity"),
      Self::CorruptValue | Self::CorruptKey => BaseError::Codec("malformed tenant metadata"),
      Self::TenantNotResident => BaseError::Protocol("tenant snapshot is not resident"),
      Self::InvalidDatabaseId => BaseError::Protocol("invalid numeric database index"),
      Self::InvalidLeaseTtl => BaseError::InvalidParameter("connection lease ttl"),
      Self::InvalidWorkerId => BaseError::InvalidParameter("worker node id"),
      Self::UnknownTenant
      | Self::EngineDisabled { .. }
      | Self::TlsRequired { .. }
      | Self::RoleNotAuthorized => BaseError::Auth,
      Self::TenantNameTaken { .. } => BaseError::Catalog("tenant name already owned"),
      Self::RoleExists { .. } => BaseError::Catalog("role already exists"),
      Self::RoleNotFound { .. } => BaseError::Catalog("role not found"),
      Self::InvalidRole { .. } => BaseError::InvalidParameter("invalid role descriptor"),
      Self::LimitExceedsTenant { .. } => BaseError::Catalog("timeout exceeds tenant limit"),
      Self::ConnLimitExceedsTenant { .. } => {
        BaseError::LimitExceeded("connection limit exceeds tenant limit")
      }
      Self::ConnLimitExceeded { .. } => BaseError::LimitExceeded("tenant connection limit"),
      Self::LeaseUnderflow | Self::LeaseLost => BaseError::Protocol("connection lease lost"),
      Self::Timeout(kind) => BaseError::Timeout(kind),
      Self::Canceled => BaseError::Canceled,
      Self::Conflict { .. } => BaseError::Conflict,
      Self::Kv(err) => BaseError::from(err),
      Self::Base(err) => err,
    }
  }
}

impl From<GuardedError<Error>> for Error {
  #[inline]
  fn from(error: GuardedError<Error>) -> Self {
    match error {
      GuardedError::Aborted => Self::Canceled,
      GuardedError::Expired(kind) => Self::Timeout(kind),
      GuardedError::Inner(inner) => inner,
    }
  }
}

impl From<GuardedError<Infallible>> for Error {
  #[inline]
  fn from(error: GuardedError<Infallible>) -> Self {
    match error {
      GuardedError::Aborted => Self::Canceled,
      GuardedError::Expired(kind) => Self::Timeout(kind),
      GuardedError::Inner(never) => match never {},
    }
  }
}

impl From<Error> for BaseError {
  #[inline]
  fn from(error: Error) -> Self {
    error.to_base()
  }
}

/// Fails fast when the caller statement budget already expired.
///
/// The TiKV store, login plane and lease renewer share this mapping so every
/// path reports the same [`Error::Timeout`] kind instead of a generic base error.
pub(crate) fn check_budget(budget: &TimeoutBudget) -> Result<()> {
  budget.check(Instant::now()).map_err(|error| match error {
    BaseError::Timeout(kind) => Error::Timeout(kind),
    other => Error::Base(other),
  })
}
