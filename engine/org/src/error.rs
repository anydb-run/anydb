//! Structured errors for the org control plane.

use core::{convert::Infallible, result};
use std::time::Instant;

use anydb_base::{
  EngineKind, Error as BaseError, GuardedError, OrgId, RoleId, TimeoutBudget, TimeoutKind,
};
use thiserror::Error;

/// Result alias carrying [`Error`].
pub type Result<T> = result::Result<T, Error>;

/// Failure raised by org metadata, caching, leases or authentication.
#[derive(Debug, Error)]
pub enum Error {
  /// A shared core primitive failed.
  #[error(transparent)]
  Base(#[from] BaseError),

  /// A cache capacity is zero or cannot hold the requested entry count.
  #[error("org cache capacity {cap} is invalid")]
  Capacity {
    /// Requested capacity.
    cap: usize,
  },

  /// An org row holds fewer bytes than the codec expects.
  #[error("malformed org value")]
  CorruptValue,

  /// An org key does not match the reserved table layout.
  #[error("malformed org key")]
  CorruptKey,

  /// No org owns the requested routing name.
  #[error("unknown org")]
  UnknownOrg,

  /// The org snapshot is not resident in this core and must be reloaded
  /// from `<prefix>_sys`. This is a local-cache miss, not an authentication
  /// failure.
  #[error("org snapshot is not resident in this core")]
  OrgNotResident,

  /// The protocol engine is disabled or not allocated for the org.
  #[error("engine {engine} is disabled for org {org_id}")]
  EngineDisabled {
    /// Disabled engine.
    engine: EngineKind,
    /// Org whose policy disabled it.
    org_id: OrgId,
  },

  /// The org requires TLS and the login did not negotiate it.
  #[error("org {org_id} requires TLS")]
  TlsRequired {
    /// Org enforcing the requirement.
    org_id: OrgId,
  },

  /// The role is absent or not allowed to log in.
  #[error("role is not authorized to log in")]
  RoleNotAuthorized,

  /// A routing name is already owned by a different org.
  #[error("org name \"{name}\" is already owned by org {owner_id}")]
  OrgNameTaken {
    /// Requested routing name.
    name: String,
    /// Org currently owning the routing-name index.
    owner_id: OrgId,
  },

  /// A role name is already taken inside the same org namespace.
  #[error("role \"{name}\" already exists in org {org_id}")]
  RoleExists {
    /// Org owning the namespace.
    org_id: OrgId,
    /// Requested role name.
    name: String,
  },

  /// An update targets a role row that does not exist.
  #[error("role {role_id} does not exist in org {org_id}")]
  RoleNotFound {
    /// Org owning the namespace.
    org_id: OrgId,
    /// Requested role identifier.
    role_id: RoleId,
  },

  /// A role descriptor violates its connection or timeout policy.
  #[error("invalid role descriptor: {reason}")]
  InvalidRole {
    /// Human-readable reason.
    reason: &'static str,
  },

  /// A role timeout exceeds the org ceiling.
  #[error("timeout {kind:?} of {requested_ms} ms exceeds the org limit of {org_max_ms} ms")]
  LimitExceedsOrg {
    /// Timeout being widened.
    kind: TimeoutKind,
    /// Requested ceiling, in milliseconds.
    requested_ms: u64,
    /// Org ceiling, in milliseconds.
    org_max_ms: u64,
  },

  /// A role connection cap exceeds the org cap.
  #[error("connection limit {requested} exceeds the org limit of {org_max}")]
  ConnLimitExceedsOrg {
    /// Requested connection cap.
    requested: u32,
    /// Org connection cap.
    org_max: u32,
  },

  /// A Valkey login named a non-numeric database index.
  #[error("invalid numeric database index")]
  InvalidDatabaseId,

  /// The org, engine, database or role connection cap is exhausted.
  #[error("connection limit exceeded for org {org_id}")]
  ConnLimitExceeded {
    /// Org whose cap was reached.
    org_id: OrgId,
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
      Self::UnknownOrg
      | Self::EngineDisabled { .. }
      | Self::TlsRequired { .. }
      | Self::RoleNotAuthorized => "28000",
      Self::RoleExists { .. } | Self::OrgNameTaken { .. } => "42710",
      Self::RoleNotFound { .. } => "42704",
      Self::LimitExceedsOrg { .. } | Self::ConnLimitExceedsOrg { .. } => "42501",
      Self::InvalidRole { .. } => "22023",
      Self::Timeout(kind) => kind.sqlstate(),
      Self::Canceled => "57014",
      Self::Conflict { .. } => "40001",
      // A local cache miss and a lost lease are protocol-state failures, not
      // serialization failures: both map onto `BaseError::Protocol`.
      Self::OrgNotResident | Self::LeaseUnderflow | Self::LeaseLost => "08P01",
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
      | Self::UnknownOrg
      | Self::OrgNotResident
      | Self::EngineDisabled { .. }
      | Self::TlsRequired { .. }
      | Self::RoleNotAuthorized
      | Self::InvalidDatabaseId
      | Self::ConnLimitExceeded { .. }
      | Self::LeaseUnderflow
      | Self::LeaseLost
      | Self::InvalidLeaseTtl
      | Self::InvalidWorkerId
      | Self::OrgNameTaken { .. }
      | Self::RoleExists { .. }
      | Self::RoleNotFound { .. }
      | Self::InvalidRole { .. }
      | Self::LimitExceedsOrg { .. }
      | Self::ConnLimitExceedsOrg { .. } => false,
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
  /// a wire protocol cannot distinguish an unknown org, a disabled engine
  /// and a bad role name. A local cache miss stays a protocol error so the
  /// async authentication seam can reload from `<prefix>_sys` instead of
  /// rejecting the client.
  pub fn to_base(self) -> BaseError {
    match self {
      Self::Capacity { .. } => BaseError::LimitExceeded("org cache capacity"),
      Self::CorruptValue | Self::CorruptKey => BaseError::Codec("malformed org metadata"),
      Self::OrgNotResident => BaseError::Protocol("org snapshot is not resident"),
      Self::InvalidDatabaseId => BaseError::Protocol("invalid numeric database index"),
      Self::InvalidLeaseTtl => BaseError::InvalidParameter("connection lease ttl"),
      Self::InvalidWorkerId => BaseError::InvalidParameter("worker node id"),
      Self::UnknownOrg
      | Self::EngineDisabled { .. }
      | Self::TlsRequired { .. }
      | Self::RoleNotAuthorized => BaseError::Auth,
      Self::OrgNameTaken { .. } => BaseError::Catalog("org name already owned"),
      Self::RoleExists { .. } => BaseError::Catalog("role already exists"),
      Self::RoleNotFound { .. } => BaseError::Catalog("role not found"),
      Self::InvalidRole { .. } => BaseError::InvalidParameter("invalid role descriptor"),
      Self::LimitExceedsOrg { .. } => BaseError::Catalog("timeout exceeds org limit"),
      Self::ConnLimitExceedsOrg { .. } => {
        BaseError::LimitExceeded("connection limit exceeds org limit")
      }
      Self::ConnLimitExceeded { .. } => BaseError::LimitExceeded("org connection limit"),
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
