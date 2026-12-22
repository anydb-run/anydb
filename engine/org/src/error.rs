//! Structured errors for the org control plane.

use core::{convert::Infallible, result};
use std::{io, time::Instant};

use anydb_base::{
  DatabaseId, EngineKind, Error as BaseError, GuardedError, OrgId, RoleId,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_IO_ERROR, SQLSTATE_LOCK_NOT_AVAILABLE,
  SQLSTATE_SERIALIZATION_FAILURE, SQLSTATE_UNIQUE_VIOLATION, TimeoutBudget, TimeoutKind, UserId,
};
use anydb_catalog::Error as CatalogError;
use anydb_spi_kv::KvErr;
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

  /// Invalid request or unsupported database identifier.
  #[error("invalid database reservation")]
  InvalidReservation,

  /// The same request was already used for another engine or name.
  #[error("database request parameters changed")]
  RequestConflict,

  /// The engine is still provisioning the original resource.
  #[error("database provisioning incomplete")]
  ProvisionPending,

  /// An original resource or one of its login bindings was retired.
  #[error("database or login retired")]
  Retired,

  /// An independent request already reserved this name.
  #[error("database name already reserved")]
  DatabaseExists,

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

  /// A user record does not exist in the organization.
  #[error("user {user_id} does not exist in org {org_id}")]
  UserNotFound {
    /// Org owning the user namespace.
    org_id: OrgId,
    /// Requested user identifier.
    user_id: UserId,
  },

  /// An organization-scoped user name is already taken.
  #[error("user \"{name}\" already exists in org {org_id}")]
  UserExists {
    /// Org owning the user namespace.
    org_id: OrgId,
    /// Requested user name.
    name: String,
  },

  /// A login role was already bound to a different user.
  #[error("login binding for role {role_id} in org {org_id} conflicts with an existing user")]
  BindConflict {
    /// Org owning the role.
    org_id: OrgId,
    /// Role whose explicit binding conflicts.
    role_id: RoleId,
  },

  /// A user still owns a dedicated database or bound login and cannot be removed.
  #[error("user {user_id} in org {org_id} still owns resources")]
  UserOwnsResource {
    /// Org owning the user.
    org_id: OrgId,
    /// User holding the resources.
    user_id: UserId,
  },

  /// The organization is suspended and refuses directory writes.
  #[error("organization is suspended")]
  OrgSuspended,

  /// Disabling the target user would leave the organization without an active admin.
  #[error("cannot disable the last effective administrator")]
  LastAdmin,

  /// A user descriptor violates the persisted model.
  #[error("invalid user descriptor: {reason}")]
  InvalidUser {
    /// Human-readable reason.
    reason: &'static str,
  },

  /// A database grant targets a database absent from the directory.
  #[error("database {db_id} does not exist in org {org_id}")]
  DatabaseNotFound {
    /// Org owning the database.
    org_id: OrgId,
    /// Requested database identifier.
    db_id: DatabaseId,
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

  /// The shared KV transaction kernel failed.
  #[error(transparent)]
  Kv(#[from] KvErr),

  /// Engine cleanup of a dropped organization failed.
  #[error("org destroy cleanup failed: {0}")]
  OrgDestroy(String),

  /// A previous drop of this org still has pending engine cleanup records.
  #[error("org {org_id} destruction is still pending")]
  OrgDestroyPending {
    /// Org whose cleanup has not completed.
    org_id: OrgId,
  },

  /// Engine cleanup of a retiring database failed.
  #[error("database retirement cleanup failed: {0}")]
  DbRetire(String),

  /// A database retirement still waits for the owning engine to resume.
  #[error("database {db_id} of org {org_id} on {engine} is still retiring")]
  DbRetirePending {
    /// Org owning the retiring database.
    org_id: OrgId,
    /// Engine owning the physical database.
    engine: EngineKind,
    /// Retiring database identifier.
    db_id: DatabaseId,
  },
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
      Self::DatabaseExists | Self::RoleExists { .. } | Self::OrgNameTaken { .. } => "42710",
      Self::RoleNotFound { .. } | Self::UserNotFound { .. } | Self::DatabaseNotFound { .. } => {
        "42704"
      }
      Self::UserExists { .. } => "42710",
      Self::BindConflict { .. } => "23P01",
      Self::UserOwnsResource { .. } => "2BP01",
      Self::InvalidUser { .. } => "22023",
      Self::LimitExceedsOrg { .. }
      | Self::ConnLimitExceedsOrg { .. }
      | Self::OrgSuspended
      | Self::LastAdmin => "42501",
      Self::InvalidReservation | Self::RequestConflict | Self::InvalidRole { .. } => "22023",
      Self::Timeout(kind) => kind.sqlstate(),
      Self::Canceled => "57014",
      Self::Conflict { .. } | Self::ProvisionPending => "40001",
      Self::Retired => "3D000",
      // A local cache miss and a lost lease are protocol-state failures, not
      // serialization failures: both map onto `BaseError::Protocol`.
      Self::OrgNotResident | Self::LeaseUnderflow | Self::LeaseLost => "08P01",
      Self::Kv(err) => kv_err_sqlstate(err),
      Self::Base(err) => err.sqlstate(),
      Self::Capacity { .. } => "54000",
      Self::CorruptValue | Self::CorruptKey => "22000",
      Self::InvalidDatabaseId | Self::InvalidLeaseTtl | Self::InvalidWorkerId => "22023",
      Self::OrgDestroy(_) | Self::DbRetire(_) => "XX000",
      Self::OrgDestroyPending { .. } | Self::DbRetirePending { .. } => "55006",
    }
  }

  /// Whether replaying the same operation may make progress.
  ///
  /// Only a conditional-update conflict and a retryable storage failure are
  /// replayable. A local cache miss is handled by the async reload seam, not by
  /// replaying the caller, so it is not retryable for an outside protocol.
  pub fn is_retryable(&self) -> bool {
    match self {
      Self::Conflict { .. } | Self::ProvisionPending => true,
      Self::Kv(err) => kv_err_is_retryable(err),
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
      | Self::InvalidReservation
      | Self::OrgDestroy(_)
      | Self::DbRetire(_)
      | Self::DbRetirePending { .. }
      | Self::OrgDestroyPending { .. }
      | Self::RequestConflict
      | Self::Retired
      | Self::DatabaseExists
      | Self::RoleExists { .. }
      | Self::RoleNotFound { .. }
      | Self::UserNotFound { .. }
      | Self::UserExists { .. }
      | Self::BindConflict { .. }
      | Self::UserOwnsResource { .. }
      | Self::InvalidUser { .. }
      | Self::DatabaseNotFound { .. }
      | Self::InvalidRole { .. }
      | Self::LimitExceedsOrg { .. }
      | Self::ConnLimitExceedsOrg { .. }
      | Self::OrgSuspended
      | Self::LastAdmin => false,
    }
  }

  /// Timeout kind carried by this failure, if any.
  pub fn timeout_kind(&self) -> Option<TimeoutKind> {
    match self {
      Self::Timeout(kind) => Some(*kind),
      Self::Kv(err) => kv_err_timeout_kind(err),
      Self::Base(BaseError::Timeout(kind)) => Some(*kind),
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
      Self::Retired => BaseError::Catalog("database or login retired"),
      Self::ProvisionPending => BaseError::Conflict,
      Self::DatabaseExists => BaseError::Catalog("database name already reserved"),
      Self::InvalidReservation => BaseError::InvalidParameter("invalid database reservation"),
      Self::RequestConflict => BaseError::InvalidParameter("database request parameters changed"),
      Self::RoleExists { .. } => BaseError::Catalog("role already exists"),
      Self::RoleNotFound { .. } => BaseError::Catalog("role not found"),
      Self::UserNotFound { .. } => BaseError::Catalog("user not found"),
      Self::UserExists { .. } => BaseError::Catalog("user already exists"),
      Self::BindConflict { .. } => BaseError::Conflict,
      Self::UserOwnsResource { .. } => BaseError::Conflict,
      Self::InvalidUser { .. } => BaseError::InvalidParameter("invalid user descriptor"),
      Self::DatabaseNotFound { .. } => BaseError::Catalog("database not found"),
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
      Self::OrgDestroy(_) => BaseError::Protocol("org destroy cleanup failed"),
      Self::DbRetire(_) => BaseError::Protocol("database retirement cleanup failed"),
      Self::DbRetirePending { .. } | Self::OrgDestroyPending { .. } => BaseError::Conflict,
      Self::OrgSuspended => BaseError::Catalog("organization is suspended"),
      Self::LastAdmin => BaseError::Conflict,
      Self::Kv(err) => kv_err_to_base(err),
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

impl From<CatalogError> for Error {
  #[inline]
  fn from(error: CatalogError) -> Self {
    match error {
      CatalogError::Kv(err) => Self::Kv(err),
      CatalogError::Wire(BaseError::Timeout(kind)) => Self::Timeout(kind),
      CatalogError::Wire(BaseError::Canceled) => Self::Canceled,
      CatalogError::Wire(err) => Self::Base(err),
      CatalogError::CorruptKey => Self::CorruptKey,
      CatalogError::CorruptValue => Self::CorruptValue,
      other => Self::Base(other.into()),
    }
  }
}

/// Fails fast when the caller statement budget already expired.
///
/// The KV store, login plane and lease renewer share this mapping so every
/// path reports the same [`Error::Timeout`] kind instead of a generic base error.
pub(crate) fn check_budget(budget: &TimeoutBudget) -> Result<()> {
  budget.check(Instant::now()).map_err(|error| match error {
    BaseError::Timeout(kind) => Error::Timeout(kind),
    other => Error::Base(other),
  })
}

/// Checks `budget` and returns its effective instant deadline.
pub(crate) fn budget_deadline(budget: TimeoutBudget) -> Result<Option<Instant>> {
  check_budget(&budget)?;
  Ok(budget.effective_deadline())
}

/// Maps `KvErr::LockTimeout` onto the exact expired `TimeoutKind` in `budget` when available.
#[inline]
pub(crate) fn map_kv_err(err: KvErr, budget: TimeoutBudget) -> Error {
  if matches!(err, KvErr::LockTimeout)
    && let Some(kind) = budget.expired_kind(Instant::now())
  {
    return Error::Timeout(kind);
  }
  Error::Kv(err)
}

/// ISO SQLSTATE classification for an [`anydb_spi_kv::KvErr`].
#[inline]
pub(crate) const fn kv_err_sqlstate(err: &KvErr) -> &'static str {
  match err {
    KvErr::Conflict | KvErr::KeyNotFound => SQLSTATE_SERIALIZATION_FAILURE,
    KvErr::KeyLocked => SQLSTATE_LOCK_NOT_AVAILABLE,
    KvErr::LockTimeout => TimeoutKind::Lock.sqlstate(),
    KvErr::AlreadyExists => SQLSTATE_UNIQUE_VIOLATION,
    KvErr::KeyTooLarge | KvErr::InvalidRange => SQLSTATE_INVALID_PARAMETER_VALUE,
    KvErr::StaleEpoch { .. } | KvErr::Unavailable(_) | KvErr::Internal(_) | _ => SQLSTATE_IO_ERROR,
  }
}

/// Whether an [`anydb_spi_kv::KvErr`] may succeed on transaction retry.
#[inline]
pub(crate) const fn kv_err_is_retryable(err: &KvErr) -> bool {
  matches!(
    err,
    KvErr::Conflict
      | KvErr::KeyLocked
      | KvErr::KeyNotFound
      | KvErr::StaleEpoch { .. }
      | KvErr::Unavailable(_)
  )
}

/// Timeout kind carried by an [`anydb_spi_kv::KvErr`], if any.
#[inline]
pub(crate) const fn kv_err_timeout_kind(err: &KvErr) -> Option<TimeoutKind> {
  match err {
    KvErr::LockTimeout => Some(TimeoutKind::Lock),
    _ => None,
  }
}

/// Maps an [`anydb_spi_kv::KvErr`] onto `anydb_base::Error`.
pub(crate) fn kv_err_to_base(err: KvErr) -> BaseError {
  match err {
    KvErr::Conflict | KvErr::KeyLocked | KvErr::KeyNotFound | KvErr::AlreadyExists => {
      BaseError::Conflict
    }
    KvErr::LockTimeout => BaseError::Timeout(TimeoutKind::Lock),
    KvErr::KeyTooLarge | KvErr::InvalidRange => BaseError::KeyRange("invalid kv key or range"),
    KvErr::StaleEpoch { .. } => BaseError::Io(io::Error::other("stale storage epoch")),
    KvErr::Unavailable(msg) | KvErr::Internal(msg) => {
      BaseError::Io(io::Error::other(msg.into_string()))
    }
    other => BaseError::Io(io::Error::other(other.to_string())),
  }
}
