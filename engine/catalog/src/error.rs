//! Structured errors for the catalog layer.

use core::result;

use anydb_base::{
  RoleId, SQLSTATE_DATA_EXCEPTION, SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_DUPLICATE_OBJECT,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_IO_ERROR, SQLSTATE_SERIALIZATION_FAILURE, SQLSTATE_UNDEFINED_OBJECT, SqlDiag, TenantId,
  TimeoutKind,
};
use anydb_kv::KvError;
use thiserror::Error;

/// Result alias carrying [`Error`].
pub type Result<T> = result::Result<T, Error>;

/// Failure raised by catalog metadata, allocation or caching.
#[derive(Debug, Error)]
pub enum Error {
  /// A cache capacity is zero or does not fit the `u32` slot index.
  #[error("cache capacity must be in 1..=4294967294, got {cap}")]
  Capacity {
    /// Requested capacity.
    cap: usize,
  },

  /// A catalog key does not match the expected layout.
  #[error("malformed catalog key")]
  CorruptKey,

  /// A catalog value does not match the expected layout.
  #[error("malformed catalog value")]
  CorruptValue,

  /// A reserved system OID was requested for a user object.
  #[error("system OID {oid} is reserved for builtin objects")]
  ReservedOid {
    /// Rejected OID.
    oid: u32,
  },

  /// The reserved database id zero was requested.
  #[error("database id zero is reserved for the tenant row")]
  ReservedDatabaseId,

  /// A table descriptor violates the Mode A/B physical layout.
  #[error("invalid table descriptor: {reason}")]
  InvalidTable {
    /// Human-readable reason.
    reason: &'static str,
  },

  /// A role descriptor violates its connection or timeout policy.
  #[error("invalid role descriptor: {reason}")]
  InvalidRole {
    /// Human-readable reason.
    reason: &'static str,
  },

  /// A database or role timeout exceeds the tenant ceiling.
  #[error("timeout {kind:?} of {requested_ms} ms exceeds the tenant limit of {tenant_max_ms} ms")]
  LimitExceedsTenant {
    /// Timeout being widened.
    kind: TimeoutKind,
    /// Requested ceiling, in milliseconds.
    requested_ms: u64,
    /// Tenant ceiling, in milliseconds.
    tenant_max_ms: u64,
  },

  /// A database or role connection cap exceeds the tenant cap.
  #[error("connection limit {requested} exceeds the tenant limit of {tenant_max}")]
  ConnLimitExceedsTenant {
    /// Requested connection cap.
    requested: u32,
    /// Tenant connection cap.
    tenant_max: u32,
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

  /// The storage layer failed.
  #[error(transparent)]
  Kv(#[from] anydb_kv::KvError),
}

impl Error {
  /// PostgreSQL SQLSTATE of this failure.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::LimitExceedsTenant { .. }
      | Self::ConnLimitExceedsTenant { .. }
      | Self::ReservedDatabaseId => SQLSTATE_INSUFFICIENT_PRIVILEGE,
      Self::InvalidRole { .. } | Self::ReservedOid { .. } | Self::InvalidTable { .. } => {
        SQLSTATE_INVALID_PARAMETER_VALUE
      }
      Self::RoleExists { .. } => SQLSTATE_DUPLICATE_OBJECT,
      Self::RoleNotFound { .. } => SQLSTATE_UNDEFINED_OBJECT,
      Self::Kv(KvError::Conflict | KvError::KeyLocked(_)) => SQLSTATE_SERIALIZATION_FAILURE,
      Self::Kv(KvError::Deadlock) => SQLSTATE_DEADLOCK_DETECTED,
      Self::Kv(KvError::Timeout(kind)) => kind.sqlstate(),
      Self::Kv(KvError::Base(inner)) => inner.sqlstate(),
      Self::Kv(KvError::Flow(inner)) => match inner.timeout_kind() {
        Some(kind) => kind.sqlstate(),
        None => SQLSTATE_IO_ERROR,
      },
      Self::Kv(KvError::Grpc(_)) => SQLSTATE_IO_ERROR,
      Self::Kv(_) => SQLSTATE_DATA_EXCEPTION,
      _ => SQLSTATE_INTERNAL_ERROR,
    }
  }

  /// Protocol-neutral diagnostic carrying the exact wire fields.
  pub fn to_diag(&self) -> SqlDiag {
    match self {
      Self::RoleExists { name, .. } => {
        SqlDiag::new(self.sqlstate(), format!("role \"{name}\" already exists"))
      }
      Self::RoleNotFound { role_id, .. } => {
        SqlDiag::new(self.sqlstate(), format!("role {role_id} does not exist"))
      }
      Self::Kv(error) => SqlDiag::new(self.sqlstate(), error.to_string()),
      _ => SqlDiag::new(self.sqlstate(), self.to_string()),
    }
  }
}
