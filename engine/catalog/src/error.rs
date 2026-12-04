//! Structured errors for the catalog layer.

use core::result;

use anydb_base::{
  PgDiag, RoleId, SQLSTATE_DATA_EXCEPTION, SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_DUPLICATE_OBJECT,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, TenantId, TimeoutKind,
};
use anydb_kv::KvError;
use thiserror::Error;

/// `internal_error`.
const SQLSTATE_INTERNAL_ERROR: &str = "XX000";
/// `undefined_object`.
const SQLSTATE_UNDEFINED_OBJECT: &str = "42704";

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

  /// One identifier shard ran out of its reserved space.
  #[error("identifier space of shard {shard_id} is exhausted")]
  Exhausted {
    /// Exhausted shard.
    shard_id: u16,
  },

  /// A shard identifier is outside the allocation window.
  #[error("shard identifier {shard_id} is out of range")]
  BadShard {
    /// Rejected shard.
    shard_id: u16,
  },

  /// A watermark row holds fewer bytes than expected.
  #[error("malformed identifier watermark")]
  CorruptWatermark,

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

  /// A table descriptor violates the Mode A/B physical layout.
  #[error("invalid table descriptor: {reason}")]
  InvalidTable {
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
      Self::LimitExceedsTenant { .. } | Self::ConnLimitExceedsTenant { .. } => {
        SQLSTATE_INSUFFICIENT_PRIVILEGE
      }
      Self::RoleExists { .. } => SQLSTATE_DUPLICATE_OBJECT,
      Self::RoleNotFound { .. } => SQLSTATE_UNDEFINED_OBJECT,
      Self::Kv(KvError::Timeout(kind)) => kind.sqlstate(),
      Self::Kv(KvError::Deadlock) => SQLSTATE_DEADLOCK_DETECTED,
      Self::Kv(_) => SQLSTATE_DATA_EXCEPTION,
      _ => SQLSTATE_INTERNAL_ERROR,
    }
  }

  /// PostgreSQL v3 diagnostic carrying the exact wire fields.
  pub fn to_pg_diag(&self) -> PgDiag {
    match self {
      Self::RoleExists { name, .. } => {
        PgDiag::new(self.sqlstate(), format!("role \"{name}\" already exists"))
      }
      Self::RoleNotFound { role_id, .. } => {
        PgDiag::new(self.sqlstate(), format!("role {role_id} does not exist"))
      }
      Self::Kv(error) => PgDiag::new(self.sqlstate(), error.to_string()),
      _ => PgDiag::new(self.sqlstate(), self.to_string()),
    }
  }
}
