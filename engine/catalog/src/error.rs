//! Structured errors for the catalog layer.

use core::result;

use anydb_base::{
  RoleId, SQLSTATE_DUPLICATE_OBJECT, SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_SERIALIZATION_FAILURE, SQLSTATE_UNDEFINED_OBJECT,
  SQLSTATE_UNDEFINED_TABLE, SqlDiag, TableId, TenantId, TimeoutKind,
};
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

  /// A coordination lease was requested with a zero or negative TTL.
  #[error("lease ttl must be positive, got {ttl_ms} ms")]
  InvalidLeaseTtl {
    /// Rejected TTL in milliseconds.
    ttl_ms: u64,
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

  /// A table or object targets a database row that does not exist.
  #[error("database {db_id} does not exist in tenant {tenant_id}")]
  DatabaseNotFound {
    /// Tenant owning the namespace.
    tenant_id: TenantId,
    /// Requested database identifier.
    db_id: anydb_base::DatabaseId,
  },

  /// A table or object targets a schema row that does not exist.
  #[error("schema {schema_id} does not exist in database {db_id} of tenant {tenant_id}")]
  SchemaNotFound {
    /// Tenant owning the namespace.
    tenant_id: TenantId,
    /// Database owning the schema.
    db_id: anydb_base::DatabaseId,
    /// Requested schema identifier.
    schema_id: anydb_base::SchemaId,
  },

  /// A planned descriptor version no longer matches the committed catalog.
  #[error("schema fence for table {table_id}: expected version {expected}, found {actual}")]
  SchemaFence {
    /// Fenced table.
    table_id: TableId,
    /// Version the statement was planned against.
    expected: u64,
    /// Current committed version.
    actual: u64,
  },

  /// The local node lease backing the zero-RPC schema validator expired.
  #[error("schema validator lease for node {node_id} expired")]
  SchemaLeaseExpired {
    /// Node whose lease expired.
    node_id: u64,
  },

  /// The fenced descriptor no longer exists.
  #[error("fenced table {0} no longer exists")]
  FenceTableMissing(TableId),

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
      Self::InvalidRole { .. }
      | Self::ReservedOid { .. }
      | Self::InvalidTable { .. }
      | Self::InvalidLeaseTtl { .. } => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::RoleExists { .. } => SQLSTATE_DUPLICATE_OBJECT,
      Self::RoleNotFound { .. } | Self::DatabaseNotFound { .. } | Self::SchemaNotFound { .. } => {
        SQLSTATE_UNDEFINED_OBJECT
      }
      Self::FenceTableMissing(_) => SQLSTATE_UNDEFINED_TABLE,
      Self::SchemaFence { .. } | Self::SchemaLeaseExpired { .. } => SQLSTATE_SERIALIZATION_FAILURE,
      Self::Kv(err) => err.sqlstate(),
      _ => SQLSTATE_INTERNAL_ERROR,
    }
  }

  /// Whether retrying the whole transaction may succeed.
  pub fn is_retryable(&self) -> bool {
    match self {
      Self::SchemaFence { .. } => true,
      Self::Kv(error) => error.is_retryable(),
      _ => false,
    }
  }

  /// Timeout kind carried by the wrapped storage failure, if any.
  pub fn timeout_kind(&self) -> Option<TimeoutKind> {
    match self {
      Self::Kv(error) => error.timeout_kind(),
      _ => None,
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
      _ => SqlDiag::new(self.sqlstate(), self.to_string()),
    }
  }
}

impl From<Error> for anydb_base::Error {
  fn from(error: Error) -> Self {
    match error {
      Error::Kv(error) => error.into(),
      Error::Capacity { .. } => Self::LimitExceeded("catalog cache capacity"),
      Error::CorruptKey => Self::Codec("catalog key"),
      Error::CorruptValue => Self::Codec("catalog value"),
      Error::ReservedOid { .. } => Self::InvalidParameter("system oid is reserved"),
      Error::ReservedDatabaseId => Self::InvalidParameter("database id zero is reserved"),
      Error::InvalidTable { reason } | Error::InvalidRole { reason } => {
        Self::InvalidParameter(reason)
      }
      Error::InvalidLeaseTtl { .. } => Self::InvalidParameter("lease ttl must be positive"),
      Error::LimitExceedsTenant { .. } => Self::Catalog("timeout exceeds tenant limit"),
      Error::ConnLimitExceedsTenant { .. } => {
        Self::LimitExceeded("connection limit exceeds tenant limit")
      }
      Error::RoleExists { .. } => Self::Catalog("role already exists"),
      Error::RoleNotFound { .. } => Self::Catalog("role not found"),
      Error::DatabaseNotFound { .. } => Self::UndefinedTable("database"),
      Error::SchemaNotFound { .. } => Self::Catalog("schema not found"),
      Error::SchemaFence { .. } | Error::SchemaLeaseExpired { .. } => Self::Conflict,
      Error::FenceTableMissing(_) => Self::UndefinedTable("table"),
    }
  }
}
