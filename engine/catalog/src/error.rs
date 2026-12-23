//! Structured errors for the catalog layer.

use core::result;

use std::time::Instant;

use anydb_base::{
  OrgId, SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_SERIALIZATION_FAILURE, SQLSTATE_UNDEFINED_OBJECT,
  SQLSTATE_UNDEFINED_TABLE, SqlDiag, TableId, TimeoutBudget, TimeoutKind,
};
use anydb_spi_kv::KvErr;
use anydb_spi_type::DeadlineMs;
use thiserror::Error;

const SQLSTATE_DUPLICATE_DATABASE: &str = "42P04";

/// Result alias carrying [`enum@Error`].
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
  #[error("database id zero is reserved for the org row")]
  ReservedDatabaseId,

  /// A table descriptor violates the Mode A/B physical layout.
  #[error("invalid table descriptor: {reason}")]
  InvalidTable {
    /// Human-readable reason.
    reason: &'static str,
  },

  /// A coordination lease was requested with a zero or negative TTL.
  #[error("lease ttl must be positive, got {ttl_ms} ms")]
  InvalidLeaseTtl {
    /// Rejected TTL in milliseconds.
    ttl_ms: u64,
  },

  /// A database or role timeout exceeds the org ceiling.
  #[error("timeout {kind:?} of {requested_ms} ms exceeds the org limit of {org_max_ms} ms")]
  LimitExceedsOrg {
    /// Timeout being widened.
    kind: TimeoutKind,
    /// Requested ceiling, in milliseconds.
    requested_ms: u64,
    /// Org ceiling, in milliseconds.
    org_max_ms: u64,
  },

  /// A database or role connection cap exceeds the org cap.
  #[error("connection limit {requested} exceeds the org limit of {org_max}")]
  ConnLimitExceedsOrg {
    /// Requested connection cap.
    requested: u32,
    /// Org connection cap.
    org_max: u32,
  },

  /// A database name is already taken inside the same org namespace.
  #[error("database \"{name}\" already exists in org {org_id}")]
  DatabaseExists {
    /// Org owning the namespace.
    org_id: OrgId,
    /// Requested database name.
    name: String,
  },

  /// A table or object targets a database row that does not exist.
  #[error("database {db_id} does not exist in org {org_id}")]
  DatabaseNotFound {
    /// Org owning the namespace.
    org_id: OrgId,
    /// Requested database identifier.
    db_id: anydb_base::DatabaseId,
  },

  /// A table or object targets a schema row that does not exist.
  #[error("schema {schema_id} does not exist in database {db_id} of org {org_id}")]
  SchemaNotFound {
    /// Org owning the namespace.
    org_id: OrgId,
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

  /// A per-database schema version exists while the cluster-global epoch row is missing.
  #[error(
    "cluster schema epoch row is missing while database {db_id} of org {org_id} already has schema version {db_version}"
  )]
  MissingSchemaEpoch {
    /// Org owning the existing database version row.
    org_id: OrgId,
    /// Database owning the existing version row.
    db_id: anydb_base::DatabaseId,
    /// Existing per-database schema version.
    db_version: u64,
  },

  /// A database's 32-bit write transaction-id space cannot serve another batch without wrapping.
  #[error(
    "write transaction id space exhausted for org {org_id} database {db_id} at epoch {epoch}, next xid {next_xid}"
  )]
  TxIdExhausted {
    /// Org owning the exhausted watermark.
    org_id: u64,
    /// Database owning the exhausted watermark.
    db_id: u64,
    /// Durable allocation epoch observed on the watermark.
    epoch: u64,
    /// Next unallocated transaction identifier.
    next_xid: u64,
  },

  /// A write transaction-id allocator was configured with a zero batch size.
  #[error("write transaction id batch size must be positive, got {batch_size}")]
  InvalidTxIdBatch {
    /// Rejected batch size.
    batch_size: u64,
  },

  /// The storage layer failed.
  #[error(transparent)]
  Kv(#[from] KvErr),

  /// The shared wire codec rejected a value.
  #[error(transparent)]
  Wire(#[from] anydb_base::Error),
}

/// Checks `budget` and returns its logical deadline.
pub(crate) fn budget_deadline(budget: TimeoutBudget) -> Result<Option<DeadlineMs>> {
  let now = Instant::now();
  budget.check(now)?;
  let Some(deadline) = budget.effective_deadline() else {
    return Ok(None);
  };
  let rem = deadline.saturating_duration_since(now);
  let base_ms = hio_exec::try_now_ms().unwrap_or(0);
  let delta_ms = u64::try_from(rem.as_nanos().saturating_add(999_999) / 1_000_000)
    .unwrap_or(u64::MAX)
    .max(1);
  Ok(Some(DeadlineMs::new(base_ms.saturating_add(delta_ms))))
}

/// Wraps one expired deadline kind as a catalog error.
#[inline]
pub(crate) fn timeout_err(kind: TimeoutKind) -> Error {
  Error::Wire(anydb_base::Error::Timeout(kind))
}

impl Error {
  /// PostgreSQL SQLSTATE of this failure.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::LimitExceedsOrg { .. }
      | Self::ConnLimitExceedsOrg { .. }
      | Self::ReservedDatabaseId => SQLSTATE_INSUFFICIENT_PRIVILEGE,
      Self::ReservedOid { .. }
      | Self::InvalidTable { .. }
      | Self::InvalidLeaseTtl { .. }
      | Self::InvalidTxIdBatch { .. } => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::DatabaseNotFound { .. } | Self::SchemaNotFound { .. } => SQLSTATE_UNDEFINED_OBJECT,
      Self::DatabaseExists { .. } => SQLSTATE_DUPLICATE_DATABASE,
      Self::FenceTableMissing(_) => SQLSTATE_UNDEFINED_TABLE,
      Self::SchemaFence { .. } | Self::SchemaLeaseExpired { .. } => SQLSTATE_SERIALIZATION_FAILURE,
      Self::Kv(err) => err.sqlstate(),
      Self::Wire(anydb_base::Error::Timeout(kind)) => kind.sqlstate(),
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
      Self::Kv(error) => matches!(error, anydb_spi_kv::KvErr::LockTimeout)
        .then_some(TimeoutKind::Lock),
      Self::Wire(anydb_base::Error::Timeout(kind)) => Some(*kind),
      _ => None,
    }
  }

  /// Protocol-neutral diagnostic carrying the exact wire fields.
  pub fn to_diag(&self) -> SqlDiag {
    SqlDiag::new(self.sqlstate(), self.to_string())
  }
}

impl From<Error> for anydb_base::Error {
  fn from(error: Error) -> Self {
    match error {
      Error::Kv(error) => anydb_base::kv_err_to_base(error),
      Error::Wire(error) => error,
      Error::Capacity { .. } => Self::LimitExceeded("catalog cache capacity"),
      Error::CorruptKey => Self::Codec("catalog key"),
      Error::CorruptValue => Self::Codec("catalog value"),
      Error::ReservedOid { .. } => Self::InvalidParameter("system oid is reserved"),
      Error::ReservedDatabaseId => Self::InvalidParameter("database id zero is reserved"),
      Error::InvalidTable { reason } => Self::InvalidParameter(reason),
      Error::InvalidLeaseTtl { .. } => Self::InvalidParameter("lease ttl must be positive"),
      Error::LimitExceedsOrg { .. } => Self::Catalog("timeout exceeds org limit"),
      Error::ConnLimitExceedsOrg { .. } => {
        Self::LimitExceeded("connection limit exceeds org limit")
      }
      Error::DatabaseNotFound { .. } => Self::UndefinedTable("database"),
      Error::DatabaseExists { .. } => Self::Catalog("database already exists"),
      Error::SchemaNotFound { .. } => Self::Catalog("schema not found"),
      Error::SchemaFence { .. } | Error::SchemaLeaseExpired { .. } => Self::Conflict,
      Error::FenceTableMissing(_) => Self::UndefinedTable("table"),
      Error::MissingSchemaEpoch { .. } => Self::Catalog("cluster schema epoch row is missing"),
      Error::TxIdExhausted { .. } => Self::LimitExceeded("write transaction id space exhausted"),
      Error::InvalidTxIdBatch { .. } => Self::InvalidParameter("txid batch size must be positive"),
    }
  }
}
