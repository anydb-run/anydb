//! Structured errors for the DDL executor.

use core::result;

use anydb_autoid::AutoIdErr;
use anydb_base::{
  SQLSTATE_CARDINALITY_VIOLATION, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INSUFFICIENT_PRIVILEGE,
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_OBJECT_DEFINITION, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_LOCK_NOT_AVAILABLE, SQLSTATE_OBJECT_NOT_IN_PREREQ, SQLSTATE_SERIALIZATION_FAILURE,
  SQLSTATE_UNDEFINED_TABLE, SQLSTATE_UNIQUE_VIOLATION, SQLSTATE_WRONG_OBJECT_TYPE, SqlDiag,
  TimeoutKind,
};
use anydb_catalog::Error as CatalogError;
use anydb_kv::KvError;
use anydb_store::Error as StoreError;
use hipstr::HipStr;
use thiserror::Error;

/// Result alias carrying [`Error`].
pub type Result<T> = result::Result<T, Error>;

/// Failure raised while planning or running DDL.
#[derive(Debug, Error)]
pub enum Error {
  /// The storage transaction layer failed.
  #[error(transparent)]
  Store(#[from] StoreError),

  /// A raw TiKV operation failed.
  #[error(transparent)]
  Kv(#[from] KvError),

  /// Shared CDC safe-point registration failed.
  #[error(transparent)]
  Cdc(#[from] anydb_cdc::Error),

  /// The full-text posting engine failed.
  #[error(transparent)]
  Fts(#[from] anydb_fts::Error),

  /// Catalog metadata is malformed or missing.
  #[error(transparent)]
  Catalog(#[from] CatalogError),

  /// Global identifier allocation failed.
  #[error(transparent)]
  AutoId(#[from] AutoIdErr),

  /// A shared core primitive rejected the request.
  #[error(transparent)]
  Base(#[from] anydb_base::Error),

  /// Secondary-index maintenance failed.
  #[error(transparent)]
  Index(#[from] anydb_index::Error),

  /// The requested table descriptor does not exist.
  #[error("undefined table {0}")]
  TableNotFound(u64),

  /// A unique index backfill found duplicate key values.
  #[error("duplicate key value violates unique constraint on index {0}")]
  UniqueViolation(u64),

  /// Flashback requires an administrator that the caller is not.
  #[error("insufficient privilege: administrator authorization required")]
  InsufficientPrivilege,

  /// The table descriptor cannot be used by this operation.
  #[error("invalid table: {0}")]
  InvalidTable(&'static str),

  /// The requested index family needs a host capability this executor lacks.
  #[error("unsupported index build: {0}")]
  Unsupported(&'static str),

  /// The DDL job value does not match its declared layout.
  #[error("malformed DDL job: {0}")]
  InvalidJob(&'static str),

  /// A shard count is zero or above the supported maximum.
  #[error("DDL shard count is out of range")]
  BadShardCount,

  /// The GC queue refuses a range that escapes the keyspace or system tables.
  #[error("unsafe GC range rejected: {0}")]
  UnsafeRange(&'static str),

  /// Flashback is not allowed for this table or timestamp.
  #[error("flashback rejected: {0}")]
  FlashbackRejected(&'static str),

  /// The durable DDL or GC lease is no longer held by this owner.
  #[error("distributed lease lost by owner")]
  LeaseLost,

  /// The cluster did not converge on the published schema version.
  #[error("schema version barrier timed out: need {need}, observed {observed}")]
  SchemaNotConverged {
    /// Version every live node must have applied.
    need: u64,
    /// Oldest version reported by a live node.
    observed: u64,
  },

  /// A caller validated a stale table version against the schema fence.
  #[error("schema fence rejected table {table_id}: expected version {expected}, found {actual}")]
  SchemaFence {
    /// Logical table identifier.
    table_id: u64,
    /// Version the statement was planned against.
    expected: u64,
    /// Version currently published in the catalog.
    actual: u64,
  },

  /// The host violated its transaction or scan contract.
  #[error("materialized-view host contract violation: {0}")]
  Host(&'static str),

  /// The host reported a dynamic failure the DDL layer cannot classify.
  #[error("materialized-view host failure: {0}")]
  HostMsg(String),

  /// A materialized view cannot be refreshed before it is populated.
  #[error("cannot refresh materialized view \"{0}\" concurrently")]
  MatViewNotPopulated(HipStr<'static>),

  /// A concurrent refresh found no non-partial simple-column unique index.
  #[error("cannot refresh materialized view \"{0}\" concurrently: no suitable unique index")]
  NoSuitableUniqueIndex(HipStr<'static>),

  /// A concurrent refresh lost the per-view epoch fence.
  #[error("materialized view {view_id} refresh epoch changed from {expected}")]
  RefreshEpochChanged {
    /// Materialized view identifier.
    view_id: u64,
    /// Epoch the refresh was computed against.
    expected: u64,
  },

  /// A snapshot repeats a unique key, so it cannot be applied as a diff.
  #[error("new data for materialized view contains duplicate rows")]
  DuplicateSnapshotKey,

  /// A refresh target is malformed.
  #[error("invalid materialized view: {0}")]
  InvalidMatView(&'static str),

  /// An acquisition used the unowned sentinel as its writer identity.
  #[error("incremental view lease owner must not be zero")]
  IvmLeaseInvalidOwner,

  /// An acquisition or renewal requested a zero lease duration.
  #[error("incremental view lease ttl must be positive")]
  IvmLeaseInvalidTtl,

  /// Another writer holds the incremental-maintenance lease.
  #[error("incremental view {view_id} is owned by another writer")]
  IvmLeaseHeld {
    /// Materialized view identifier.
    view_id: u64,
  },

  /// The lease moved to a newer epoch while this writer was applying a batch.
  #[error("incremental view {view_id} lease was fenced at epoch {epoch}")]
  IvmLeaseFenced {
    /// Materialized view identifier.
    view_id: u64,
    /// Epoch this writer expected to own.
    epoch: u64,
  },

  /// A delta batch tried to publish an older base-table timestamp.
  #[error("incremental view {view_id} applied_ts would regress from {current} to {applied_ts}")]
  IvmAppliedRegress {
    /// Materialized view identifier.
    view_id: u64,
    /// Timestamp already applied to the view.
    current: u64,
    /// Timestamp the caller asked to publish.
    applied_ts: u64,
  },

  /// A deadline expired while planning or running DDL.
  #[error("{0}")]
  Timeout(TimeoutKind),
}

impl Error {
  /// PostgreSQL SQLSTATE exposed by the server layer.
  pub fn sqlstate(&self) -> &'static str {
    match self {
      Self::Store(err) => err.sqlstate(),
      Self::Kv(err) => err.sqlstate(),
      Self::Cdc(err) => err.sqlstate(),
      Self::Fts(_) => SQLSTATE_INTERNAL_ERROR,
      Self::Catalog(err) => err.sqlstate(),
      Self::AutoId(err) => err.sqlstate(),
      Self::Base(err) => err.sqlstate(),
      Self::Index(err) => err.sqlstate(),
      Self::Timeout(kind) => kind.sqlstate(),
      Self::TableNotFound(_) => SQLSTATE_UNDEFINED_TABLE,
      Self::UniqueViolation(_) => SQLSTATE_UNIQUE_VIOLATION,
      Self::InsufficientPrivilege => SQLSTATE_INSUFFICIENT_PRIVILEGE,
      Self::InvalidTable(_) | Self::BadShardCount => SQLSTATE_INVALID_OBJECT_DEFINITION,
      Self::InvalidJob(_) => SQLSTATE_INTERNAL_ERROR,
      Self::Unsupported(_) | Self::UnsafeRange(_) | Self::FlashbackRejected(_) => {
        SQLSTATE_FEATURE_NOT_SUPPORTED
      }
      Self::LeaseLost => SQLSTATE_LOCK_NOT_AVAILABLE,
      Self::SchemaNotConverged { .. } | Self::SchemaFence { .. } => SQLSTATE_SERIALIZATION_FAILURE,
      Self::Host(_) | Self::HostMsg(_) => SQLSTATE_INTERNAL_ERROR,
      Self::MatViewNotPopulated(_) | Self::NoSuitableUniqueIndex(_) => {
        SQLSTATE_OBJECT_NOT_IN_PREREQ
      }
      Self::RefreshEpochChanged { .. } => SQLSTATE_SERIALIZATION_FAILURE,
      Self::DuplicateSnapshotKey => SQLSTATE_CARDINALITY_VIOLATION,
      Self::InvalidMatView(_) => SQLSTATE_WRONG_OBJECT_TYPE,
      Self::IvmLeaseInvalidOwner | Self::IvmLeaseInvalidTtl | Self::IvmAppliedRegress { .. } => {
        SQLSTATE_INVALID_PARAMETER_VALUE
      }
      Self::IvmLeaseHeld { .. } | Self::IvmLeaseFenced { .. } => SQLSTATE_LOCK_NOT_AVAILABLE,
    }
  }

  /// Protocol-neutral diagnostic carrying the exact wire fields.
  pub fn to_diag(&self) -> SqlDiag {
    match self {
      Self::Store(error) => error.to_diag(),
      Self::Catalog(error) => error.to_diag(),
      Self::Index(error) => error.to_diag(),
      Self::AutoId(error) => SqlDiag::new(error.sqlstate(), error.to_string()),
      _ => SqlDiag::new(self.sqlstate(), self.to_string()),
    }
  }
}
