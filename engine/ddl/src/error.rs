//! Structured errors for the DDL executor.

use core::result;
use std::time::Instant;

use anydb_autoid::AutoIdErr;
use anydb_base::{
  SQLSTATE_CARDINALITY_VIOLATION, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INSUFFICIENT_PRIVILEGE,
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_OBJECT_DEFINITION, SQLSTATE_LOCK_NOT_AVAILABLE,
  SQLSTATE_OBJECT_NOT_IN_PREREQ, SQLSTATE_SERIALIZATION_FAILURE, SQLSTATE_UNDEFINED_TABLE,
  SQLSTATE_UNIQUE_VIOLATION, SQLSTATE_WRONG_OBJECT_TYPE, SqlDiag, TimeoutBudget, TimeoutKind, Tso,
};
use anydb_catalog::{
  CatalogMutation, Error as CatalogError, commit_mutation_li, commit_txn_mutations,
};
use anydb_cdc::{hlc_to_tso, tso_to_hlc};
use anydb_fts::error::Error as FtsError;
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_type::DeadlineMs;
use anydb_store::Error as StoreError;
use hipstr::HipStr;
use hlc_clock::HlcTs;
use thiserror::Error;

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;

/// Checks `budget` and returns its effective logical deadline.
pub(crate) fn budget_deadline(budget: TimeoutBudget) -> Result<Option<DeadlineMs>> {
  budget
    .effective_deadline_ms(Instant::now())
    .map_err(|err| match err {
      anydb_base::Error::Timeout(kind) => Error::Timeout(kind),
      other => Error::from(other),
    })
}

/// Converts an [`HlcTs`] into a 64-bit `Tso` timestamp.
#[inline]
pub(crate) fn hlc_to_tso_u64(ts: HlcTs) -> Result<u64> {
  Ok(hlc_to_tso(ts).map(Tso::get)?)
}

/// Converts a 64-bit `Tso` timestamp into an [`HlcTs`].
#[inline]
pub(crate) const fn tso_to_hlc_u64(ts: u64) -> HlcTs {
  tso_to_hlc(Tso::new(ts))
}

/// Converts a catalog failure while keeping inline `Kv` and `Timeout` variants.
pub(crate) fn from_catalog_err(err: CatalogError) -> Error {
  match err {
    CatalogError::Kv(kv) => Error::Kv(kv),
    CatalogError::Wire(anydb_base::Error::Timeout(kind)) => Error::Timeout(kind),
    other => Error::from(other),
  }
}

/// Commits `mutation_li` with a fresh transaction and unwraps inline errors.
pub(crate) async fn commit_ddl_mutations<B: KvStore>(
  backend: &B,
  mutation_li: Vec<CatalogMutation>,
  budget: TimeoutBudget,
) -> Result<u64> {
  commit_mutation_li(backend, mutation_li, budget)
    .await
    .map_err(from_catalog_err)
}

/// Commits `mutation_li` inside `txn` and unwraps inline errors.
pub(crate) async fn commit_ddl_txn_mutations<B: KvStore>(
  backend: &B,
  txn: B::Txn,
  mutation_li: Vec<CatalogMutation>,
  budget: TimeoutBudget,
) -> Result<u64> {
  commit_txn_mutations(backend, txn, mutation_li, budget)
    .await
    .map_err(from_catalog_err)
}

/// Thread-safe diagnostic raised by a row backfill evaluator or coercion.
///
/// [`SqlDiag`] stores non-`Send` `LocalHipStr` fields, so row backfill errors
/// carry this owned `Send + Sync` copy across [`enum@Error`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillDiag {
  /// Five-character SQLSTATE code.
  pub sqlstate: &'static str,
  /// Primary message.
  pub message: String,
  /// Detail line.
  pub detail: Option<String>,
  /// Hint line.
  pub hint: Option<String>,
  /// One-based character position inside the statement.
  pub position: Option<u32>,
  /// Schema name.
  pub schema: Option<String>,
  /// Table name.
  pub table: Option<String>,
  /// Column name.
  pub column: Option<String>,
  /// Datatype name.
  pub datatype: Option<String>,
  /// Constraint name.
  pub constraint: Option<String>,
}

impl BackfillDiag {
  /// Copies every field of a protocol-neutral diagnostic into a `Send + Sync` carrier.
  pub fn from_diag(diag: &SqlDiag) -> Self {
    Self {
      sqlstate: diag.sqlstate,
      message: diag.message.to_string(),
      detail: diag.detail.as_ref().map(ToString::to_string),
      hint: diag.hint.as_ref().map(ToString::to_string),
      position: diag.position,
      schema: diag.schema.as_ref().map(ToString::to_string),
      table: diag.table.as_ref().map(ToString::to_string),
      column: diag.column.as_ref().map(ToString::to_string),
      datatype: diag.datatype.as_ref().map(ToString::to_string),
      constraint: diag.constraint.as_ref().map(ToString::to_string),
    }
  }

  /// Reconstructs the protocol-neutral diagnostic with every field intact.
  pub fn to_diag(&self) -> SqlDiag {
    let mut diag = SqlDiag::new(self.sqlstate, self.message.clone());
    if let Some(detail) = &self.detail {
      diag = diag.with_detail(detail.clone());
    }
    if let Some(hint) = &self.hint {
      diag = diag.with_hint(hint.clone());
    }
    if let Some(pos) = self.position {
      diag = diag.with_position(pos);
    }
    if let Some(schema) = &self.schema {
      diag = diag.with_schema(schema.as_str());
    }
    if let Some(table) = &self.table {
      diag = diag.with_table(table.as_str());
    }
    if let Some(column) = &self.column {
      diag = diag.with_column(column.as_str());
    }
    if let Some(datatype) = &self.datatype {
      diag = diag.with_datatype(datatype.as_str());
    }
    if let Some(constraint) = &self.constraint {
      diag = diag.with_constraint(constraint.as_str());
    }
    diag
  }
}

/// Failure raised while planning or running DDL.
///
/// Large foreign payloads are boxed so one `Result` stays small enough to
/// travel through the executor's hot paths. Small scalar/string variants stay
/// inline, and so do `Kv`, `AutoId` and `HostMsg` because the server and
/// storage layers match those variants directly; boxing them would break that
/// external pattern matching.
#[derive(Debug, Error)]
pub enum Error {
  /// The storage transaction layer failed.
  #[error(transparent)]
  Store(Box<StoreError>),

  /// A raw storage operation failed.
  ///
  /// Kept inline: downstream layers match this variant to map a storage
  /// failure without an extra dereference.
  #[error(transparent)]
  Kv(#[from] KvErr),

  /// Shared CDC safe-point registration failed.
  #[error(transparent)]
  Cdc(Box<anydb_cdc::Error>),

  /// The full-text posting engine failed.
  #[error(transparent)]
  Fts(Box<FtsError>),

  /// Catalog metadata is malformed or missing.
  #[error(transparent)]
  Catalog(Box<CatalogError>),

  /// Global identifier allocation failed.
  ///
  /// Kept inline: callers match this variant to report allocation failures.
  #[error(transparent)]
  AutoId(#[from] AutoIdErr),

  /// A shared core primitive rejected the request.
  #[error(transparent)]
  Base(Box<anydb_base::Error>),

  /// Secondary-index maintenance failed.
  #[error(transparent)]
  Index(Box<anydb_index::Error>),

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
  ///
  /// Kept inline: hosts match this variant to distinguish their own failure
  /// from an executor error.
  #[error("materialized-view host failure: {0}")]
  HostMsg(String),

  /// A materialized view cannot be refreshed before it is populated.
  #[error("cannot refresh materialized view \"{0}\" concurrently")]
  MatViewNotPopulated(Box<HipStr<'static>>),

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

  /// A deadline expired while planning or running DDL.
  #[error("{0}")]
  Timeout(TimeoutKind),

  /// A row backfill evaluator or coercion rejected a row with a wire diagnostic.
  #[error("{}", .0.message)]
  Backfill(Box<BackfillDiag>),
}

/// Implements `From` for payload types this crate boxes on conversion.
///
/// The inline `Kv` and `AutoId` variants keep their derive-generated `From`
/// because external layers match them directly.
macro_rules! boxed_from {
  ($($ty:ty => $variant:ident),+ $(,)?) => {
    $(
      impl From<$ty> for Error {
        #[inline]
        fn from(err: $ty) -> Self {
          Self::$variant(Box::new(err))
        }
      }
    )+
  };
}

boxed_from! {
  StoreError => Store,
  anydb_cdc::Error => Cdc,
  FtsError => Fts,
  CatalogError => Catalog,
  anydb_base::Error => Base,
  anydb_index::Error => Index,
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
      Self::Backfill(diag) => diag.sqlstate,
    }
  }

  /// Protocol-neutral diagnostic carrying the exact wire fields.
  pub fn to_diag(&self) -> SqlDiag {
    match self {
      Self::Store(error) => error.to_diag(),
      Self::Catalog(error) => error.to_diag(),
      Self::Index(error) => error.to_diag(),
      Self::AutoId(error) => SqlDiag::new(error.sqlstate(), error.to_string()),
      Self::Backfill(diag) => diag.to_diag(),
      _ => SqlDiag::new(self.sqlstate(), self.to_string()),
    }
  }
}
