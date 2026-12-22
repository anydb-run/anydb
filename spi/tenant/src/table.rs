//! Streaming control-plane table and transactional event emission contracts.

use core::{error::Error as CoreError, fmt, future::Future, result::Result as CoreResult};

use anydb_spi_type::{EngineId, TableId, TenantId};

use crate::{Error, EventInput, TriggerCtx};

/// Maximum rows returned by one bounded scan page.
pub const DEFAULT_SCAN_LIMIT: usize = 256;

/// Result alias for control-plane table operations.
pub type TableResult<T> = CoreResult<T, TableError>;

/// Typed table error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableError {
  /// Contract-level validation error.
  Contract(Error),
  /// Underlying KV or table backend failure.
  Backend(String),
  /// Requested table is not registered.
  TableNotFound,
  /// Cursor could not advance.
  Cursor(String),
}

impl fmt::Display for TableError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Contract(err) => fmt::Display::fmt(err, f),
      Self::Backend(reason) => write!(f, "control table backend error: {reason}"),
      Self::TableNotFound => f.write_str("control table not found"),
      Self::Cursor(reason) => write!(f, "control table cursor error: {reason}"),
    }
  }
}

impl CoreError for TableError {}

impl From<Error> for TableError {
  fn from(value: Error) -> Self {
    Self::Contract(value)
  }
}

/// Comparison operator of a column push-down predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SysPredOp {
  /// Exact byte equality.
  Eq,
  /// Byte prefix match.
  Prefix,
  /// Lexicographical greater or equal.
  Gte,
  /// Lexicographical less or equal.
  Lte,
  /// Negated exact byte equality.
  Ne,
}

/// One column predicate pushed down to the scan cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SysPredicate {
  /// Zero-based logical column ordinal.
  pub column: u16,
  /// Comparison operator.
  pub op: SysPredOp,
  /// Encoded comparison value.
  pub value: Vec<u8>,
}

/// Bounded streaming scan request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SysScanReq {
  /// Target control-plane table.
  pub table: TableId,
  /// Caller tenant used for subtree scoping.
  pub tenant_id: TenantId,
  /// Whether descendants of `tenant_id` are included.
  pub include_subtree: bool,
  /// Exclusive lower key bound.
  pub start: Option<Vec<u8>>,
  /// Optional inclusive upper key bound.
  pub end: Option<Vec<u8>>,
  /// Maximum rows returned by the scan.
  pub limit: usize,
  /// Column predicates pushed down to the backend.
  pub predicate_li: Vec<SysPredicate>,
}

impl SysScanReq {
  /// Creates a tenant-scoped scan request with the default page limit.
  #[inline]
  pub fn new(table: TableId, tenant_id: TenantId) -> Self {
    Self {
      table,
      tenant_id,
      include_subtree: false,
      start: None,
      end: None,
      limit: DEFAULT_SCAN_LIMIT,
      predicate_li: Vec::new(),
    }
  }
}

/// Encoded control-plane row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SysRow {
  /// Encoded primary key bytes.
  pub key: Vec<u8>,
  /// Versioned value bytes.
  pub value: Vec<u8>,
}

/// Constant-memory row cursor.
pub trait SysRowCursor {
  /// Returns the next row, or `None` after exhaustion.
  fn next(&mut self) -> impl Future<Output = TableResult<Option<SysRow>>>;
}

/// One staged mutation of a control-plane row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SysMutation {
  /// Inserts or replaces one row.
  Put {
    /// Primary key bytes.
    key: Vec<u8>,
    /// Versioned value bytes.
    value: Vec<u8>,
  },
  /// Deletes one row.
  Delete {
    /// Primary key bytes.
    key: Vec<u8>,
  },
}

/// Atomic control-plane mutation batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SysMutateReq {
  /// Target control-plane table.
  pub table: TableId,
  /// Tenant shard owning the mutation.
  pub tenant_id: TenantId,
  /// Ordered mutation list applied in one transaction.
  pub mutation_li: Vec<SysMutation>,
}

/// Mutation receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SysMutateRes {
  /// Number of mutations applied.
  pub applied: usize,
  /// Commit timestamp assigned by the backend.
  pub commit_ts: u64,
}

/// Per-core streaming control-plane table contract.
pub trait SysTableSpi {
  /// Cursor type returned by [`Self::scan_stream`].
  type Cursor: SysRowCursor;

  /// Starts a bounded streaming scan.
  fn scan_stream(&self, req: SysScanReq) -> impl Future<Output = TableResult<Self::Cursor>>;

  /// Applies an atomic control-plane mutation batch.
  fn mutate(&self, req: SysMutateReq) -> impl Future<Output = TableResult<SysMutateRes>>;
}

/// Synchronous transaction-local row sink used by [`EventEmitSpi::stage_in_txn`].
pub trait EventTxnSink {
  /// Stages a row write inside the caller transaction.
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>);

  /// Stages a row delete inside the caller transaction.
  fn delete(&mut self, key: Vec<u8>);
}

/// One event submitted for transactional rule matching.
#[derive(Debug, Clone, Copy)]
pub struct EventStageReq<'a> {
  /// Tenant that produced the event.
  pub origin_tenant_id: TenantId,
  /// Commit timestamp of the enclosing transaction.
  pub commit_ts: u64,
  /// Event content.
  pub input: &'a EventInput,
}

/// Cross-engine transactional event emission contract.
pub trait EventEmitSpi {
  /// Backend error type.
  type Err;

  /// Zero-allocation fast path deciding whether any rule matches.
  fn has_rules(&self, tenant_id: TenantId, engine_id: EngineId, is_sys: bool) -> bool;

  /// Stages matched trigger envelopes into the caller transaction.
  ///
  /// Returns the number of envelopes staged.
  fn stage_in_txn<S: EventTxnSink>(
    &self,
    sink: &mut S,
    ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
  ) -> CoreResult<usize, Self::Err>;
}
