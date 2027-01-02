//! Executor failures and their PostgreSQL 19 diagnostics.

use core::result;
use std::io;

use anydb_base::{
  Error as AnydbBaseError, MemReject, SQLSTATE_CARDINALITY_VIOLATION, SQLSTATE_DATA_EXCEPTION,
  SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_IN_FAILED_TXN,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_IO_ERROR, SQLSTATE_LOCK_NOT_AVAILABLE,
  SQLSTATE_NULL_VALUE_NOT_ALLOWED, SQLSTATE_OBJECT_NOT_IN_PREREQ, SQLSTATE_OUT_OF_MEMORY,
  SQLSTATE_QUERY_CANCELED, SQLSTATE_READ_ONLY_TXN, SQLSTATE_STATEMENT_TOO_COMPLEX,
  SQLSTATE_UNDEFINED_COLUMN, SQLSTATE_UNDEFINED_TABLE, SQLSTATE_UNIQUE_VIOLATION,
  SQLSTATE_WINDOWING_ERROR, SqlDiag, TimeoutKind,
};
use anydb_catalog::Error as CatalogError;
use anydb_index::Error as IndexError;
use anydb_spi_kv::KvErr;
use anydb_store::{Error as AnyDbStoreError, TxnStateTag};
use thiserror::Error;
use tier_codec::CodecError as FrameError;

/// PostgreSQL hint attached when one `ON CONFLICT` target row is reached twice.
const CONFLICT_DUPLICATE_HINT: &str = "Ensure that no rows proposed for insertion within the same command have duplicate constrained values.";

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;

/// Payload of [`Error::SysView`].
#[derive(Debug)]
pub struct SysViewError {
  /// SQLSTATE supplied by the dialect provider.
  pub sqlstate: &'static str,
  /// Human-readable message.
  pub message: Box<str>,
}

/// Failure raised while building or pulling an execution pipeline.
#[derive(Debug, Error)]
pub enum Error {
  /// A shared base-layer failure.
  #[error(transparent)]
  Base(Box<AnydbBaseError>),

  /// A plan or binder failure.
  #[error(transparent)]
  Plan(Box<anydb_plan::Error>),

  /// A table-store or transaction failure.
  #[error(transparent)]
  Store(Box<AnyDbStoreError>),

  /// A storage KV failure.
  #[error(transparent)]
  Kv(Box<KvErr>),

  /// A scalar expression failure.
  #[error(transparent)]
  Expr(Box<anydb_expr::Error>),

  /// A compression frame failure.
  #[error(transparent)]
  Frame(Box<FrameError>),

  /// An asynchronous file-system failure.
  #[error(transparent)]
  Io(Box<hio_trait::IoError>),

  /// An auto-increment allocation failure.
  #[error(transparent)]
  AutoId(Box<anydb_autoid::AutoIdErr>),

  /// A virtual system-view or system function failure.
  #[error("{}", .0.message)]
  SysView(Box<SysViewError>),

  /// A system relation name is not registered.
  #[error("relation {0} does not exist")]
  UnknownRelation(Box<str>),

  /// A secondary-index encoding or decoding failure.
  #[error(transparent)]
  Index(Box<IndexError>),

  /// A diagnostic raised by an extension plugin or native C function.
  #[error("{}", .0.message)]
  Diag(Box<SqlDiag>),

  /// The transaction is in PostgreSQL state `'E'`.
  #[error("current transaction is aborted, commands ignored until end of transaction block")]
  InFailedTransaction,

  /// The request was cancelled through its abort token.
  #[error("canceling statement due to user request")]
  Canceled,

  /// A statement or transaction deadline fired.
  #[error("{0}")]
  Timeout(TimeoutKind),

  /// The statement exceeded its memory budget and cannot spill.
  #[error("work_mem exceeded and spill is unavailable")]
  WorkMemExceeded,

  /// A conflicting row was touched twice by one `ON CONFLICT DO SELECT`.
  #[error("ON CONFLICT DO SELECT command cannot affect row a second time")]
  DuplicateConflictRow,

  /// A conflicting row was touched twice by one `ON CONFLICT DO UPDATE`.
  #[error("ON CONFLICT DO UPDATE command cannot affect row a second time")]
  ConflictUpdateTwice,

  /// One target row was matched by more than one `MERGE` source row.
  #[error("MERGE command cannot affect row a second time")]
  MultipleMergeMatch,

  /// One target row was matched by more than one `UPDATE` source row.
  #[error("UPDATE command cannot affect row a second time")]
  MultipleUpdateMatch,

  /// A persisted or transported statistics payload is malformed.
  #[error("corrupt analyze payload: {0}")]
  Analyze(&'static str),

  /// A write was attempted against a read-only tier.
  #[error("cannot execute write on a read-only tier")]
  ReadOnlyTier,

  /// A duplicate key reached a unique constraint without `ON CONFLICT`.
  #[error("duplicate key value violates unique constraint")]
  DuplicateKey,

  /// A new row failed a row-security `WITH CHECK` policy.
  #[error("new row violates row-level security policy")]
  PolicyViolation,

  /// The feature is not compiled into this build.
  #[error("feature not supported: {0}")]
  Unsupported(&'static str),

  /// The plan referenced a slot the executor cannot resolve.
  #[error("unresolved execution slot: {0}")]
  UnresolvedSlot(&'static str),

  /// A spill run is malformed.
  #[error("corrupt spill run: {0}")]
  CorruptSpill(&'static str),

  /// A row does not match the declared output schema.
  #[error("row width does not match the output schema")]
  RowWidth,

  /// A columnar lane exceeded its 32-bit offset space.
  #[error("columnar lane exceeds the 32-bit offset space")]
  ChunkOverflow,

  /// A grouping set or window frame is invalid.
  #[error("invalid execution parameter: {0}")]
  Invalid(&'static str),

  /// A columnar batch schema or lane length does not match its declared types.
  #[error("chunk schema mismatch: {0}")]
  ChunkSchemaMismatch(Box<str>),

  /// Scalar subquery or cardinality constraint saw more than one row (`21000`).
  #[error("{0}")]
  CardinalityViolation(&'static str),

  /// `RETURNING` items and `INTO` bind targets differ in number (`21000`).
  #[error("RETURNING INTO count mismatch: {items} returned items, {binds} bind targets")]
  ReturningIntoCount {
    /// Number of `RETURNING` expressions.
    items: usize,
    /// Number of `INTO` bind targets.
    binds: usize,
  },

  /// A `RETURNING ... INTO` statement produced more than one row (`21000`).
  #[error("RETURNING INTO returned more than one row")]
  ReturningIntoMultipleRows,

  /// Negative `LIMIT` (`2201W`).
  #[error("{0}")]
  InvalidLimit(&'static str),

  /// Negative `OFFSET` (`2201X`).
  #[error("{0}")]
  InvalidOffset(&'static str),

  /// Invalid positive argument such as `NTILE(<= 0)` (`22014`).
  #[error("{0}")]
  InvalidArgument(&'static str),

  /// A `NOT NULL` input such as a `jsonb_object_agg` key was NULL (`22004`).
  #[error("{0}")]
  NullValueNotAllowed(&'static str),

  /// Negative window frame preceding/following offset (`22013`).
  #[error("{0}")]
  InvalidWindowFrame(&'static str),

  /// A `RANGE` offset frame requires exactly one ordering column (`42P20`).
  #[error("RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column")]
  WindowRangeOrderBy,

  /// A `RANGE` offset frame ordering type cannot be offset (`0A000`).
  #[error("RANGE with offset PRECEDING/FOLLOWING is not supported for column type {0}")]
  WindowRangeOrderType(&'static str),

  /// Blocking advisory lock is currently held by another session (`55P03`).
  #[error("could not obtain advisory lock")]
  AdvisoryLockWait,

  /// A distributed sequence has no pre-allocated value yet.
  ///
  /// The synchronous expression evaluator cannot perform the KV round trip a
  /// `nextval` needs, so it reports this cooperative signal and the enclosing
  /// async operator reserves a value before retrying.
  #[error("distributed sequence refill is required")]
  SequenceRefill,

  /// A compute-intensive plugin scalar was offloaded and has not landed yet.
  ///
  /// The synchronous expression evaluator cannot block the shared core loop on
  /// an off-core job, so it reports this cooperative signal and the enclosing
  /// async operator awaits completion before retrying the evaluation.
  #[error("offloaded compute scalar completion is required")]
  PluginOffloadPending,

  /// `CONNECT BY` reached a row that is its own ancestor without `NOCYCLE`.
  #[error("user data in CONNECT BY loop")]
  HierarchyCycle,

  /// `CONNECT BY` exceeded the bounded traversal depth.
  #[error("hierarchical query exceeded the maximum traversal depth")]
  HierarchyDepth,

  /// `CURRVAL` ran before any `NEXTVAL` in the session.
  #[error("sequence {0} CURRVAL has not been defined in this session")]
  CurrvalBeforeNextval(Box<str>),

  /// A standalone sequence reached its declared bound without `CYCLE`.
  #[error("sequence {0} has reached its maximum or minimum value")]
  SequenceExhausted(Box<str>),
}

impl From<MemReject> for Error {
  fn from(_: MemReject) -> Self {
    Self::WorkMemExceeded
  }
}

impl From<AnydbBaseError> for Error {
  fn from(error: AnydbBaseError) -> Self {
    Self::Base(Box::new(error))
  }
}

impl From<anydb_plan::Error> for Error {
  fn from(error: anydb_plan::Error) -> Self {
    Self::Plan(Box::new(error))
  }
}

impl From<AnyDbStoreError> for Error {
  fn from(error: AnyDbStoreError) -> Self {
    match error {
      AnyDbStoreError::ReadOnlyTier => Self::ReadOnlyTier,
      other => Self::Store(Box::new(other)),
    }
  }
}

impl From<CatalogError> for Error {
  fn from(error: CatalogError) -> Self {
    Self::Base(Box::new(AnydbBaseError::from(error)))
  }
}

impl From<KvErr> for Error {
  fn from(error: KvErr) -> Self {
    Self::Kv(Box::new(error))
  }
}

const fn kv_err_timeout_kind(err: &KvErr) -> Option<TimeoutKind> {
  match err {
    KvErr::LockTimeout => Some(TimeoutKind::Lock),
    _ => None,
  }
}

impl From<anydb_expr::Error> for Error {
  fn from(error: anydb_expr::Error) -> Self {
    Self::Expr(Box::new(error))
  }
}

impl From<FrameError> for Error {
  fn from(error: FrameError) -> Self {
    Self::Frame(Box::new(error))
  }
}

impl From<hio_trait::IoError> for Error {
  fn from(error: hio_trait::IoError) -> Self {
    Self::Io(Box::new(error))
  }
}

impl From<anydb_autoid::AutoIdErr> for Error {
  fn from(error: anydb_autoid::AutoIdErr) -> Self {
    Self::AutoId(Box::new(error))
  }
}

impl From<IndexError> for Error {
  fn from(error: IndexError) -> Self {
    Self::Index(Box::new(error))
  }
}

impl Error {
  /// PostgreSQL SQLSTATE exposed by the server layer.
  pub fn sqlstate(&self) -> &'static str {
    match self {
      Self::Base(err) => err.sqlstate(),
      Self::Plan(err) => err.sqlstate(),
      Self::Store(err) => err.sqlstate(),
      Self::Kv(err) => err.sqlstate(),
      Self::AutoId(err) => err.sqlstate(),
      Self::Expr(err) => err.sqlstate(),
      Self::SysView(err) => err.sqlstate,
      Self::UnknownRelation(_) => SQLSTATE_UNDEFINED_TABLE,
      Self::Index(err) => err.sqlstate(),
      Self::WorkMemExceeded => SQLSTATE_OUT_OF_MEMORY,
      Self::ChunkOverflow
      | Self::Invalid(_)
      | Self::ChunkSchemaMismatch(_)
      | Self::CorruptSpill(_)
      | Self::Analyze(_) => SQLSTATE_DATA_EXCEPTION,
      Self::Io(_) => SQLSTATE_IO_ERROR,
      Self::Frame(_) => SQLSTATE_DATA_EXCEPTION,
      Self::InFailedTransaction => SQLSTATE_IN_FAILED_TXN,
      Self::Canceled => SQLSTATE_QUERY_CANCELED,
      Self::Timeout(kind) => kind.sqlstate(),
      Self::DuplicateConflictRow
      | Self::ConflictUpdateTwice
      | Self::MultipleMergeMatch
      | Self::MultipleUpdateMatch
      | Self::ReturningIntoCount { .. }
      | Self::ReturningIntoMultipleRows
      | Self::CardinalityViolation(_) => SQLSTATE_CARDINALITY_VIOLATION,
      Self::InvalidLimit(_) => "2201W",
      Self::InvalidOffset(_) => "2201X",
      Self::InvalidArgument(_) => "22014",
      Self::NullValueNotAllowed(_) => SQLSTATE_NULL_VALUE_NOT_ALLOWED,
      Self::InvalidWindowFrame(_) => "22013",
      Self::WindowRangeOrderBy => SQLSTATE_WINDOWING_ERROR,
      Self::WindowRangeOrderType(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::AdvisoryLockWait => SQLSTATE_LOCK_NOT_AVAILABLE,
      Self::SequenceRefill => "XX000",
      Self::PluginOffloadPending => "XX000",
      Self::HierarchyCycle => SQLSTATE_STATEMENT_TOO_COMPLEX,
      Self::HierarchyDepth => SQLSTATE_STATEMENT_TOO_COMPLEX,
      Self::CurrvalBeforeNextval(_) => SQLSTATE_OBJECT_NOT_IN_PREREQ,
      Self::SequenceExhausted(_) => "2200H",
      Self::PolicyViolation => SQLSTATE_INSUFFICIENT_PRIVILEGE,
      Self::ReadOnlyTier => SQLSTATE_READ_ONLY_TXN,
      Self::DuplicateKey => SQLSTATE_UNIQUE_VIOLATION,
      Self::Unsupported(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::UnresolvedSlot(_) => SQLSTATE_UNDEFINED_COLUMN,
      Self::RowWidth => SQLSTATE_DATATYPE_MISMATCH,
      Self::Diag(diag) => diag.sqlstate,
    }
  }

  /// Builds the protocol-neutral diagnostic carrying the exact wire fields.
  pub fn to_diag(&self) -> SqlDiag {
    if let Self::Diag(diag) = self {
      return (**diag).clone();
    }
    let diag = SqlDiag::new(self.sqlstate(), self.to_string());
    match self {
      Self::Timeout(kind @ TimeoutKind::Transaction) => diag.with_detail(kind.message()),
      Self::DuplicateConflictRow | Self::ConflictUpdateTwice => {
        diag.with_hint(CONFLICT_DUPLICATE_HINT)
      }
      _ => diag,
    }
  }

  /// Timeout kind carried by a wrapped storage failure, if any.
  pub fn timeout_kind(&self) -> Option<TimeoutKind> {
    match self {
      Self::Timeout(kind) => Some(*kind),
      Self::Base(err) => match err.as_ref() {
        AnydbBaseError::Timeout(kind) => Some(*kind),
        _ => None,
      },
      Self::Store(err) => err.timeout_kind(),
      Self::Kv(err) => kv_err_timeout_kind(err),
      Self::AutoId(err) => err.timeout_kind(),
      Self::Index(err) => match err.as_ref() {
        IndexError::Kv(err) | IndexError::Catalog(CatalogError::Kv(err)) => {
          kv_err_timeout_kind(err)
        }
        _ => None,
      },
      _ => None,
    }
  }

  /// Whether the whole transaction may be retried.
  pub fn is_retryable(&self) -> bool {
    match self {
      Self::Base(err) => match err.as_ref() {
        AnydbBaseError::Conflict | AnydbBaseError::Deadlock => true,
        // A reset or aborted connection can be replayed, unlike a generic I/O
        // failure that may describe a permanent local fault.
        AnydbBaseError::Io(io_err) => matches!(
          io_err.kind(),
          io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
        ),
        _ => false,
      },
      Self::Store(err) => err.is_retryable(),
      Self::Kv(err) => err.is_retryable(),
      Self::AutoId(err) => err.is_retryable(),
      Self::Index(err) => match err.as_ref() {
        IndexError::Kv(err) | IndexError::Catalog(CatalogError::Kv(err)) => err.is_retryable(),
        _ => false,
      },
      _ => false,
    }
  }

  /// Rejects every statement except `ROLLBACK` while the transaction is `'E'`.
  pub fn ensure_active(state: anydb_store::TxnStateTag) -> Result<()> {
    match state {
      TxnStateTag::Failed => Err(Self::InFailedTransaction),
      TxnStateTag::Idle | TxnStateTag::Active => Ok(()),
    }
  }

  /// Maps `'T'`/`'I'`/`'E'` directly, defaulting unknown characters to `'I'`.
  pub fn from_state_char(state: char) -> Result<()> {
    match state {
      'E' => Err(Self::InFailedTransaction),
      'T' | 'I' => Ok(()),
      _ => Err(Self::Unsupported("unknown transaction state")),
    }
  }
}
