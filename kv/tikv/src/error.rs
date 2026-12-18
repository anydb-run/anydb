//! Errors raised by the TiKV client and their PostgreSQL mapping.

use core::fmt;
use std::io;

use anydb_base::{
  Error as BaseError, FlowError, SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_INSUFFICIENT_PRIVILEGE,
  SQLSTATE_IO_ERROR, SQLSTATE_SERIALIZATION_FAILURE, SQLSTATE_UNIQUE_VIOLATION, TimeoutKind,
};
use anydb_grpc::{GrpcError, STATUS_CANCELLED, STATUS_DEADLINE_EXCEEDED, STATUS_UNAVAILABLE};
use anydb_kv_proto::{errorpb, kvrpcpb::LockInfo};
use anydb_tuple::Error as TupleError;
use thiserror::Error;

/// A lock held by another transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockedKey {
  /// Physical key that is locked.
  pub key: Vec<u8>,
  /// Start timestamp of the transaction owning the lock.
  pub lock_ts: u64,
  /// Primary key of the owning transaction.
  pub primary: Vec<u8>,
  /// Remaining lease of the lock in milliseconds.
  pub ttl: u64,
  /// Lock kind as reported by `kvrpcpb::Op`.
  pub lock_type: i32,
  /// Minimum commit timestamp carried by an async-commit lock.
  pub min_commit_ts: u64,
  /// Whether the owning transaction uses async commit.
  pub use_async_commit: bool,
  /// Secondary keys of an async-commit transaction.
  pub secondary_li: Vec<Vec<u8>>,
  /// Number of keys in the owning transaction.
  pub txn_size: u64,
  /// `for_update_ts` of a pessimistic lock, or zero for an optimistic lock.
  pub for_update_ts: u64,
  /// Shared-lock holders nested in a shared-lock container.
  pub shared_lock_li: Vec<LockedKey>,
}

impl LockedKey {
  /// Builds the client view of one TiKV lock.
  ///
  /// A shared-lock container carries one nested [`LockInfo`] per holder, so the
  /// nested views are unpacked recursively: resolving only the empty container
  /// would leave every real holder alive.
  pub fn from_info(info: &LockInfo) -> Self {
    Self {
      key: info.key.clone(),
      lock_ts: info.lock_version,
      primary: info.primary_lock.clone(),
      ttl: info.lock_ttl,
      lock_type: info.lock_type,
      min_commit_ts: info.min_commit_ts,
      use_async_commit: info.use_async_commit,
      secondary_li: info.secondary_li.clone(),
      txn_size: info.txn_size,
      for_update_ts: info.lock_for_update_ts,
      shared_lock_li: info.shared_lock_li.iter().map(Self::from_info).collect(),
    }
  }
}

/// Failure of one TiKV client operation.
#[derive(Debug, Error)]
pub enum KvError {
  /// A statement, transaction or lock deadline expired.
  #[error("{0}")]
  Timeout(TimeoutKind),
  /// A write-write, read-set or scan conflict; retrying is safe.
  #[error("transaction conflict")]
  Conflict,
  /// A write may already have been applied and its outcome cannot be proven.
  ///
  /// Replaying the request or rolling back a secondary key could tear a
  /// committed transaction apart, so the failure is never retryable.
  #[error("transaction result is undetermined")]
  Undetermined,
  /// A write conflict that reports the commit timestamp of the newer version.
  ///
  /// A pessimistic transaction advances `for_update_ts` to this timestamp and
  /// retries immediately instead of spending a TSO round trip and a blind
  /// backoff.
  #[error("write conflict at commit timestamp {conflict_ts}")]
  WriteConflict {
    /// Commit timestamp of the conflicting version.
    conflict_ts: u64,
  },
  /// A `NotExist` write assertion failed because the key already holds a value.
  #[error("key already exists")]
  AlreadyExist,
  /// Another transaction holds a lock on one of the requested keys.
  #[error("key locked by transaction {0:?}")]
  KeyLocked(Box<LockedKey>),
  /// The storage layer detected a lock cycle.
  #[error("deadlock detected")]
  Deadlock,
  /// The requested commit timestamp is below the minimum commit timestamp.
  #[error("commit timestamp expired")]
  CommitTsExpired,
  /// The primary key carries no lock and no commit record.
  #[error("transaction not found")]
  TxnNotFound,
  /// The transaction lock disappeared before commit.
  #[error("transaction lock not found")]
  TxnLockNotFound,
  /// Another transaction won the shared-to-exclusive upgrade.
  #[error("shared-lock upgrade conflict")]
  LockUpgradeConflict,
  /// The transaction no longer owns a shared lock it must still hold.
  #[error("shared lock lost")]
  SharedLockLost,
  /// The store rejected the declared transaction protocol version.
  #[error("incompatible transaction protocol: {0}")]
  IncompatibleRequest(Box<IncompatibleInfo>),
  /// The key belongs to a different primary transaction.
  #[error("primary key mismatch")]
  PrimaryMismatch,
  /// PD rejected the request with a typed error status.
  #[error("pd error type {error_type}: {message}")]
  PdError {
    /// `pdpb::ErrorType` value reported by PD.
    error_type: i32,
    /// Diagnostic text reported by PD.
    message: Box<str>,
  },
  /// Region metadata is stale or the request must be retried elsewhere.
  #[error("region error: {0}")]
  RegionError(&'static str),
  /// A replica has not applied a timestamp high enough for the read.
  #[error("replica data is not ready")]
  DataNotReady,
  /// The requested API v2 keyspace is missing or not enabled.
  #[error("invalid keyspace: {0}")]
  InvalidKeyspace(&'static str),
  /// PD rejected one keyspace creation with a status and diagnostic code.
  #[error("pd keyspace creation rejected: status {status}, code {code}")]
  KeyspaceCreateRejected {
    /// HTTP status code returned by PD.
    status: u16,
    /// Stable PD error code or a bounded body-state marker.
    code: Box<str>,
  },
  /// A range destruction request crossed the keyspace or system-table guard.
  #[error("unsafe destroy range rejected: {0}")]
  UnsafeDestroyRejected(&'static str),
  /// Coprocessor compilation or execution failed.
  #[error("coprocessor: {0}")]
  Coprocessor(&'static str),
  /// Change data capture failed.
  #[error("cdc: {0}")]
  Cdc(&'static str),
  /// Transport failure forwarded without losing its kind.
  #[error(transparent)]
  Grpc(#[from] GrpcError),
  /// Flow control or cancellation failure.
  #[error(transparent)]
  Flow(#[from] FlowError),
  /// Tuple or vector codec failure.
  #[error("tuple codec failure: {0}")]
  Tuple(#[from] TupleError),
  /// A failure forwarded from the shared base layer.
  #[error(transparent)]
  Base(#[from] BaseError),
}

/// Structured transaction protocol rejection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncompatibleInfo {
  /// Structured reason reported by the store.
  pub reason: i32,
  /// Diagnostic text reported by the store.
  pub message: String,
  /// Version declared by the request.
  pub provided: u32,
  /// Lowest version accepted by the store.
  pub min_compatible: u32,
  /// Highest version accepted by the store.
  pub max_compatible: u32,
}

impl fmt::Display for IncompatibleInfo {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "{} (provided {}, supported {}..={})",
      self.message, self.provided, self.min_compatible, self.max_compatible
    )
  }
}

/// PD code for a keyspace GC mode that does not match the kernel.
pub(crate) const KEYSPACE_GC_MISMATCH_CODE: &str = "ErrKeyspaceGCModeMismatch";
/// PD code for a keyspace name that already exists.
pub(crate) const KEYSPACE_ALREADY_EXISTS_CODE: &str = "ErrKeyspaceAlreadyExists";
/// PD rolled back the keyspace transaction before publishing a mapping.
pub(crate) const KEYSPACE_TXN_CONFLICT_CODE: &str = "ErrEtcdTxnConflict";
/// Marker for a readable rejection without a known PD code.
pub(crate) const KEYSPACE_REJECTED_CODE: &str = "pd keyspace creation rejected";
/// Marker for an error body cut by the retention limit.
pub(crate) const KEYSPACE_BODY_TRUNCATED_CODE: &str = "pd keyspace error body truncated";
/// Marker for an error body whose declared length passed the retention limit.
pub(crate) const KEYSPACE_BODY_TOO_LARGE_CODE: &str = "pd keyspace error body too large";

impl KvError {
  /// Captures one structured transaction protocol rejection.
  #[must_use]
  pub fn incompatible(info: &errorpb::IncompatibleRequest) -> Self {
    Self::IncompatibleRequest(Box::new(IncompatibleInfo {
      reason: info.reason,
      message: info.message.clone(),
      provided: info.provided_txn_protocol_version,
      min_compatible: info.min_compatible_txn_protocol_version,
      max_compatible: info.max_compatible_txn_protocol_version,
    }))
  }

  /// Rebuilds one equivalent failure for another waiter of a shared batch.
  ///
  /// [`KvError`] is not `Clone` because it can carry an IO error, so the copy
  /// covers every replayable variant and forwards the rest through their
  /// category. This keeps the TSO batcher's fan-out free of a second match.
  pub fn duplicate(&self) -> Self {
    match self {
      Self::Timeout(kind) => Self::Timeout(*kind),
      Self::Conflict => Self::Conflict,
      Self::Undetermined => Self::Undetermined,
      Self::WriteConflict { conflict_ts } => Self::WriteConflict {
        conflict_ts: *conflict_ts,
      },
      Self::AlreadyExist => Self::AlreadyExist,
      Self::KeyLocked(lock) => Self::KeyLocked(lock.clone()),
      Self::Deadlock => Self::Deadlock,
      Self::CommitTsExpired => Self::CommitTsExpired,
      Self::TxnNotFound => Self::TxnNotFound,
      Self::TxnLockNotFound => Self::TxnLockNotFound,
      Self::LockUpgradeConflict => Self::LockUpgradeConflict,
      Self::SharedLockLost => Self::SharedLockLost,
      Self::IncompatibleRequest(info) => Self::IncompatibleRequest(info.clone()),
      Self::PrimaryMismatch => Self::PrimaryMismatch,
      Self::PdError {
        error_type,
        message,
      } => Self::PdError {
        error_type: *error_type,
        message: message.clone(),
      },
      Self::RegionError(msg) => Self::RegionError(msg),
      Self::DataNotReady => Self::DataNotReady,
      Self::InvalidKeyspace(msg) => Self::InvalidKeyspace(msg),
      Self::KeyspaceCreateRejected { status, code } => Self::KeyspaceCreateRejected {
        status: *status,
        code: code.clone(),
      },
      Self::UnsafeDestroyRejected(msg) => Self::UnsafeDestroyRejected(msg),
      Self::Coprocessor(msg) => Self::Coprocessor(msg),
      Self::Cdc(msg) => Self::Cdc(msg),
      Self::Grpc(inner) => Self::Grpc(inner.clone()),
      Self::Flow(inner) => Self::Flow(match inner {
        FlowError::Timeout(kind) => FlowError::Timeout(*kind),
        FlowError::Canceled => FlowError::Canceled,
        FlowError::Closed => FlowError::Closed,
        FlowError::RetryExhausted => FlowError::RetryExhausted,
      }),
      Self::Base(inner) => Self::Base(duplicate_base_error(inner)),
      Self::Tuple(inner) => Self::Tuple(duplicate_tuple_error(inner)),
    }
  }

  /// ISO SQLSTATE of this failure.
  ///
  /// This is the single authoritative classification every engine reuses
  /// instead of keeping its own copy. A wrapped transport, flow or base error
  /// keeps its own exact code.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::Timeout(kind) => kind.sqlstate(),
      Self::AlreadyExist => SQLSTATE_UNIQUE_VIOLATION,
      Self::Conflict
      | Self::WriteConflict { .. }
      | Self::KeyLocked(_)
      | Self::CommitTsExpired
      | Self::TxnNotFound
      | Self::TxnLockNotFound
      | Self::LockUpgradeConflict
      | Self::SharedLockLost
      | Self::PrimaryMismatch => SQLSTATE_SERIALIZATION_FAILURE,
      Self::Deadlock => SQLSTATE_DEADLOCK_DETECTED,
      Self::Flow(inner) => inner.sqlstate(),
      Self::Grpc(inner) => inner.sqlstate(),
      Self::Base(inner) => inner.sqlstate(),
      Self::Tuple(inner) => inner.sqlstate(),
      Self::InvalidKeyspace(_)
      | Self::KeyspaceCreateRejected { .. }
      | Self::UnsafeDestroyRejected(_) => SQLSTATE_INSUFFICIENT_PRIVILEGE,
      Self::PdError { .. }
      | Self::RegionError(_)
      | Self::Undetermined
      | Self::DataNotReady
      | Self::Coprocessor(_)
      | Self::Cdc(_)
      | Self::IncompatibleRequest(_) => SQLSTATE_IO_ERROR,
    }
  }

  /// Whether replaying the same operation may make progress.
  ///
  /// A conflict, lock, deadlock or transaction-status mismatch is resolved by
  /// retrying the transaction; a stale region is resolved by re-routing. An
  /// unready replica is final here: the client never downgrades the read to the
  /// leader, and replaying the same timestamp against the same replica cannot
  /// make progress. A timeout needs a renewed budget and a codec or scope
  /// failure is final.
  pub fn is_retryable(&self) -> bool {
    match self {
      Self::Conflict
      | Self::WriteConflict { .. }
      | Self::KeyLocked(_)
      | Self::Deadlock
      | Self::CommitTsExpired
      | Self::TxnNotFound
      | Self::TxnLockNotFound
      | Self::LockUpgradeConflict
      | Self::PrimaryMismatch
      | Self::RegionError(_) => true,
      Self::Flow(inner) => inner.is_retryable(),
      // An expired deadline needs a renewed budget; replaying it would only
      // consume the remaining budget without making progress.
      Self::Grpc(inner) => !inner.is_timeout() && inner.is_retryable(),
      // Forward the base layer's recovery class instead of flattening every
      // wrapped failure into a permanent one.
      Self::Base(BaseError::Conflict | BaseError::Deadlock) => true,
      Self::Base(BaseError::Io(io_err)) => matches!(
        io_err.kind(),
        io::ErrorKind::ConnectionReset
          | io::ErrorKind::ConnectionAborted
          | io::ErrorKind::BrokenPipe
      ),
      Self::AlreadyExist
      | Self::Undetermined
      | Self::SharedLockLost
      | Self::IncompatibleRequest(_)
      | Self::PdError { .. }
      | Self::Timeout(_)
      | Self::DataNotReady
      | Self::Tuple(_)
      | Self::InvalidKeyspace(_)
      | Self::KeyspaceCreateRejected { .. }
      | Self::UnsafeDestroyRejected(_)
      | Self::Coprocessor(_)
      | Self::Cdc(_)
      | Self::Base(_) => false,
    }
  }

  /// Timeout kind carried by this failure, if any.
  pub fn timeout_kind(&self) -> Option<TimeoutKind> {
    match self {
      Self::Timeout(kind) => Some(*kind),
      Self::Flow(inner) => inner.timeout_kind(),
      // A `DEADLINE_EXCEEDED` status carries no `TimeoutKind`, but it is still
      // an expired statement deadline: reporting it keeps `PdClient::call`
      // from re-following the leader on an exhausted budget.
      Self::Grpc(inner) if inner.is_timeout() => match inner {
        GrpcError::Timeout(kind) => Some(*kind),
        _ => Some(TimeoutKind::Statement),
      },
      Self::Base(BaseError::Timeout(kind)) => Some(*kind),
      _ => None,
    }
  }

  /// Only an explicit rollback permits another POST. An existing keyspace
  /// can be observed by name but must never be recreated.
  pub(crate) fn keyspace_txn_conflict(&self) -> bool {
    matches!(self, Self::KeyspaceCreateRejected { status: 409, code }
      if code.as_ref() == KEYSPACE_TXN_CONFLICT_CODE)
  }

  pub(crate) fn keyspace_exists(&self) -> bool {
    matches!(self, Self::Conflict | Self::AlreadyExist)
      || matches!(self, Self::KeyspaceCreateRejected { status: 400 | 409 | 500, code }
        if code.as_ref() == KEYSPACE_ALREADY_EXISTS_CODE)
  }
}

impl From<KvError> for BaseError {
  fn from(err: KvError) -> Self {
    match err {
      KvError::Timeout(kind) => Self::Timeout(kind),
      // `BaseError` has no unique-violation category; callers that need the
      // exact `23505` keep the `KvError` and use its authoritative `sqlstate`.
      KvError::AlreadyExist => Self::Conflict,
      KvError::Conflict | KvError::WriteConflict { .. } | KvError::KeyLocked(_) => Self::Conflict,
      KvError::Deadlock => Self::Deadlock,
      KvError::CommitTsExpired
      | KvError::TxnNotFound
      | KvError::TxnLockNotFound
      | KvError::LockUpgradeConflict
      | KvError::PrimaryMismatch => Self::Conflict,
      KvError::SharedLockLost => Self::Conflict,
      KvError::IncompatibleRequest(info) => Self::Io(io::Error::other(info.message)),
      KvError::PdError {
        error_type,
        message,
      } => Self::Io(io::Error::other(format!(
        "pd error type {error_type}: {message}"
      ))),
      KvError::RegionError(msg) => Self::Io(io::Error::other(msg)),
      KvError::Undetermined => Self::Io(io::Error::other("transaction result is undetermined")),
      KvError::DataNotReady => Self::Io(io::Error::other("replica data is not ready")),
      KvError::InvalidKeyspace(_)
      | KvError::KeyspaceCreateRejected { .. }
      | KvError::UnsafeDestroyRejected(_) => Self::Permission,
      KvError::Coprocessor(msg) | KvError::Cdc(msg) => Self::Io(io::Error::other(msg)),
      KvError::Grpc(inner) => match inner {
        GrpcError::Timeout(kind) => Self::Timeout(kind),
        // Keep the underlying `ErrorKind` instead of flattening it into an
        // opaque message.
        GrpcError::Io(inner) => Self::Io(io::Error::from(inner)),
        GrpcError::Closed => Self::Io(io::Error::from(io::ErrorKind::ConnectionReset)),
        GrpcError::Unavailable => Self::Io(io::Error::from(io::ErrorKind::ConnectionAborted)),
        GrpcError::Status(status) => match status.code {
          STATUS_CANCELLED => Self::Canceled,
          // An expired statement deadline keeps its exact `57014` SQLSTATE.
          STATUS_DEADLINE_EXCEEDED => Self::Timeout(TimeoutKind::Statement),
          STATUS_UNAVAILABLE => Self::Io(io::Error::from(io::ErrorKind::ConnectionAborted)),
          _ => Self::Internal("grpc status"),
        },
        // Only a malformed frame or codec failure is a protocol violation.
        GrpcError::Protocol(_) | GrpcError::Encode(_) | GrpcError::Decode(_) => {
          Self::Protocol("grpc transport failure")
        }
      },
      KvError::Flow(inner) => inner.into(),
      KvError::Tuple(inner) => inner.into(),
      KvError::Base(inner) => inner,
    }
  }
}

/// Rebuilds one equivalent tuple error for another waiter of a shared batch.
///
/// The codec error is not `Clone`, so every variant is reconstructed from its
/// copyable payload instead of being flattened into a base codec error.
fn duplicate_tuple_error(error: &TupleError) -> TupleError {
  match error {
    TupleError::UnexpectedEof(field) => TupleError::UnexpectedEof(field),
    TupleError::InvalidTag(tag) => TupleError::InvalidTag(*tag),
    TupleError::InvalidLength { kind, actual } => TupleError::InvalidLength {
      kind,
      actual: *actual,
    },
    TupleError::InvalidColumnId(id) => TupleError::InvalidColumnId(*id),
    TupleError::ColumnIdTooLarge(id, bits) => TupleError::ColumnIdTooLarge(*id, *bits),
    TupleError::ColumnOrder(id) => TupleError::ColumnOrder(*id),
    TupleError::RowVersion(version, marker) => TupleError::RowVersion(*version, *marker),
    TupleError::RowFlag(flag) => TupleError::RowFlag(*flag),
    TupleError::ChecksumLength(len) => TupleError::ChecksumLength(*len),
    TupleError::ChecksumHeader(header) => TupleError::ChecksumHeader(*header),
    TupleError::ChecksumMismatch { stored, computed } => TupleError::ChecksumMismatch {
      stored: *stored,
      computed: *computed,
    },
    TupleError::VarInt => TupleError::VarInt,
    TupleError::Decimal => TupleError::Decimal,
    TupleError::Temporal(field) => TupleError::Temporal(field),
    TupleError::Json => TupleError::Json,
    TupleError::KeyPadding(marker) => TupleError::KeyPadding(*marker),
    TupleError::MinNotLast => TupleError::MinNotLast,
    TupleError::ShortKey(field) => TupleError::ShortKey(field),
    TupleError::VectorLength(len) => TupleError::VectorLength(*len),
    TupleError::VectorDimTooLarge(dim) => TupleError::VectorDimTooLarge(*dim),
    TupleError::VectorNotFinite(idx) => TupleError::VectorNotFinite(*idx),
    TupleError::VectorDimMismatch { left, right } => TupleError::VectorDimMismatch {
      left: *left,
      right: *right,
    },
    TupleError::LittleEndianOnly => TupleError::LittleEndianOnly,
    TupleError::OffsetOverflow => TupleError::OffsetOverflow,
    TupleError::NumericKeyExponent => TupleError::NumericKeyExponent,
  }
}

/// Rebuilds one equivalent base error for a duplicated waiter.
fn duplicate_base_error(error: &BaseError) -> BaseError {
  match error {
    BaseError::NumericOutOfRange(msg) => BaseError::NumericOutOfRange(msg),
    BaseError::DivisionByZero => BaseError::DivisionByZero,
    BaseError::NumericInvalid(msg) => BaseError::NumericInvalid(msg),
    BaseError::InvalidText(msg) => BaseError::InvalidText(msg),
    BaseError::InvalidParameter(msg) => BaseError::InvalidParameter(msg),
    BaseError::NumericNotFinite => BaseError::NumericNotFinite,
    BaseError::Permission => BaseError::Permission,
    BaseError::Conflict => BaseError::Conflict,
    BaseError::LimitExceeded(msg) => BaseError::LimitExceeded(msg),
    BaseError::UndefinedTable(msg) => BaseError::UndefinedTable(msg),
    BaseError::DuplicateTable(msg) => BaseError::DuplicateTable(msg),
    BaseError::KeyRange(msg) => BaseError::KeyRange(msg),
    BaseError::Scope(msg) => BaseError::Scope(msg),
    BaseError::Tso(msg) => BaseError::Tso(msg),
    BaseError::DatumType => BaseError::DatumType,
    BaseError::Batch(msg) => BaseError::Batch(msg),
    BaseError::Protocol(msg) => BaseError::Protocol(msg),
    BaseError::Codec(msg) => BaseError::Codec(msg),
    BaseError::Catalog(msg) => BaseError::Catalog(msg),
    BaseError::Sql(msg) => BaseError::Sql(msg),
    BaseError::Auth => BaseError::Auth,
    BaseError::Timeout(kind) => BaseError::Timeout(*kind),
    BaseError::CpuLimit => BaseError::CpuLimit,
    BaseError::Canceled => BaseError::Canceled,
    BaseError::Internal(msg) => BaseError::Internal(msg),
    BaseError::FailedTxn => BaseError::FailedTxn,
    BaseError::Deadlock => BaseError::Deadlock,
    BaseError::Unsupported(msg) => BaseError::Unsupported(msg),
    BaseError::ActiveTxn => BaseError::ActiveTxn,
    BaseError::Io(inner) => BaseError::Io(io::Error::new(inner.kind(), "batched io failure")),
  }
}

/// Client result alias.
pub type KvResult<T> = Result<T, KvError>;
