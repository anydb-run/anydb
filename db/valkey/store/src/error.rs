use core::result::Result as CoreResult;

use anydb_base::Error as BaseError;
use anydb_frame::Error as FrameError;
use anydb_kv::KvError;
use thiserror::Error;

/// Valkey store layout, execution and codec failures.
#[derive(Debug, Error)]
pub enum Error {
  /// Engine-level validation failed.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// The binary frame codec rejected a metadata payload.
  #[error(transparent)]
  Frame(#[from] FrameError),
  /// The TiKV keyspace codec rejected a physical key.
  #[error(transparent)]
  Kv(#[from] KvError),
  /// The metadata payload is shorter than its fixed header.
  #[error("corrupt valkey metadata payload")]
  CorruptMeta,
  /// A chunked string row is missing, duplicated or out of order.
  #[error("corrupt valkey string chunk")]
  CorruptChunk,
  /// A hash field payload is malformed or out of bounds.
  #[error("corrupt valkey hash field payload")]
  CorruptHash,
  /// A set member payload is malformed or out of bounds.
  #[error("corrupt valkey set payload")]
  CorruptSet,
  /// A sorted-set payload is malformed or out of bounds.
  #[error("corrupt valkey sorted-set payload")]
  CorruptZSet,
  /// The container type tag is unknown.
  #[error("unknown valkey container type tag: {0}")]
  TypeTag(u8),
  /// The sub-key tag is unknown.
  #[error("unknown valkey sub-key tag: {0:#04x}")]
  SubTag(u8),
  /// The tenant identifier is the reserved system value.
  #[error("valkey operations require a non-zero tenant id")]
  ZeroTenant,
  /// A key or range left the tenant/database namespace.
  #[error("key or range leaves the valkey namespace")]
  Namespace,
  /// The command does not apply to the stored container type.
  #[error("operation is not valid for this valkey type")]
  WrongType,
  /// The requested source container does not exist.
  #[error("source key does not exist")]
  NoSuchKey,
  /// A cross-database move named the database of the source container.
  #[error("source and destination objects are the same")]
  SameObject,
  /// The stored bytes are not a signed 64-bit integer.
  #[error("value is not an integer or is out of range")]
  BadInteger,
  /// The stored bytes are not a finite floating-point number.
  #[error("value is not a finite float")]
  BadFloat,
  /// An arithmetic operation overflowed its result type.
  #[error("valkey arithmetic overflow")]
  Overflow,
  /// A string value exceeds the supported size.
  #[error("valkey string exceeds the supported size")]
  TooLarge,
  /// The cluster timestamp reused an existing container version.
  #[error("valkey container version was reused")]
  VersionReuse,
  /// The persisted database map no longer matches the engine binding.
  #[error("valkey database epoch changed")]
  DbEpochMismatch,
  /// The cluster GC safe point still lags a version marked for destruction.
  #[error("valkey GC safe point has not passed the discarded version")]
  GcSafePoint,
  /// The command options are mutually exclusive or malformed.
  #[error("invalid valkey command option")]
  BadOption,
  /// A count argument is negative where only non-negative values are valid.
  #[error("valkey count must be non-negative")]
  BadCount,
  /// A bitmap bit offset leaves the 512 MiB address space.
  #[error("valkey bit offset is out of range")]
  BitOffset,
  /// A HyperLogLog register payload is malformed.
  #[error("corrupt valkey hyperloglog payload")]
  CorruptHll,
  /// A geohash coordinate is outside the WGS-84 indexable area.
  #[error("invalid valkey geohash coordinate")]
  BadGeo,
  /// A secondary-index hook failed while committing a data command.
  #[error("valkey search index failed: {0}")]
  Index(Box<str>),
}

/// Result alias for Valkey store operations.
pub type Result<T> = CoreResult<T, Error>;
