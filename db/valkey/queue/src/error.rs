use core::result::Result as CoreResult;

use anydb_autoid::AutoIdErr;
use anydb_base::Error as BaseError;
use anydb_frame::Error as FrameError;
use anydb_kv::KvError;
use anydb_valkey_store::Error as StoreError;
use thiserror::Error;

/// Valkey queue chunk, list and wake-router failures.
#[derive(Debug, Error)]
pub enum Error {
  /// Engine-level validation failed.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// The chunk frame codec rejected a payload.
  #[error(transparent)]
  Frame(#[from] FrameError),
  /// The Valkey store layout rejected a key.
  #[error(transparent)]
  Store(#[from] StoreError),
  /// The transaction kernel rejected an operation.
  #[error(transparent)]
  Kv(#[from] KvError),
  /// The auto-increment allocator rejected a reservation.
  #[error(transparent)]
  AutoId(#[from] AutoIdErr),
  /// The chunk payload is shorter than its declared header.
  #[error("corrupt valkey queue chunk")]
  CorruptChunk,
  /// A list chunk row is malformed or out of order.
  #[error("corrupt valkey list chunk")]
  CorruptList,
  /// A sorted-set row is malformed or out of order.
  #[error("corrupt valkey sorted set")]
  CorruptZSet,
  /// A stream row is malformed or out of order.
  #[error("corrupt valkey stream")]
  CorruptStream,
  /// A stream identifier is malformed or violates monotonicity.
  #[error("invalid valkey stream id")]
  InvalidId,
  /// The addressed stream does not exist.
  #[error("valkey stream does not exist")]
  NoStream,
  /// The addressed consumer group does not exist.
  #[error("valkey consumer group does not exist")]
  NoGroup,
  /// A consumer group with that name already exists.
  #[error("valkey consumer group already exists")]
  BusyGroup,
  /// One chunk exceeds the configured element ceiling.
  #[error("valkey queue chunk exceeds the element limit")]
  ChunkLimit,
  /// The command does not apply to the stored container type.
  #[error("operation is not valid for this valkey type")]
  WrongType,
  /// A list index lies outside the stored range.
  #[error("valkey list index is out of range")]
  BadIndex,
  /// A count or option argument is invalid.
  #[error("invalid valkey command option")]
  BadOption,
  /// A command carries more items than the configured ceiling.
  #[error("valkey command exceeds the item limit")]
  BadCount,
}

/// Result alias for Valkey queue operations.
pub type Result<T> = CoreResult<T, Error>;
