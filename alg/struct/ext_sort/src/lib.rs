//! Sans-I/O building blocks for bounded-memory external merge sort.
//!
//! The crate owns only pure data structures and codecs: run buffering and
//! sorting, CRC32C-framed record encoding, incremental frame decoding, and
//! k-way merging through `loser_tree::LoserTree`. All file and asynchronous
//! lifecycle management stays in the caller.

#![forbid(unsafe_code)]

use core::convert::Infallible;
mod codec;
mod merge;
mod run;

pub use codec::{DecodeStep, FrameDecoder, encode_batch, encode_record};
pub use merge::{KWayMerge, MergeStep};
pub use run::{RunBuffer, next_merge_round};

/// One key/value entry handled by the external sorter.
pub type SortEntry = (Vec<u8>, Vec<u8>);

/// Default in-memory run budget before spilling (`4 MiB`).
pub const DEFAULT_BUDGET_BYTE: usize = 4 * 1024 * 1024;
/// Default maximum number of runs combined by one merge round.
pub const DEFAULT_MERGE_FAN_IN: usize = 8;
/// Default buffered read chunk size (`256 KiB`).
pub const DEFAULT_READ_CHUNK_BYTE: usize = 256 * 1024;
/// Default buffered write chunk size (`256 KiB`).
pub const DEFAULT_WRITE_CHUNK_BYTE: usize = 256 * 1024;

/// Configuration for an external merge sort.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortCfg {
  /// In-memory run budget in bytes.
  pub budget_byte: usize,
  /// Maximum number of runs merged in one round.
  pub merge_fan_in: usize,
  /// Chunk size for buffered offloaded reads.
  pub read_chunk_byte: usize,
  /// Buffer size for batched record writes.
  pub write_chunk_byte: usize,
}

impl Default for SortCfg {
  fn default() -> Self {
    Self {
      budget_byte: DEFAULT_BUDGET_BYTE,
      merge_fan_in: DEFAULT_MERGE_FAN_IN,
      read_chunk_byte: DEFAULT_READ_CHUNK_BYTE,
      write_chunk_byte: DEFAULT_WRITE_CHUNK_BYTE,
    }
  }
}

impl SortCfg {
  /// Creates a configuration with a custom run budget and default chunk and
  /// fan-in settings.
  pub fn with_budget(budget_byte: usize) -> Self {
    Self {
      budget_byte,
      ..Self::default()
    }
  }

  /// Validates that every configured size is usable.
  pub fn validate(&self) -> Result<(), SortError> {
    if self.budget_byte == 0 {
      return Err(SortError::InvalidCfg("budget_byte must be positive"));
    }
    if self.merge_fan_in < 2 {
      return Err(SortError::InvalidCfg("merge_fan_in must be at least 2"));
    }
    if self.read_chunk_byte == 0 {
      return Err(SortError::InvalidCfg("read_chunk_byte must be positive"));
    }
    if self.write_chunk_byte == 0 {
      return Err(SortError::InvalidCfg("write_chunk_byte must be positive"));
    }
    Ok(())
  }
}

/// Duplicate handling policy for one sort or merge unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DupPolicy {
  /// Keeps every entry, ordering only by key.
  KeepAll,
  /// Sorts by `(key, value)` and removes identical pairs while preserving
  /// distinct values for the same key.
  #[default]
  DedupeIdentical,
  /// Sorts by key, removes identical pairs, and reports conflicting values for
  /// the same key.
  RejectConflict,
}

/// Failure of one external sort step, optionally wrapping a backend error `E`.
#[derive(Debug, thiserror::Error)]
pub enum SortError<E = Infallible> {
  /// A run record violated framing, CRC32C, or varint invariants.
  #[error("corrupt sort record")]
  CorruptRecord,
  /// One key carried different values under [`DupPolicy::RejectConflict`].
  #[error("conflicting values for one key")]
  Conflict,
  /// A configuration field fell outside its supported range.
  #[error("invalid sort configuration: {0}")]
  InvalidCfg(&'static str),
  /// A caller-provided backend failure.
  #[error(transparent)]
  Backend(#[from] E),
}

impl<E> SortError<E> {
  /// Maps the wrapped backend error while preserving every other variant.
  pub fn map_backend<F>(self, map: impl FnOnce(E) -> F) -> SortError<F> {
    match self {
      SortError::CorruptRecord => SortError::CorruptRecord,
      SortError::Conflict => SortError::Conflict,
      SortError::InvalidCfg(detail) => SortError::InvalidCfg(detail),
      SortError::Backend(err) => SortError::Backend(map(err)),
    }
  }

  /// Returns the wrapped backend error when this variant is
  /// [`SortError::Backend`].
  pub fn into_backend(self) -> Option<E> {
    match self {
      SortError::Backend(err) => Some(err),
      SortError::CorruptRecord | SortError::Conflict | SortError::InvalidCfg(_) => None,
    }
  }
}
