//! Asynchronous durable WAL and checkpoint storage contracts.
//!
//! Implementations preserve QuePaxa persist-before-send ordering without
//! blocking the per-core event loop.

use core::future::Future;

use anydb_spi_type::Epoch;

use crate::error::DriverResult;

/// Single durable consensus log entry tagged with fencing epoch and checksum.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogFrame {
  /// Monotonic log sequence index.
  pub index: u64,
  /// Fencing epoch active when this frame was produced.
  pub epoch: Epoch,
  /// Opaque serialized command or protocol payload.
  pub payload: Vec<u8>,
  /// Integrity checksum covering header fields and payload bytes.
  pub checksum: u32,
}

/// Durable state recovered from the latest verified checkpoint plus WAL tail.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LogSnapshot {
  /// Highest durably persisted fencing epoch at recovery time.
  pub epoch: Epoch,
  /// Latest compacted log index covered by `checkpoint`.
  pub checkpoint_index: u64,
  /// Opaque checkpoint image bytes; empty when no checkpoint exists.
  pub checkpoint: Vec<u8>,
  /// Ordered WAL frames appended after `checkpoint_index`.
  pub frame_li: Vec<LogFrame>,
}

/// Per-core `!Send` write-ahead log and atomic checkpoint store.
pub trait DurableLog {
  /// Loads the latest verified checkpoint and all subsequent valid WAL frames.
  fn load(&mut self) -> impl Future<Output = DriverResult<LogSnapshot>>;

  /// Appends a batch durably before any dependent outbound reply is sent.
  ///
  /// Returns the updated durable WAL byte length.
  fn append_batch(&mut self, frame_li: &[LogFrame]) -> impl Future<Output = DriverResult<u64>>;

  /// Atomically replaces the checkpoint image and truncates older WAL entries.
  fn replace_checkpoint(
    &mut self,
    epoch: Epoch,
    checkpoint_index: u64,
    checkpoint: &[u8],
  ) -> impl Future<Output = DriverResult<()>>;

  /// Persists a monotonic fencing epoch watermark before sending epoch-bound replies.
  fn sync_epoch(&mut self, epoch: Epoch) -> impl Future<Output = DriverResult<()>>;
}
