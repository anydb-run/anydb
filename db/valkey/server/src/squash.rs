//! Bounded pipeline squasher for the single-core RESP loop.
//!
//! One socket read can deliver many complete RESP frames. The active loop
//! executes those frames back to back into the same reply buffer and flushes
//! the whole batch with one write, which is the Dragonfly-style squashing this
//! module bounds. The frame count is capped at compile time, so a peer that
//! pipelines without reading its replies cannot make the loop buffer an
//! unbounded amount of work before flushing.
//!
//! The batch start is also the clock reading shared by every statement budget
//! of the batch; the loop samples the monotonic clock once per batch instead of
//! once per command. A command that needs its own duration (slow-log threshold)
//! still takes the semantic reading the card permits.

use std::time::Instant;

/// Largest number of pipelined frames one batch executes before flushing.
///
/// The cap is a compile-time bound rather than a runtime configuration: the
/// reply buffer and the per-frame bookkeeping are sized from it, and a larger
/// value only delays the write of an already-encoded reply.
pub(crate) const SQUASH_FRAME_MAX: usize = 64;

/// One bounded pipeline batch of the active connection loop.
#[derive(Debug)]
pub(crate) struct MultiCommandSquasher {
  /// Monotonic reading taken once at the batch boundary.
  started: Instant,
  /// Frames already admitted to this batch.
  frame_cnt: usize,
}

impl MultiCommandSquasher {
  /// Opens one batch that started at `started`.
  #[inline]
  pub(crate) const fn new(started: Instant) -> Self {
    Self {
      started,
      frame_cnt: 0,
    }
  }

  /// Monotonic start shared by every statement budget of the batch.
  #[inline]
  pub(crate) const fn started(&self) -> Instant {
    self.started
  }

  /// Admits one frame to this batch.
  #[inline]
  pub(crate) fn begin_frame(&mut self) {
    self.frame_cnt = self.frame_cnt.saturating_add(1);
  }

  /// Whether one more buffered frame fits before the batch must flush.
  #[inline]
  pub(crate) fn has_room(&self) -> bool {
    self.frame_cnt < SQUASH_FRAME_MAX
  }
}
