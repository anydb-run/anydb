//! O(1) priority-bucketed, deduplicated control-frame queue.

use std::collections::VecDeque;

use ihash::HashSet;

use crate::frame::Frame;

/// Priority-bucketed, deduplicated control-frame queue with O(1) enqueue/update.
///
/// Connection-level and stream-level flow-control updates (`HandshakeDone`,
/// `MaxData`, `MaxStreams`, `MaxStreamData`) stay isolated from lower-priority
/// reset/stop/blocked traffic and always emit first without linear scanning.
#[derive(Default)]
pub struct CtrlQueue {
  /// Whether a `HANDSHAKE_DONE` frame is pending.
  pub handshake_done: bool,
  /// Latest connection-level `MAX_DATA` value.
  pub max_data: Option<u64>,
  /// Latest bidirectional `MAX_STREAMS` value.
  pub max_streams_bidi: Option<u64>,
  /// Latest unidirectional `MAX_STREAMS` value.
  pub max_streams_uni: Option<u64>,
  /// Streams waiting for a `MAX_STREAM_DATA` update.
  pub max_stream_data_q: VecDeque<u64>,
  /// Pending `RESET_STREAM` tuples `(id, code, final_size)`.
  pub reset_stream_q: VecDeque<(u64, u64, u64)>,
  /// Pending `STOP_SENDING` tuples `(id, code)`.
  pub stop_sending_q: VecDeque<(u64, u64)>,
  /// Streams already queued for `STOP_SENDING`.
  pub stop_sending_set: HashSet<u64>,
  /// Latest connection-level `DATA_BLOCKED` limit.
  pub data_blocked: Option<u64>,
  /// Latest bidirectional `STREAMS_BLOCKED` limit.
  pub streams_blocked_bidi: Option<u64>,
  /// Latest unidirectional `STREAMS_BLOCKED` limit.
  pub streams_blocked_uni: Option<u64>,
  /// Streams waiting for a `STREAM_DATA_BLOCKED` update.
  pub stream_data_blocked_q: VecDeque<u64>,
  /// Remaining low-priority control frames in insertion order.
  pub misc_q: VecDeque<Frame>,
}

impl CtrlQueue {
  /// Returns `true` when no control frames are waiting for transmission.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    !self.handshake_done
      && self.max_data.is_none()
      && self.max_streams_bidi.is_none()
      && self.max_streams_uni.is_none()
      && self.max_stream_data_q.is_empty()
      && self.reset_stream_q.is_empty()
      && self.stop_sending_q.is_empty()
      && self.data_blocked.is_none()
      && self.streams_blocked_bidi.is_none()
      && self.streams_blocked_uni.is_none()
      && self.stream_data_blocked_q.is_empty()
      && self.misc_q.is_empty()
  }

  /// Returns the number of queued control entries in O(1).
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    usize::from(self.handshake_done)
      + usize::from(self.max_data.is_some())
      + usize::from(self.max_streams_bidi.is_some())
      + usize::from(self.max_streams_uni.is_some())
      + self.max_stream_data_q.len()
      + self.reset_stream_q.len()
      + self.stop_sending_q.len()
      + usize::from(self.data_blocked.is_some())
      + usize::from(self.streams_blocked_bidi.is_some())
      + usize::from(self.streams_blocked_uni.is_some())
      + self.stream_data_blocked_q.len()
      + self.misc_q.len()
  }

  /// Drops all queued control frames.
  pub fn clear(&mut self) {
    self.handshake_done = false;
    self.max_data = None;
    self.max_streams_bidi = None;
    self.max_streams_uni = None;
    self.max_stream_data_q.clear();
    self.reset_stream_q.clear();
    self.stop_sending_q.clear();
    self.stop_sending_set.clear();
    self.data_blocked = None;
    self.streams_blocked_bidi = None;
    self.streams_blocked_uni = None;
    self.stream_data_blocked_q.clear();
    self.misc_q.clear();
  }
}
