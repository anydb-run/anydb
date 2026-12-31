//! Admission limits and counters for the per-core RPC server.

use std::time::Duration;

const DEFAULT_HEAD_TIMEOUT: Duration = Duration::from_secs(5);

/// Server admission and buffering bounds protecting single-core memory and latency.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerLimits {
  /// Maximum concurrently executing RPC streams across the server.
  pub max_inflight_streams: usize,
  /// Maximum streams allowed to wait in the FIFO admission queue.
  pub max_queued_streams: usize,
  /// Maximum total buffered request payload bytes across executing streams.
  pub max_inflight_bytes: usize,
  /// Maximum allowed single frame payload size on read.
  pub max_frame_bytes: usize,
  /// Maximum time allowed to read the initial frame header (or body when unbounded).
  pub head_timeout: Duration,
}

impl Default for ServerLimits {
  fn default() -> Self {
    Self {
      max_inflight_streams: 1024,
      max_queued_streams: 256,
      max_inflight_bytes: 64 * 1024 * 1024,
      max_frame_bytes: 16 * 1024 * 1024,
      head_timeout: DEFAULT_HEAD_TIMEOUT,
    }
  }
}

impl ServerLimits {
  /// Sets maximum concurrently executing streams.
  pub fn with_max_inflight_streams(mut self, val: usize) -> Self {
    self.max_inflight_streams = val.max(1);
    self
  }

  /// Sets maximum queued waiting streams.
  pub fn with_max_queued_streams(mut self, val: usize) -> Self {
    self.max_queued_streams = val;
    self
  }

  /// Sets maximum total in-flight payload bytes.
  pub fn with_max_inflight_bytes(mut self, val: usize) -> Self {
    self.max_inflight_bytes = val.max(1);
    self
  }

  /// Sets maximum single frame payload bytes accepted by `read_frame_limited`.
  pub fn with_max_frame_bytes(mut self, val: usize) -> Self {
    self.max_frame_bytes = val.max(1);
    self
  }

  /// Sets maximum wait allowed for receiving the initial frame header on an accepted stream.
  pub fn with_head_timeout(mut self, val: Duration) -> Self {
    self.head_timeout = val.max(Duration::from_millis(1));
    self
  }
}

/// Live admission, task, and cancellation counters for an RPC server.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ServerMetrics {
  /// Currently executing RPC streams holding a permit.
  pub inflight_streams: usize,
  /// Currently queued RPC streams awaiting admission.
  pub queued_streams: usize,
  /// Total request payload bytes currently held by executing permits.
  pub inflight_bytes: usize,
  /// Active per-connection accept tasks.
  pub active_conn_tasks: usize,
  /// Requests rejected before dispatch due to expired timeout budget.
  pub rejected_expired: u64,
  /// Requests rejected due to stream/queue/byte capacity limits.
  pub rejected_overloaded: u64,
  /// Requests canceled mid-flight by peer cancel frames.
  pub canceled_mid_flight: u64,
  /// Requests whose application handler returned an error.
  pub handler_errors: u64,
}
