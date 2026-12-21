//! Trigger event envelope and unified summary error record.

use anydb_kv_spi::HlcTs;

/// Origin subsystem that emitted a trigger event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerSource {
  /// Relational table trigger (e.g. PG row insert/update/delete).
  Pg,
  /// Low-level KV mutation trigger.
  Kv,
  /// Distributed shard-local cron timer.
  Cron,
  /// Direct manual or HTTP invocation.
  Manual,
}

/// Trigger envelope serialized into an asynchronous worker invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerEvent {
  /// Unique monotonic event identifier.
  pub event_id: u64,
  /// Originating subsystem.
  pub source: TriggerSource,
  /// Source identifier such as `cert.cert` or cron job name.
  pub source_path: Box<str>,
  /// Event kind such as `INSERT`, `UPDATE`, `DELETE`, or `TICK`.
  pub event_kind: Box<str>,
  /// Causal HLC timestamp when the event was committed.
  pub ts: HlcTs,
  /// Delivery attempt number starting at `1`.
  pub attempt: u32,
  /// Opaque event payload bytes (typically JSON).
  pub payload: Vec<u8>,
}

/// Terminal failure record persisted to the summary error table via [`crate::ErrorSink`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrorRecord {
  /// Originating event identifier.
  pub event_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Target worker path that failed.
  pub target_path: Box<str>,
  /// Machine-readable error code.
  pub err_code: Box<str>,
  /// Human-readable error summary.
  pub err_msg: Box<str>,
  /// HLC timestamp when the failure became terminal.
  pub ts: HlcTs,
  /// Final delivery attempt count.
  pub attempt: u32,
}

/// Zero-HTTP structured outcome returned by an in-process trigger invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TriggerOutcome {
  /// Event processed successfully and may be acknowledged.
  Ack,
  /// Transient failure eligible for exponential backoff retry.
  Retry {
    /// Machine-readable error code.
    code: Box<str>,
    /// Human-readable error summary.
    msg: Box<str>,
  },
  /// Permanent failure acknowledged immediately and recorded in the error sink.
  Reject {
    /// Machine-readable error code.
    code: Box<str>,
    /// Human-readable error summary.
    msg: Box<str>,
  },
}
