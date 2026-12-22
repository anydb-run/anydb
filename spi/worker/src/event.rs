//! Trigger event envelope and unified summary error record.

use anydb_spi_tenant::{EngineId, TenantId};
use hlc_clock::HlcTs;

/// Trigger envelope delivered to a worker runtime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerEvent {
  /// Unique monotonic event identifier.
  pub event_id: u64,
  /// Originating engine identifier.
  pub source: EngineId,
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
  /// Tenant that produced the event.
  pub origin_tenant_id: TenantId,
  /// Tenant context under which the worker runs.
  pub runner_tenant_id: TenantId,
  /// Causal trace identifier shared across hops.
  pub trace_id: u64,
  /// Number of trigger hops already executed.
  pub hop_depth: u8,
  /// Whether the inline payload was truncated and must be re-read via `locator`.
  pub truncated: bool,
  /// Compact locator for truncated payloads.
  pub locator: Option<Vec<u8>>,
}

/// Terminal failure record persisted to the summary error table via [`crate::ErrorSink`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrorRecord {
  /// Originating event identifier.
  pub event_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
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
