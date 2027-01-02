//! Per-core idle session dehydration, metadata, and park/resume request contracts.

use core::convert::Infallible;

use anydb_spi_type::{DeadlineMs, TenantId};
pub use hio_conn::{DehydratedOverlay, IdleTls, IdleTlsMode};
use hio_sync::AbortToken;

use crate::error::NetResult;

/// Opt-in dehydration lifecycle implemented by idle-parkable protocol sessions.
pub trait IdleSessionSpi {
  /// Relative idle timeout duration in milliseconds, or `0` if unlimited.
  fn idle_timeout_ms(&self) -> u64;

  /// Serializes cold session state before moving the socket into the idle pool.
  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay>;

  /// Restores cold session state from a borrowed payload slice.
  fn rehydrate_overlay(&mut self, payload: &[u8]) -> NetResult<()>;

  /// Stable backend PID for cancellation while parked, or `None` for unindexed sessions.
  fn cancel_pid(&self) -> Option<u32> {
    None
  }

  /// Constant-time verification of a cancel request secret against the session key.
  fn verify_cancel(&self, _secret: &[u8]) -> bool {
    false
  }
}

/// Request to park one dehydrated connection inside the per-core idle pool.
pub struct IdleParkReq<T, S, U = Infallible> {
  /// Plain transport stream below TLS.
  pub io: T,
  /// Record protection state of the parked transport.
  pub tls: IdleTls<U>,
  /// Abort broadcast observed while parked.
  pub abort: AbortToken,
  /// Protocol session state implementing [`IdleSessionSpi`].
  pub session: S,
  /// Relative idle timeout in milliseconds (`0` = unlimited).
  pub idle_timeout_ms: u64,
  /// Relative delay in milliseconds before moving the overlay to Tier 2A (`0` = disabled).
  pub deep_delay_ms: u64,
  /// Optional tenant owning this parked connection.
  pub tenant_id: Option<TenantId>,
  /// Optional precomputed expiry deadline in milliseconds.
  pub deadline_ms: Option<DeadlineMs>,
}

/// Unparked and rehydrated connection returned from the per-core idle pool.
pub struct ResumedConn<T, S, U = Infallible> {
  /// Caller-assigned connection identifier.
  pub id: u64,
  /// Plain transport stream below TLS.
  pub io: T,
  /// Record protection state of the parked transport.
  pub tls: IdleTls<U>,
  /// Abort broadcast observed while parked.
  pub abort: AbortToken,
  /// Bytes already drained by an inline attempt that fell back to unpark.
  pub rx_prefix: Vec<u8>,
  /// Rehydrated protocol session state.
  pub session: S,
}
