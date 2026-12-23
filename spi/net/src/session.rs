//! Per-core idle session dehydration, metadata, and park/resume request contracts.

use anydb_spi_type::{DatabaseId, DeadlineMs, OrgId, TenantId, Tso};
use hio_sync::AbortToken;

use crate::error::NetResult;

/// Record protection mode of a parked transport.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdleTlsMode {
  /// Plaintext transport.
  Plain,
  /// Kernel TLS; no userspace record state is retained.
  Ktls,
  /// Userspace TLS; handshake state is parked beside the transport.
  UserTls,
}

/// Record protection state carried alongside a parked transport.
#[derive(Debug, PartialEq, Eq)]
pub enum IdleTls<U = ()> {
  /// Plaintext transport.
  Plain,
  /// Kernel TLS; no userspace record state is retained.
  Ktls,
  /// Userspace TLS handshake state parked beside the transport.
  UserTls(U),
}

impl<U> IdleTls<U> {
  /// Returns the transport protection mode without consuming the userspace state.
  #[inline]
  pub fn mode(&self) -> IdleTlsMode {
    match self {
      Self::Plain => IdleTlsMode::Plain,
      Self::Ktls => IdleTlsMode::Ktls,
      Self::UserTls(_) => IdleTlsMode::UserTls,
    }
  }
}

/// Cancel-facing and tenancy metadata attached to one parked idle slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdleSlotMeta {
  /// Backend session or process id observed by cancel requests.
  pub pid: u32,
  /// Tenant owning the parked session.
  pub tenant_id: TenantId,
  /// Organization owning the parked session.
  pub org_id: OrgId,
  /// Database attached to the parked session.
  pub db_id: DatabaseId,
  /// Admission snapshot recorded when the session entered service.
  pub admitted: Tso,
  /// Idle expiry deadline in milliseconds (`0` = unlimited).
  pub deadline_ms: DeadlineMs,
}

/// Exact-capacity serialized cold session state held while a socket rests idle.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DehydratedOverlay {
  /// Serialized cold session payload (GUCs, selected DB, prepared handle state).
  pub payload: Box<[u8]>,
}

/// Opt-in dehydration lifecycle implemented by idle-parkable protocol sessions.
pub trait IdleSessionSpi {
  /// Relative idle timeout duration in milliseconds, or `0` if unlimited.
  fn idle_timeout_ms(&self) -> u64;

  /// Serializes cold session state before moving the socket into the idle pool.
  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay>;

  /// Restores cold session state from a borrowed payload slice.
  fn rehydrate_overlay(&mut self, payload: &[u8]) -> NetResult<()>;

  /// Cancel-facing identity of this session while parked.
  fn idle_meta(&self) -> Option<IdleSlotMeta> {
    None
  }

  /// Constant-time verification of a cancel request secret against the session key.
  fn verify_cancel(&self, _secret: &[u8]) -> bool {
    false
  }
}

/// Request to park one dehydrated connection inside the per-core idle pool.
pub struct IdleParkReq<T, S, U = ()> {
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
pub struct ResumedConn<T, S, U = ()> {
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
