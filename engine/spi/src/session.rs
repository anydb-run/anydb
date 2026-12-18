//! Per-core session lifecycle, timeout enforcement and idle dehydration SPI.

use anydb_base::{DatabaseId, Error, OrgId, Tso};

/// Compact serialized session state kept while a socket rests in `IdleTcpSet`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DehydratedOverlay {
  /// Compact serialized per-session state (GUCs, selected DB, prepared handles, ACL flags).
  ///
  /// The exact-capacity box removes the unused `Vec` capacity field, so a
  /// million parked sessions no longer each pin eight bytes of slack.
  pub payload: Box<[u8]>,
}

/// Cancel-facing identity of one parked connection.
///
/// The metadata lives beside the parked session in the idle slot, so the
/// cancellation and activity paths read the slot directly instead of keeping a
/// second table of cancel state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdleSlotMeta {
  /// Backend process id observed by cancel requests and `pg_stat_activity`.
  pub pid: u32,
  /// Organization owning the parked session.
  pub org_id: OrgId,
  /// Database attached to the parked session.
  pub db_id: DatabaseId,
  /// Admission snapshot recorded when the connection passed org admission.
  pub admitted: Tso,
}

/// Opt-in dehydration lifecycle implemented by idle-parkable sessions across engines.
///
/// A protocol session only yields `RunOutcome::Idle` at a clean boundary (no
/// open transaction, no partial frame, no buffered output), so the pool never
/// re-asks whether parking is legal. A `None` overlay means the session has no
/// cold state to serialize, not that parking failed.
pub trait IdleSessionSpi {
  /// Relative `idle_session_timeout` duration in milliseconds, or `0` if unlimited.
  ///
  /// The pool owns the monotonic clock and turns this duration into an
  /// absolute deadline, so a session never reads a wall clock itself.
  fn idle_timeout_ms(&self) -> u64;

  /// Serializes cold session state before the socket moves into `IdleTcpSet`.
  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay>;

  /// Restores cold session state when the parked socket wakes up with new wire bytes.
  ///
  /// The payload is borrowed so both the Tier 1 heap overlay and the Tier 2A
  /// shared page arena decode it in place, without a wake-up copy.
  fn rehydrate_overlay(&mut self, payload: &[u8]) -> Result<(), Error>;

  /// Cancel-facing identity of this session while it rests in an idle slot.
  ///
  /// Protocols without parked cancellation keep the default `None`, which
  /// leaves the session out of the pid index and the activity listing.
  fn idle_meta(&self) -> Option<IdleSlotMeta> {
    None
  }

  /// Constant-time verification of one cancel request secret against the
  /// parked session's protocol key.
  fn verify_cancel(&self, _secret: &[u8]) -> bool {
    false
  }
}
