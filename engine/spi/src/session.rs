//! Per-core session lifecycle, timeout enforcement and idle dehydration SPI.

use core::future::Future;

use anydb_base::{EngineKind, Error, TimeoutBudget, TimeoutKind, UsageSlice};

use crate::auth::SessionIdentity;

/// Compact serialized session state kept while a socket rests in `IdleTcpSet`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DehydratedOverlay {
  /// Schema or session epoch captured at dehydration time.
  pub epoch: u64,
  /// Compact serialized per-session state (GUCs, selected DB, prepared handles, ACL flags).
  ///
  /// The exact-capacity box removes the unused `Vec` capacity field, so a
  /// million parked sessions no longer each pin eight bytes of slack.
  pub payload: Box<[u8]>,
}

/// Opt-in dehydration lifecycle implemented by idle-parkable sessions across engines.
pub trait IdleSessionSpi {
  /// Whether the session is at a clean boundary (no open txn, empty wire buffers).
  fn can_dehydrate(&self) -> bool;

  /// Coarse wall-clock deadline (Unix ms) when `idle_session_timeout` expires, or `0` if unlimited.
  fn idle_deadline_ms(&self) -> u64;

  /// Serializes cold session state before the socket moves into `IdleTcpSet`.
  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay>;

  /// Restores cold session state when the parked socket wakes up with new wire bytes.
  ///
  /// The payload is borrowed so both the Tier 1 heap overlay and the Tier 2A
  /// shared page arena decode it in place, without a wake-up copy.
  fn rehydrate_overlay(&mut self, epoch: u64, payload: &[u8]) -> Result<(), Error>;
}

/// Core session contract shared across PG, MariaDB, Oracle and Valkey protocol servers.
///
/// The active session is deliberately not an [`IdleSessionSpi`]: it owns the
/// executor, its timeout budget and its billing counters, while the parked
/// state is a separate compact value. A session converts itself into that
/// compact value exactly once, when it reaches a clean idle boundary.
pub trait EngineSessionSpi {
  /// Protocol engine kind owning this session.
  const ENGINE: EngineKind;

  /// Compact state the driver stores while this session rests in the idle pool.
  type Idle: IdleSessionSpi;

  /// Immutable authenticated identity and resolved policy ceilings.
  fn identity(&self) -> &SessionIdentity;

  /// Active statement/transaction/lock timeout budget resolved for the current command.
  fn timeout_budget(&self) -> TimeoutBudget;

  /// Rolls back and cleans state when `kind` fires.
  ///
  /// In-flight execution is cancelled cooperatively through a shared abort
  /// token instead; this method only performs the transactional cleanup. A
  /// failure means the session state is no longer trustworthy, so the caller
  /// must terminate the connection instead of reusing it.
  fn rollback_on_timeout(&mut self, kind: TimeoutKind) -> impl Future<Output = Result<(), Error>>;

  /// Drains pending usage counters into a fixed-size slice for the Infra billing channel.
  fn take_usage_slice(&mut self, window_start_ms: u64) -> Option<UsageSlice>;

  /// Consumes this active session into the compact state parked by the driver.
  ///
  /// Returning `None` means the session cannot be dehydrated and must close.
  fn into_idle(self) -> Option<Self::Idle>;
}
