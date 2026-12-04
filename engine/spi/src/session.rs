//! Per-core session lifecycle, timeout enforcement and idle dehydration SPI.

use core::future::Future;

use anydb_base::{EngineKind, Error, TimeoutBudget, TimeoutKind, UsageSlice};

use crate::auth::SessionIdentity;

/// Control directive returned by an engine loop after processing incoming frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionAction {
  /// Keep reading frames on this session task.
  Continue,
  /// Buffers are drained cleanly; dehydrate overlay and park socket in `IdleTcpSet`.
  ParkIdle,
  /// Hand the transport stream over to outbound/inbound replication handling.
  SwitchReplication,
  /// Close the socket gracefully.
  Close,
}

/// Compact serialized session state kept while a socket rests in `IdleTcpSet`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DehydratedOverlay {
  /// Schema or session epoch captured at dehydration time.
  pub epoch: u64,
  /// Compact serialized per-session state (GUCs, selected DB, prepared handles, ACL flags).
  pub payload: Vec<u8>,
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
  fn rehydrate_overlay(&mut self, overlay: DehydratedOverlay) -> Result<(), Error>;
}

/// Core session contract shared across PG, MariaDB, Oracle and Valkey protocol servers.
pub trait EngineSessionSpi: IdleSessionSpi {
  /// Protocol engine kind owning this session.
  const ENGINE: EngineKind;

  /// Immutable authenticated identity and resolved policy ceilings.
  fn identity(&self) -> &SessionIdentity;

  /// Active statement/transaction/lock timeout budget resolved for the current command.
  fn timeout_budget(&self) -> TimeoutBudget;

  /// Aborts in-flight execution and cleans state when `kind` fires.
  fn abort_on_timeout(&mut self, kind: TimeoutKind) -> impl Future<Output = ()>;

  /// Drains pending usage counters into a fixed-size slice for the Infra billing channel.
  fn take_usage_slice(&mut self, window_start_ms: u64) -> Option<UsageSlice>;
}
