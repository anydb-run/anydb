//! Deterministic idle-parkable session double implementing [`IdleSessionSpi`].

use std::mem::take;

use anydb_spi_net::{DehydratedOverlay, IdleSessionSpi, NetErr, NetResult};

/// In-memory session implementing dehydration and rehydration over a compact byte overlay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemIdleSession {
  /// Backend identifier used by the cancel index.
  pub pid: u32,
  /// Relative idle timeout duration in milliseconds (`0` = unlimited).
  pub timeout_ms: u64,
  /// Secret bytes accepted by [`IdleSessionSpi::verify_cancel`].
  pub cancel_secret: Box<[u8]>,
  /// Cold session state serialized into [`DehydratedOverlay`].
  pub cold_state: Vec<u8>,
}

impl MemIdleSession {
  /// Builds a new mock idle session with a cancel identifier.
  pub fn new(
    pid: u32,
    timeout_ms: u64,
    cancel_secret: impl Into<Box<[u8]>>,
    cold_state: Vec<u8>,
  ) -> Self {
    Self {
      pid,
      timeout_ms,
      cancel_secret: cancel_secret.into(),
      cold_state,
    }
  }
}

impl IdleSessionSpi for MemIdleSession {
  fn idle_timeout_ms(&self) -> u64 {
    self.timeout_ms
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    if self.cold_state.is_empty() {
      return None;
    }
    let payload = take(&mut self.cold_state).into_boxed_slice();
    Some(DehydratedOverlay { payload })
  }

  fn rehydrate_overlay(&mut self, payload: &[u8]) -> NetResult<()> {
    if payload.is_empty() {
      return Err(NetErr::Protocol("empty overlay payload".into()));
    }
    self.cold_state.clear();
    self.cold_state.extend_from_slice(payload);
    Ok(())
  }

  fn cancel_pid(&self) -> Option<u32> {
    Some(self.pid)
  }

  fn verify_cancel(&self, secret: &[u8]) -> bool {
    if self.cancel_secret.len() != secret.len() {
      return false;
    }
    let mut diff = 0_u8;
    for (lhs, rhs) in self.cancel_secret.iter().zip(secret.iter()) {
      diff |= lhs ^ rhs;
    }
    diff == 0
  }
}
