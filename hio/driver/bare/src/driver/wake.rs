//! Cross-core wake handle.

use alloc::sync::Arc;
use core::sync::atomic::{AtomicU64, Ordering};

use hio_trait::{CoreId, IoResult, RemoteWake};

use crate::hook::BarePlatHook;

/// Bit 0 of [`WakeCounter::state`]: a wake waits for the owner loop.
const PENDING_BIT: u64 = 1;

/// Generation step, chosen so the pending bit sits below every counted bit.
const EPOCH_STEP: u64 = 2;

/// Wake bookkeeping shared by the driver and every remote handle.
///
/// The pending flag and the generation share one word, so a wake is one atomic
/// transition. A reader therefore never sees the generation advanced while the
/// pending flag still looks clear, and the flag cannot be lost to a concurrent
/// take. The generation occupies the bits above the flag and wraps at `2^63`,
/// where the wrapping add leaves the flag untouched.
pub(super) struct WakeCounter {
  /// Packed `generation << 1 | pending`.
  state: AtomicU64,
}

impl WakeCounter {
  /// Creates a counter at generation zero with no pending wake.
  pub(super) const fn new() -> Self {
    Self {
      state: AtomicU64::new(0),
    }
  }

  /// Raises one wake: sets the pending flag and advances the generation.
  #[inline]
  pub(super) fn raise(&self) {
    // A compare-exchange loop keeps the generation bump and the pending flag in
    // one transition on every toolchain down to the crate MSRV, where
    // `fetch_update` is deprecated and its `try_update` replacement is not yet
    // stable.
    let mut state = self.state.load(Ordering::SeqCst);
    loop {
      let next = state.wrapping_add(EPOCH_STEP) | PENDING_BIT;
      match self
        .state
        .compare_exchange_weak(state, next, Ordering::SeqCst, Ordering::SeqCst)
      {
        Ok(_) => break,
        Err(observed) => state = observed,
      }
    }
  }

  /// Returns the generation snapshot compared again after reaping.
  #[inline]
  pub(super) fn generation(&self) -> u64 {
    self.state.load(Ordering::SeqCst) >> 1
  }

  /// Clears the pending flag and reports whether a wake was waiting.
  #[inline]
  pub(super) fn take(&self) -> bool {
    (self.state.fetch_and(!PENDING_BIT, Ordering::SeqCst) & PENDING_BIT) != 0
  }
}

/// Wake handle that interrupts one driver from another core or thread.
#[derive(Clone)]
pub struct BareWake {
  pub(super) hook: Arc<dyn BarePlatHook>,
  pub(super) core: CoreId,
  pub(super) wake: Arc<WakeCounter>,
}

impl RemoteWake for BareWake {
  fn wake(&self) -> IoResult<()> {
    self.wake.raise();
    self.hook.ipi_wake(self.core);
    Ok(())
  }

  fn wake_from_core(&self, src_core: CoreId) -> IoResult<()> {
    self.wake.raise();
    if src_core != self.core {
      self.hook.ipi_wake(self.core);
    }
    Ok(())
  }
}
