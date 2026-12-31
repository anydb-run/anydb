//! Coalesced single-edge UI wake gate and adapter bridge for `#[cfg(feature = "rt")]`.

#![cfg(feature = "rt")]

use std::sync::Arc;

use hio_queue::SleepGate;
use hio_trait::UiWakeAdapter;

/// UI loop is not currently awaiting channel notifications.
pub const UI_IDLE: u8 = hio_queue::STATE_IDLE;
/// UI consumer armed and parked after a park fence, expecting one edge wake.
pub const UI_ARMED: u8 = hio_queue::STATE_ARMED;
/// An edge wakeup was already dispatched for the current frame.
pub const UI_SIGNALED: u8 = hio_queue::STATE_SIGNALED;

/// Edge latch suppressing N-to-1 wakeup bursts per UI frame.
///
/// The state machine lives in [`hio_queue::SleepGate`], so a channel selector,
/// a runtime core and a UI loop share one Dekker-paired implementation.
pub struct ChanUiGate {
  gate: SleepGate,
}

impl Default for ChanUiGate {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl ChanUiGate {
  /// Constructs an idle gate (`UI_IDLE`).
  #[inline]
  pub const fn new() -> Self {
    Self {
      gate: SleepGate::new(),
    }
  }

  /// Reads current gate state (`UI_IDLE`, `UI_ARMED`, or `UI_SIGNALED`).
  #[inline]
  pub fn state(&self) -> u8 {
    self.gate.state()
  }

  /// Transitions `UI_IDLE -> UI_ARMED` before the consumer's park fence and queue recheck.
  #[inline]
  pub fn arm(&self) {
    self.gate.arm();
  }

  /// Commits an infallible UI wake handoff for the first producer per frame.
  #[inline]
  pub fn try_signal(&self) -> bool {
    self.gate.signal_now()
  }

  /// Resets the gate back to `UI_IDLE` when the UI loop begins draining items.
  #[inline]
  pub fn reset_idle(&self) {
    self.gate.reset_idle();
  }
}

/// Coalesced UI wake hook bound to one receiver or selector.
///
/// The hook owns the edge gate and the adapter it wakes, so a channel that
/// publishes items takes one clone of the adapter per frame at most. It is part
/// of the public [`crate::wait::WaitReg`] contract, which is why it is exported
/// here instead of behind a crate-private path.
#[derive(Clone)]
pub struct UiWakeHook {
  /// Edge gate shared with the binding endpoint.
  pub(crate) gate: Arc<ChanUiGate>,
  /// Host loop adapter notified on the first item of a frame.
  adapter: Arc<dyn UiWakeAdapter>,
}

impl UiWakeHook {
  pub(crate) fn new<A: UiWakeAdapter + 'static>(adapter: A) -> (Self, Arc<ChanUiGate>) {
    let gate = Arc::new(ChanUiGate::new());
    let hook = Self {
      gate: Arc::clone(&gate),
      adapter: Arc::new(adapter),
    };
    (hook, gate)
  }

  #[inline]
  pub(crate) fn arm(&self) {
    self.gate.arm();
  }

  #[inline]
  pub(crate) fn reset_idle(&self) {
    self.gate.reset_idle();
  }

  /// Fast check returning an adapter clone ONLY if the edge `UI_ARMED -> UI_SIGNALED` succeeded.
  ///
  /// [`ChanUiGate::state`] is the light half of the Dekker pair and
  /// [`ChanUiGate::arm`] the heavy half, so a per-send `mfence` is never needed.
  #[inline]
  pub(crate) fn try_take_wake(&self) -> Option<Arc<dyn UiWakeAdapter>> {
    if self.gate.state() == UI_ARMED && self.gate.try_signal() {
      // The caller signals the host loop in the same turn and `wake_ui` cannot
      // fail, so the claim is published as delivered here.
      Some(Arc::clone(&self.adapter))
    } else {
      None
    }
  }
}
