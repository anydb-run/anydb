//! Selector drop guard and channel-bound notification handle.

use std::sync::Arc;

use super::{SelArmed, SelState};

/// Drop guard restoring the unarmed state of every channel a suspended async wait had armed.
///
/// Dropping the future early (timeout, cancellation) must not leave senders
/// paying for a selector that no longer sleeps.
pub(crate) struct SelArmedGuard<'s, T: ?Sized + SelArmed> {
  inner: &'s mut T,
  armed: bool,
}

impl<'s, T: ?Sized + SelArmed> SelArmedGuard<'s, T> {
  #[inline]
  pub(crate) fn new(inner: &'s mut T) -> Self {
    Self {
      inner,
      armed: false,
    }
  }

  /// Returns the guarded waiter.
  #[inline]
  pub(crate) fn get(&mut self) -> &mut T {
    self.inner
  }

  /// Arms or disarms every bound channel, remembering an armed state for `Drop`.
  #[inline]
  pub(crate) fn set_armed(&mut self, armed: bool) {
    self.armed |= armed;
    self.inner.arm_all(armed);
  }
}

impl<T: ?Sized + SelArmed> Drop for SelArmedGuard<'_, T> {
  fn drop(&mut self) {
    if self.armed {
      self.inner.arm_all(false);
    }
  }
}

/// Cloneable notification token installed in a channel's `WaitReg` by `Select` or `Multiplex`.
#[derive(Clone)]
pub struct SelHandle {
  state: Arc<SelState>,
  slot_idx: usize,
}

impl SelHandle {
  /// Binds `slot_idx` inside `state`, allocating overflow bitmap words if needed.
  pub(crate) fn new(state: Arc<SelState>, slot_idx: usize) -> Self {
    state.ensure_slot(slot_idx);
    Self { state, slot_idx }
  }

  /// Binds `slot_idx` without allocating bitmap storage yet.
  ///
  /// `Select::add` uses this so a rejected binding never raises `word_cnt` or
  /// leaves an empty overflow block behind; it calls `ensure_slot` after the
  /// channel accepts the handle.
  pub(crate) fn new_unregistered(state: Arc<SelState>, slot_idx: usize) -> Self {
    Self { state, slot_idx }
  }

  /// Returns `slot_idx` in the bound `SelState`.
  #[inline]
  pub fn slot_idx(&self) -> usize {
    self.slot_idx
  }

  /// Returns raw pointer identity of the underlying `SelState` for removal matching.
  #[inline]
  pub fn state_ptr(&self) -> *const SelState {
    Arc::as_ptr(&self.state)
  }

  /// Sets the slot readiness bit and wakes any sleeping selector.
  #[inline]
  pub fn notify(&self) {
    self.state.notify(self.slot_idx);
  }

  /// [`Self::notify`] with the SC closing fence of the bound channel's protocol.
  ///
  /// SC channels fence between the bitmap publish and the waiter probe, closing
  /// the Dekker edge against `arm_async`'s registration; non-SC channels keep
  /// the fence-free probe and pair with the selector's `heavy_barrier`.
  #[inline]
  pub fn notify_sc(&self, sc: bool) {
    self.state.notify_sc(self.slot_idx, sc);
  }

  /// [`Self::notify_sc`] companion that classifies the woken waiter's thread.
  #[inline]
  pub(crate) fn waiter_is_local(&self) -> bool {
    self.state.waiter_is_local()
  }

  /// Returns `true` while the bound selector is parked or armed with a waker,
  /// using SC probing when `sc` holds.
  #[inline]
  pub fn is_waiting_sc(&self, sc: bool) -> bool {
    self.state.is_waiting_sc(sc)
  }

  /// [`Self::is_waiting_sc`] specialization after an earlier RMW on the caller side.
  #[inline]
  pub fn is_waiting_after_rmw(&self, sc: bool) -> bool {
    self.state.is_waiting_after_rmw(sc)
  }

  /// Returns `true` between the arming of the bound selector and its disarm.
  #[inline]
  pub fn is_armed(&self) -> bool {
    self.state.is_armed()
  }

  /// Returns `true` while the bound selector still intends to be armed.
  #[inline]
  pub fn intent_armed(&self) -> bool {
    self.state.intent_armed()
  }
}
