//! Zero-waiter registry for unbounded channel senders.

use core::{
  sync::atomic::{AtomicBool, Ordering},
  task::Waker,
  time::Duration,
};

use super::WaitReg;
use crate::sel_state::{SelHandle, SelState};
#[cfg(feature = "rt")]
use crate::ui_wake::UiWakeHook;

/// Zero-waiter registry for unbounded channel senders that never block on capacity.
#[derive(Default)]
pub struct DummyWait {
  closed: AtomicBool,
}

impl DummyWait {
  /// Constructs an open dummy registry.
  #[inline]
  pub const fn new() -> Self {
    Self {
      closed: AtomicBool::new(false),
    }
  }
}

impl WaitReg for DummyWait {
  type AsyncNode = ();

  #[inline]
  fn new_async_node() {}

  unsafe fn reg_async(&self, _node: &(), _waker: &Waker) -> bool {
    !self.is_closed()
  }

  unsafe fn cancel_async(&self, _node: &()) -> bool {
    false
  }

  type BlockSlot = ();

  #[inline]
  fn new_block_slot() {}

  #[inline]
  unsafe fn reg_blocking(&self, _slot: &()) -> bool {
    !self.is_closed()
  }

  #[inline]
  unsafe fn park_blocking(&self, _slot: &(), _timeout: Option<Duration>) {}

  #[inline]
  unsafe fn finish_blocking(&self, _slot: &()) -> bool {
    false
  }

  const TRACK_WAITER: bool = false;
  const HAS_MULTI_WAITER: bool = false;

  #[inline]
  fn sc(&self) -> bool {
    false
  }

  #[inline]
  fn set_sc(&mut self, _sc: bool) {}

  #[inline]
  fn local(&self) -> bool {
    false
  }

  #[inline]
  fn set_local(&mut self, _local: bool) {}

  #[inline]
  fn has_waiter(&self) -> bool {
    false
  }

  #[inline]
  fn wake_one(&self) -> Option<bool> {
    None
  }

  #[inline]
  fn try_wake_one(&self) -> Option<bool> {
    None
  }

  #[inline]
  fn try_wake_many(&self, _cnt: usize) {}

  #[inline]
  fn try_wake_one_after_rmw(&self) -> Option<bool> {
    None
  }

  #[inline]
  fn try_wake_many_after_rmw(&self, _cnt: usize) {}

  #[inline]
  fn wake_many(&self, _cnt: usize) {}

  #[inline]
  fn add_sel(&self, _sel: SelHandle) -> bool {
    true
  }

  #[inline]
  fn remove_sel(&self, _state_ptr: *const SelState) {}

  #[inline]
  fn arm_sel(&self) {}

  #[inline]
  fn disarm_sel(&self) {}

  #[inline]
  fn close(&self) {
    self.closed.store(true, Ordering::Release);
  }

  #[inline]
  fn is_closed(&self) -> bool {
    self.closed.load(Ordering::Acquire)
  }

  #[cfg(feature = "rt")]
  #[inline]
  fn set_ui_hook(&self, _hook: UiWakeHook) {}

  #[cfg(feature = "rt")]
  #[inline]
  fn reset_ui(&self) {}
}
