//! Per-core host operation accounting for shutdown and cancellation.

use core::cell::Cell;
use std::rc::Rc;

/// Per-core active async host operation gate used for graceful worker drain.
#[derive(Default)]
pub struct HostOpGate {
  active_cnt: Cell<usize>,
  commit_unknown: Cell<bool>,
  idle: hio_sync::Notify,
}

impl HostOpGate {
  /// Returns the number of currently active host operations.
  #[inline]
  pub(crate) fn active_cnt(&self) -> usize {
    self.active_cnt.get()
  }

  /// Records that a cancelled invocation abandoned an in-flight commit, so the
  /// next invocation report cannot replay it blindly.
  #[inline]
  pub(crate) fn mark_commit_unknown(&self) {
    self.commit_unknown.set(true);
  }

  /// Returns whether a cancelled invocation abandoned an in-flight commit on
  /// this gate, clearing the mark so it is reported only once.
  #[inline]
  pub(crate) fn take_commit_unknown(&self) -> bool {
    self.commit_unknown.replace(false)
  }

  /// Waits until every active host operation on this gate has completed.
  pub(crate) async fn wait_idle(&self) {
    while self.active_cnt.get() > 0 {
      self.idle.notified().await;
    }
  }
}

/// RAII guard incrementing [`HostOpGate::active_cnt`] for one async host call.
pub(crate) struct HostOpGuard(Rc<HostOpGate>);

impl HostOpGuard {
  /// Enters the host operation gate until the returned guard is dropped.
  pub(crate) fn enter(gate: &Rc<HostOpGate>) -> Self {
    gate.active_cnt.set(gate.active_cnt.get().saturating_add(1));
    Self(Rc::clone(gate))
  }
}

impl Drop for HostOpGuard {
  fn drop(&mut self) {
    let left = self.0.active_cnt.get().saturating_sub(1);
    self.0.active_cnt.set(left);
    if left == 0 {
      self.0.idle.notify_one();
    }
  }
}
