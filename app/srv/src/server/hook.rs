//! Park-only core wake taps shared by background maintenance tasks.
//!
//! A hook fires once per completed park of the owning core, so a task that
//! awaits the tap's notifier rechecks on every real core wake and stays parked
//! otherwise. The one forbidden shape is a tap combined with an in-loop timer:
//! the hook fires after the timer's own park completes and re-feeds the
//! notifier, which turns the loop into a fixed-rate spin. Every user here
//! therefore awaits a tap with a bare `notified` await only, and arms timers
//! only after the tap is removed.

use std::rc::Rc;

use hio_exec::{WakeHookId, register_wake_hook, try_register_wake_hook, unregister_wake_hook};
use hio_sync::Notify;
use sd_reload::DrainGate;

/// Removes the registered hook when its owner task goes away.
pub(crate) struct WakeHookGuard(WakeHookId);

impl Drop for WakeHookGuard {
  fn drop(&mut self) {
    let _ = unregister_wake_hook(self.0);
  }
}

/// One registered park-only wake tap of the current core.
///
/// The tap pairs the notifier with its hook guard so a task can drop the whole
/// tap before it arms any timer and re-register it when it goes idle again.
pub(crate) struct WakeTap {
  notify: Rc<Notify>,
  _guard: WakeHookGuard,
}

impl WakeTap {
  /// Registers a notifier that fires whenever the core leaves park.
  #[must_use]
  pub(crate) fn register() -> Self {
    let notify = Rc::new(Notify::new());
    let hook_notify = Rc::clone(&notify);
    let guard = WakeHookGuard(register_wake_hook(Rc::new(move || {
      hook_notify.notify_one()
    })));
    Self {
      notify,
      _guard: guard,
    }
  }

  /// Waits for the next core wake.
  ///
  /// A permit left behind by an earlier hook firing lets this resolve once
  /// without a wake; the following call parks, so the tap never spins.
  pub(crate) async fn wait(&self) {
    self.notify.notified().await;
  }
}

/// Park-only wake hook forwarding every core wake to a drain gate's idle waiters.
pub(crate) struct GateIdleWake {
  notify: Rc<Notify>,
  _guard: Option<WakeHookGuard>,
}

impl GateIdleWake {
  /// Registers a gate progress notifier that fires after every core park.
  pub(crate) fn register(gate: &DrainGate) -> Self {
    let notify = Rc::new(Notify::new());
    let hook_notify = Rc::clone(&notify);
    let hook_gate = gate.clone();
    let guard = try_register_wake_hook(Rc::new(move || {
      hook_gate.notify_idle_progress();
      hook_notify.notify_one();
    }))
    .ok()
    .map(WakeHookGuard);
    Self {
      notify,
      _guard: guard,
    }
  }

  /// Waits for the next forwarded core wake.
  pub(crate) async fn wait(&self) {
    self.notify.notified().await;
  }
}
