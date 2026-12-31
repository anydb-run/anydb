//! Signal streams, one-shot waits, reload/shutdown latches and channel bridges.
//!
//! The platform driver exposes signal delivery through
//! [`SignalDriver`]; this module re-exports the
//! backend-neutral shapes and adds the facade-level entry points that bind to
//! the current runtime implicitly, matching `hio::tcp::listen` and
//! `hio::fs::*`.
//!
//! A [`ShutdownFlag`] folds Ctrl+C (and Unix `SIGTERM` for the shutdown form)
//! into one shareable latch, so a render loop that cannot await anything can
//! poll [`ShutdownFlag::hit`] between frames. Arming returns the backend
//! [`SignalWatch`] unchanged: a missing runtime or a rejected signal set is
//! reported as an error instead of being collapsed into "not armed".

pub use hio_signal::{
  Control, ControlEvent, ReloadFlag, ShutdownFlag, ShutdownWait, Signal, SignalError, SignalWatch,
  ctrl_c, reload, shutdown, shutdown_all, wait, wait_any, watch_control_with, watch_reload_with,
  watch_shutdown_all_with, watch_shutdown_with, watch_with,
};
// The channel bridge exists only when `hio_signal/chan` is on, which this
// facade ties to its own `chan` feature.
#[cfg(feature = "chan")]
pub use hio_signal::{
  ControlChan, SignalKindChan, watch_chan, watch_control_chan, watch_shutdown_all_close,
  watch_shutdown_close, watch_to_chan,
};
pub use hio_trait::{SignalDriver, SignalKind, SignalSet};

use crate::{
  IoResult,
  rt::{PlatDriver, try_current_driver},
};

/// Persistent signal stream backed by the static platform driver.
pub type PlatSignal = Signal<PlatDriver>;

/// Unified reload and shutdown control stream backed by the static platform
/// driver.
pub type PlatControl = Control<PlatDriver>;

/// Opens a persistent signal watch for `set` on the current runtime.
///
/// Returns [`SignalError::NoRuntime`] when called outside a runtime.
pub fn open_signal(set: SignalSet) -> IoResult<PlatSignal> {
  let driver = try_current_driver().ok_or(SignalError::NoRuntime)?;
  Signal::open(driver, set).map_err(Into::into)
}

/// Opens the default control stream ([`SignalSet::SHUTDOWN`] and
/// [`SignalSet::RELOAD`]) on the current runtime.
///
/// Returns [`SignalError::NoRuntime`] when called outside a runtime.
pub fn open_control() -> IoResult<PlatControl> {
  let driver = try_current_driver().ok_or(SignalError::NoRuntime)?;
  Control::open(driver).map_err(Into::into)
}

/// Arms [`SignalSet::RELOAD`] on the current runtime and advances `flag` on
/// every delivery.
///
/// Returns [`SignalError::NoRuntime`] when called outside a runtime, or
/// [`SignalError::Unsupported`] on backends without a reload signal.
pub fn watch_reload(flag: &ReloadFlag) -> IoResult<SignalWatch> {
  let driver = try_current_driver().ok_or(SignalError::NoRuntime)?;
  flag.watch(driver).map_err(Into::into)
}

/// Arms `set` on the current runtime and records delivery in `flag`.
fn arm(flag: &ShutdownFlag, set: SignalSet) -> IoResult<SignalWatch> {
  let driver = try_current_driver().ok_or(SignalError::NoRuntime)?;
  flag.watch(driver, set).map_err(Into::into)
}

/// Arms the process Ctrl+C handler on the current runtime.
///
/// Returns [`SignalError::NoRuntime`] when called outside a runtime.
pub fn watch_ctrl_c(flag: &ShutdownFlag) -> IoResult<SignalWatch> {
  arm(flag, SignalSet::INTERRUPT)
}

/// Arms Ctrl+C (`SIGINT`) and Unix `SIGTERM` shutdown listeners on the current
/// runtime.
///
/// On Windows only Ctrl+C is armed. Returns [`SignalError::NoRuntime`] when
/// called outside a runtime.
pub fn watch_ctrl_c_shutdown(flag: &ShutdownFlag) -> IoResult<SignalWatch> {
  arm(flag, SignalSet::TERM)
}

/// Arms `SIGINT`, Unix `SIGTERM` and `SIGHUP` shutdown listeners on the current
/// runtime.
///
/// On Windows only Ctrl+C is armed. Returns [`SignalError::NoRuntime`] when
/// called outside a runtime.
pub fn watch_shutdown_all(flag: &ShutdownFlag) -> IoResult<SignalWatch> {
  arm(flag, SignalSet::SHUTDOWN)
}

/// Arms the process Ctrl+C handler and runs `on_signal` once on delivery.
///
/// The watcher task belongs to the current hio runtime, so this must run inside
/// one. Returns [`SignalError::NoRuntime`] when called outside a runtime.
pub fn watch_ctrl_c_with<F>(on_signal: F) -> IoResult<SignalWatch>
where
  F: FnOnce() + 'static,
{
  arm_once(SignalSet::INTERRUPT, on_signal)
}

/// Arms Ctrl+C (`SIGINT`) and Unix `SIGTERM` shutdown listeners and runs
/// `on_signal` once on delivery.
///
/// On Windows only Ctrl+C is armed. Returns [`SignalError::NoRuntime`] when
/// called outside a runtime.
pub fn watch_ctrl_c_shutdown_with<F>(on_signal: F) -> IoResult<SignalWatch>
where
  F: FnOnce() + 'static,
{
  arm_once(SignalSet::TERM, on_signal)
}

/// Arms `SIGINT`, Unix `SIGTERM` and `SIGHUP` shutdown listeners and runs
/// `on_signal` once on delivery.
///
/// Named `watch_ctrl_c_shutdown_all_with` to stay symmetric with
/// [`watch_ctrl_c_shutdown_with`] while leaving driver-explicit
/// [`watch_shutdown_all_with`] distinct.
///
/// On Windows only Ctrl+C is armed. Returns [`SignalError::NoRuntime`] when
/// called outside a runtime.
pub fn watch_ctrl_c_shutdown_all_with<F>(on_signal: F) -> IoResult<SignalWatch>
where
  F: FnOnce() + 'static,
{
  arm_once(SignalSet::SHUTDOWN, on_signal)
}

/// Arms `set` on the current runtime and calls `on_signal` for the first
/// delivery only.
fn arm_once<F>(set: SignalSet, on_signal: F) -> IoResult<SignalWatch>
where
  F: FnOnce() + 'static,
{
  let driver = try_current_driver().ok_or(SignalError::NoRuntime)?;
  let mut once = Some(on_signal);
  watch_with(driver, set, move |_| {
    if let Some(f) = once.take() {
      f();
    }
  })
  .map_err(Into::into)
}
