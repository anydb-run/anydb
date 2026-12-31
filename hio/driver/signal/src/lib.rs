//! Platform-neutral signal handling for hio.
//!
//! A backend exposes signal delivery through
//! [`SignalDriver`](hio_trait::SignalDriver) and the crate
//! turns it into four shapes that share one armed watch:
//!
//! - [`Signal`] keeps its kinds armed for its whole life, so a delivery that
//!   lands between two awaits is queued instead of lost.
//! - The one-shot [`ctrl_c`], [`wait`], [`wait_any`], [`shutdown`],
//!   [`shutdown_all`] and [`reload`] functions arm, await once and release the
//!   watch.
//! - [`ShutdownFlag`] is a lock-free latch polled or awaited via
//!   [`ShutdownFlag::wait`] across threads and [`ReloadFlag`] is a monotonic
//!   reload generation with one cursor per poller, while [`watch_with`] and its
//!   convenience forms arm a watch synchronously and then forward each delivery
//!   to a callback on the executor thread.
//! - [`Control`] folds the reload and shutdown signals into one
//!   [`ControlEvent`] stream, mirroring an nginx-style service loop.
//!
//! Signal kinds, sets and the driver contract stay in `hio_trait`; this crate
//! never re-exports them, so a caller imports each type from the crate that
//! defines it.

#![deny(clippy::disallowed_types)]
#![forbid(unsafe_code)]

#[cfg(feature = "chan")]
mod chan;
mod error;
mod flag;
mod signal;

#[cfg(feature = "chan")]
pub use chan::{
  ControlChan, SignalKindChan, watch_chan, watch_control_chan, watch_shutdown_all_close,
  watch_shutdown_close, watch_to_chan,
};
pub use error::SignalError;
pub use flag::{
  ReloadFlag, ShutdownFlag, ShutdownWait, SignalWatch, watch_control_with, watch_reload_with,
  watch_shutdown_all_with, watch_shutdown_with, watch_with,
};
pub use signal::{
  Control, ControlEvent, Signal, ctrl_c, reload, shutdown, shutdown_all, wait, wait_any,
};
