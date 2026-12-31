#![cfg(target_os = "macos")]

//! `kevent64` event loop, submission queue and platform assembly of macOS.
//!
//! One `kqueue` descriptor carries the whole loop: the submission queue is a
//! user-space list of changes handed to `kevent64` on each turn, readiness comes
//! back through the same call, and the cross-thread wake handle registers a
//! single `EVFILT_USER` filter on that descriptor instead of an extra pipe or
//! event queue. A turn therefore costs one syscall for submission and harvest
//! together, and neither the change list nor the event batch allocates once the
//! loop has reached its steady state.

#[cfg(feature = "signal")]
use hio_posix::signal::POSIX_SUPPORTED;
use hio_trait::SignalSet;
use libc::kevent64_s;

/// Reserved high bit tagging `WatchDriver` tokens in `kevent64_s::udata`.
///
/// `hio_slab::ReadyKey` limits generations to `GEN_MAX = (1 << 31) - 1`, so
/// live socket keys never set bit 63 and never collide with watch tokens.
#[cfg(feature = "watch")]
pub(crate) const WATCH_UDATA_BIT: u64 = 1u64 << 63;

/// Events harvested by one `kevent64` call.
pub(crate) const EVENT_BATCH_CAP: usize = 128;

/// Zeroed `kevent64_s` template for fixed stack arrays of changes or receipts.
pub(crate) const EMPTY_EVENT: kevent64_s = kevent64_s {
  ident: 0,
  filter: 0,
  flags: 0,
  fflags: 0,
  data: 0,
  udata: 0,
  ext: [0, 0],
};

/// Longest wait handed to the kernel, in seconds.
///
/// A longer caller timeout is clamped instead of being passed on, so a
/// `Duration::MAX` wait can never be rejected as an invalid argument.
const MAX_TIMEOUT_SEC: u64 = i32::MAX as u64;

/// Change slots retained while the loop is idle.
///
/// A burst grows the change list; once it drains, [`IoDriver::reclaim_idle`]
/// releases the buffer instead of keeping one entry per submission slot.
const IDLE_CHANGE_CAP: usize = 64;

/// Signals this backend promises to deliver on the active build.
///
/// macOS reports every POSIX kind through `EVFILT_SIGNAL`, while `Close` and
/// `Logoff` have no native counterpart; a build without the `signal` feature
/// arms no filter at all and promises nothing.
#[cfg(feature = "signal")]
const CAP_SIGNAL: SignalSet = POSIX_SUPPORTED;
#[cfg(not(feature = "signal"))]
const CAP_SIGNAL: SignalSet = SignalSet::EMPTY;

mod driver;
mod event;
mod inner;
mod platform;

pub use driver::MacDriver;
#[cfg(feature = "signal")]
pub(crate) use event::submit_change_li;
#[cfg(any(feature = "signal", feature = "watch", feature = "idle"))]
pub(crate) use event::submit_change_sync_fd;
pub(crate) use inner::DriverInner;
#[cfg(feature = "signal")]
pub(crate) use inner::defer_signal_release;
#[cfg(feature = "net")]
pub(crate) use inner::{PendingReg, defer_release, defer_write_interest};
#[cfg(feature = "watch")]
pub(crate) use inner::{defer_mount_close, defer_watch_close};
pub use platform::MacPlatform;
