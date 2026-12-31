#![no_std]
//! Bare-metal and unikernel driver for hio.
//!
//! The crate replaces every operating-system call the hosted backends rely on
//! with a board supplied [`BarePlatHook`]: a monotonic clock, the long `wfi`
//! sleep paired with an inter-core interrupt, and two completion rings drained
//! by the loop thread.
//!
//! Submission stays on the driver side. The runtime drains descriptors through
//! [`BareDriver::drain_blk_submit_li`] and [`BareDriver::drain_net_submit_li`],
//! programs the device, and the device posts a [`BareDoneItem`] back to the
//! matching ring. The hook only touches interrupt context, never allocates and
//! never takes a lock that a producer could hold across a sleep.
//!
//! Board services beyond the completion rings are optional domain hooks:
//! `BareBlkVolumeHook` for bulk scans and mount snapshots, `BareShmHook`
//! for reserved shared pages, `BareProcHook` for isolated tasks,
//! `BareConsoleHook` for terminals and `BareSignalHook` for interrupt
//! bitmaps. A driver without a mounted hook reports that capability as
//! unsupported instead of failing at run time.
//!
//! The crate compiles with `alloc` and no standard library; the host-only
//! simulations live in `tests/bare_sim.rs` and `tests/bare_ext_sim.rs`.

extern crate alloc;

mod driver;
#[cfg(any(
  feature = "fs",
  feature = "net",
  feature = "watch",
  feature = "shm",
  feature = "proc",
  feature = "tty",
  feature = "signal"
))]
mod error;
#[cfg(any(feature = "watch", feature = "tty"))]
mod event_queue;
#[cfg(feature = "fs")]
mod fs;
#[cfg(feature = "fs")]
mod fs_bulk;
#[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
mod future;
mod hook;
#[cfg(feature = "watch")]
mod mount;
#[cfg(feature = "net")]
mod net;
pub mod op;
#[cfg(feature = "signal")]
mod own_waker;
#[cfg(feature = "proc")]
mod proc;
#[cfg(feature = "shm")]
mod shm;
#[cfg(feature = "signal")]
mod signal;
#[cfg(feature = "tty")]
mod tty;
#[cfg(feature = "watch")]
mod watch;

pub use driver::{
  BareDriver, BarePlatform, BareQueue, BareSubmitItem, BareTopo, BareWake, slot_leak_cnt,
};
#[cfg(feature = "fs")]
pub use fs::BareFile;
#[cfg(any(feature = "fs", feature = "watch"))]
pub use hook::BareBlkVolumeHook;
#[cfg(feature = "tty")]
pub use hook::BareConsoleHook;
#[cfg(feature = "proc")]
pub use hook::BareProcHook;
#[cfg(feature = "signal")]
pub use hook::BareSignalHook;
pub use hook::{BareDoneItem, BareNullHook, BarePlatHook};
#[cfg(feature = "shm")]
pub use hook::{BareShmHook, BareShmPage};
#[cfg(feature = "watch")]
pub use mount::BareMountWatch;
#[cfg(feature = "net")]
pub use net::{BareBufPool, BareSock, BareUnboundSock};
#[cfg(feature = "shm")]
pub use shm::{BARE_SHM_ALIGN, BARE_SHM_ALIGN_MAX, BareShmRegion};
#[cfg(feature = "signal")]
pub use signal::BareSignal;
#[cfg(feature = "tty")]
pub use tty::{BARE_TTY_EVENT_MAX, BareRawGuard, BareTtyEvent, BareTtyEventKind};
#[cfg(feature = "watch")]
pub use watch::{BareDirWatch, BareRawHandle};
