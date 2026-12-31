//! Linux backend selector for hio.
//!
//! The crate carries no event-loop implementation of its own. It compiles the
//! `io_uring` completion loop from `hio_uring` and the `epoll` readiness loop
//! from `hio_epoll`, then lets `LinuxDriver` select one of them through
//! `LinuxBackend` or the `HIO_LINUX_BACKEND` environment variable. Every public
//! handle type is an enum over the compiled backends, so a caller sees a single
//! API no matter which loop serves the process.

/// Hardware and environment probes that feed a tuning profile.
#[cfg(target_os = "linux")]
pub mod tune;

#[cfg(target_os = "linux")]
mod select;

#[cfg(all(target_os = "linux", feature = "idle"))]
mod idle;

#[cfg(all(target_os = "linux", feature = "fs"))]
pub use select::LinuxFile;
#[cfg(all(target_os = "linux", feature = "watch"))]
pub use select::LinuxMountWatchHandle;
#[cfg(target_os = "linux")]
pub use select::{LinuxBackend, LinuxDriver, LinuxPlatform, LinuxWake};
#[cfg(all(target_os = "linux", feature = "net"))]
pub use select::{
  LinuxBufPool, LinuxManagedBuf, LinuxManagedBufRaw, LinuxParked, LinuxSock, UnboundSock,
};
