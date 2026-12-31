#![cfg(all(target_os = "linux", feature = "tty"))]

//! `epoll` backend binding of the terminal geometry and raw-mode driver.
//!
//! The terminal inspection and the RAII restore guard live in the shared POSIX
//! layer; this file only attaches them to [`EpollDriver`] so a readiness runtime
//! exposes the same [`TtyDriver`](hio_trait::TtyDriver) contract as the completion backend.

use hio_posix::tty::PosixRawGuard;

use crate::EpollDriver;

/// Raw-mode guard exported by the `epoll` backend.
pub type EpollRawGuard = PosixRawGuard;

hio_posix::tty_driver_impl!(EpollDriver);
