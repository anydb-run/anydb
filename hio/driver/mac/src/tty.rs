#![cfg(all(target_os = "macos", feature = "tty"))]

//! `kqueue` backend binding of the terminal geometry and raw-mode driver.
//!
//! The terminal inspection and the RAII restore guard live in the shared POSIX
//! layer; this file only attaches them to [`MacDriver`] so the macOS backend
//! exposes the same [`TtyDriver`](hio_trait::TtyDriver) contract as the other backends.

use hio_posix::tty::PosixRawGuard;

use crate::kqueue::MacDriver;

/// Raw-mode guard exported by the macOS backend.
pub type MacRawGuard = PosixRawGuard;

hio_posix::tty_driver_impl!(MacDriver);
