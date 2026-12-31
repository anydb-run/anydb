#![cfg(all(target_os = "linux", feature = "tty"))]

//! `io_uring` backend binding of the terminal geometry and raw-mode driver.
//!
//! The terminal inspection and the RAII restore guard live in the shared POSIX
//! layer; this file only attaches them to [`UringDriver`] so the completion
//! backend exposes the same [`TtyDriver`](hio_trait::TtyDriver) contract as the readiness backend.

use crate::uring::UringDriver;

hio_posix::tty_driver_impl!(UringDriver);
