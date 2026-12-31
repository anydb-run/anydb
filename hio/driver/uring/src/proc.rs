#![cfg(all(target_os = "linux", feature = "proc"))]

//! `io_uring` backend binding of the child-process spawn driver.
//!
//! The race-free fork/exec implementation lives in the shared Linux layer; this
//! file only attaches it to [`UringDriver`] so a completion runtime exposes the
//! same [`ProcSpawnDriver`](hio_trait::ProcSpawnDriver) contract as the readiness backend.

use crate::uring::UringDriver;

hio_linux_sys::proc_spawn_driver_impl!(UringDriver);
