#![cfg(all(target_os = "linux", feature = "proc"))]

//! `epoll` backend binding of the child-process spawn driver.
//!
//! The race-free fork/exec implementation lives in the shared Linux layer; this
//! file only attaches it to [`EpollDriver`] so a readiness runtime exposes the
//! same [`ProcSpawnDriver`](hio_trait::ProcSpawnDriver) contract as the completion backend.

use crate::EpollDriver;

hio_linux_sys::proc_spawn_driver_impl!(EpollDriver);
