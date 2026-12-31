#![cfg(all(target_os = "linux", feature = "shm"))]

//! `epoll` backend binding of the shared memory driver.
//!
//! The region allocator and importer live in the shared Linux layer; this file
//! only attaches them to [`EpollDriver`] so a readiness runtime exposes the same
//! [`ShmDriver`](hio_trait::ShmDriver) contract as the completion backend.

use hio_linux_sys::shm::LinuxShm;

use crate::EpollDriver;

/// Shared memory mapping exported by the `epoll` backend.
pub type EpollShm = LinuxShm;

hio_linux_sys::shm_driver_impl!(EpollDriver);
