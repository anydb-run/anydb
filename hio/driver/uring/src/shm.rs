#![cfg(all(target_os = "linux", feature = "shm"))]

//! `io_uring` backend binding of the shared memory driver.
//!
//! The region allocator and importer live in the shared Linux layer; this file
//! only attaches them to [`UringDriver`] so the completion backend exposes the
//! same [`ShmDriver`](hio_trait::ShmDriver) contract as the readiness backend.

use crate::uring::UringDriver;

hio_linux_sys::shm_driver_impl!(UringDriver);
