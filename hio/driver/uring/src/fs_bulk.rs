#![cfg(all(target_os = "linux", feature = "fs"))]

//! Single-pass bulk directory scan and volume probing on the `io_uring` backend.
//!
//! Both queries reuse `hio_linux_sys::fs_bulk`, so the completion and
//! readiness loops report exactly the same entries and volume properties. The
//! scan keeps one directory descriptor and one `statx` per entry instead of
//! submitting a ring request per name, which stays compatible with kernels as
//! old as 4.9 through the `fstatat` fallback.

use crate::uring::UringDriver;

hio_linux_sys::fs_bulk_driver_impl!(UringDriver);
