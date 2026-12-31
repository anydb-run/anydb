#![cfg(all(target_os = "linux", feature = "fs"))]

//! Single-pass bulk directory scan and volume probing on the epoll backend.
//!
//! A regular directory can be read only by a blocking call, so both queries are
//! handed to the disk worker of the loop and their results return through the
//! shared file pool. The scan itself runs in `hio_linux_sys::fs_bulk`, which
//! keeps the epoll and `io_uring` backends on one implementation.

use crate::epoll::EpollDriver;

hio_linux_sys::fs_bulk_driver_impl!(EpollDriver);
