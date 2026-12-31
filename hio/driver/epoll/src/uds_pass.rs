#![cfg(all(target_os = "linux", feature = "uds"))]

//! `SCM_RIGHTS` descriptor passing over `epoll` Unix-domain sockets.
//!
//! The shared engine validates every handle before the first kernel call,
//! requests close-on-exec installation on the receive side and closes every
//! partially extracted descriptor of a truncated message. This module only
//! forwards the `UdsHandlePassDriver` calls to it.

use crate::epoll::EpollDriver;

hio_reactor::uds_pass_driver_impl!(EpollDriver);
