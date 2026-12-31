#![cfg(all(target_os = "macos", feature = "uds"))]

//! `SCM_RIGHTS` descriptor passing over `kqueue` Unix-domain sockets.
//!
//! The shared engine checks the message bounds before the first kernel call and
//! closes every partially extracted descriptor of a truncated message. Darwin
//! does not expose Linux `MSG_CMSG_CLOEXEC`, so the shared receive guard sets
//! `FD_CLOEXEC` on every extracted descriptor instead. This module only
//! forwards the `UdsHandlePassDriver` calls to it.

use crate::kqueue::MacDriver;

hio_reactor::uds_pass_driver_impl!(MacDriver);
