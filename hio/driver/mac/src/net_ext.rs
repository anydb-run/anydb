#![cfg(all(target_os = "macos", feature = "net"))]

//! macOS extended socket options and scatter-gather datagrams.
//!
//! The shared engine owns the tuning calls, the non-consuming peek and both
//! scatter/gather paths. This module only forwards the `NetExtDriver` calls to
//! the shared implementation on the public macOS handle.

use crate::{kqueue::MacDriver, net::MacSock};

hio_reactor::net_ext_driver_impl!(MacDriver, MacSock);
