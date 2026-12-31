#![cfg(all(target_os = "linux", feature = "net"))]

//! Linux extended socket options and scatter-gather datagrams.
//!
//! The shared engine owns the tuning calls, the non-consuming peek and both
//! scatter/gather paths. This module only forwards the `NetExtDriver` calls to
//! the shared implementation on the public Linux handle.

use crate::{epoll::EpollDriver, net::EpollSock};

hio_reactor::net_ext_driver_impl!(EpollDriver, EpollSock);
