#![cfg(all(target_os = "linux", feature = "uds"))]

//! Linux Unix-domain primitives on top of the shared readiness engine.
//!
//! A filesystem path is encoded once into the platform address layout and
//! reused by bind, connect and the stale-entry probe. The shared engine owns
//! the stream operations and the readiness wait; this module only forwards the
//! `UdsDriver` calls and wraps the shared handles.

use crate::{
  epoll::EpollDriver,
  net::{EpollSock, UnboundSock},
};

hio_reactor::uds_driver_impl!(EpollDriver, EpollSock, UnboundSock);
