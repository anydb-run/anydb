#![cfg(all(target_os = "macos", feature = "uds"))]

//! macOS Unix-domain primitives on top of the shared readiness engine.
//!
//! A filesystem path is encoded once into the platform address layout and
//! reused by bind, connect and the stale-entry probe. XNU has no abstract
//! namespace, so a leading NUL is rejected instead of being read as a name. The
//! shared engine owns the stream operations and the readiness wait; this module
//! only forwards the `UdsDriver` calls and wraps the shared handles.

use crate::{
  kqueue::MacDriver,
  net::{MacSock, UnboundSock},
};

hio_reactor::uds_driver_impl!(MacDriver, MacSock, UnboundSock);
