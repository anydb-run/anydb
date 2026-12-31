//! Shared Unix readiness engine for the hio backends.
//!
//! Both the Linux `epoll` loop and the macOS `kqueue` loop expose the same
//! socket contract: one handle owns its cached readiness, the loop keeps a
//! generation-checked slot table to resolve a kernel event back to that
//! handle, and every wait parks on the handle itself instead of borrowing the
//! driver. This crate keeps that contract in one place and reaches the concrete
//! loop through `ReactorHost`, so each backend only supplies its registration
//! calls and keeps its own public handle types.
//!
//! Every module is gated on `cfg(unix)` and on the capability feature that
//! needs it, so a non-Unix target compiles this package to an empty library
//! that still satisfies the workspace checks.

#[cfg(any(not(unix), not(feature = "net")))]
use hio_trait as _;

#[cfg(unix)]
pub mod host;
#[cfg(all(unix, feature = "net"))]
mod iov;
#[cfg(all(unix, feature = "net"))]
pub mod net;
#[cfg(all(unix, feature = "net"))]
pub mod net_ext;
#[cfg(all(unix, feature = "net"))]
mod net_macro;
#[cfg(all(unix, feature = "net"))]
mod op;
#[cfg(all(unix, feature = "net"))]
mod ready;
#[cfg(all(unix, feature = "tcp"))]
pub mod send_file;
#[cfg(all(unix, feature = "tcp"))]
pub mod tcp;
#[cfg(all(unix, feature = "udp"))]
pub mod udp;
#[cfg(all(unix, feature = "uds"))]
pub mod uds;
#[cfg(all(unix, feature = "uds"))]
pub mod uds_pass;

#[cfg(all(unix, feature = "net"))]
pub use host::ReactorHost;
#[cfg(unix)]
pub use host::ReactorInner;
#[cfg(all(unix, feature = "net"))]
pub use net::{DetachResult, Sock, UnboundSock};
#[cfg(all(unix, feature = "net"))]
pub use ready::{
  RD_ASSUMED, RD_EOF, RD_ERR, RD_READY, READ_KERNEL_MASK, READ_MASK, READ_SPEC, ReadyEvent,
  SockReady, SockReadyTable, WR_READY,
};
