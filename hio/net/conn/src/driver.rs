//! Driver surface required by the connection layer.
//!
//! The `uds` feature adds the Unix domain socket contract to the bound so the
//! listener and transport types can hold local-socket handles; without it only
//! the TCP contract is required and drivers no longer need a UDS implementation.

use hio_trait::TcpDriver;
#[cfg(feature = "uds")]
use hio_trait::UdsDriver;

/// Driver surface the connection layer builds on.
#[cfg(feature = "uds")]
pub trait ConnDriver: TcpDriver + UdsDriver {}

/// Driver surface the connection layer builds on.
#[cfg(not(feature = "uds"))]
pub trait ConnDriver: TcpDriver {}

#[cfg(feature = "uds")]
impl<T: TcpDriver + UdsDriver> ConnDriver for T {}

#[cfg(not(feature = "uds"))]
impl<T: TcpDriver> ConnDriver for T {}
