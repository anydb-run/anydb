//! Unix domain socket layer bound to the active platform driver.

pub use hio_net::DEFAULT_BACKLOG;
pub use hio_trait::UdsHandlePassDriver;

use crate::rt::PlatDriver;

/// Platform-specialized Unix domain stream.
pub type UnixStream = hio_uds::UnixStream<PlatDriver>;

/// Platform-specialized Unix domain listener.
pub type UnixListener = hio_uds::UnixListener<PlatDriver>;

/// Platform-specialized owning read half of a [`UnixStream`].
pub type OwnedReadHalf = hio_uds::OwnedReadHalf<PlatDriver>;

/// Platform-specialized owning write half of a [`UnixStream`].
pub type OwnedWriteHalf = hio_uds::OwnedWriteHalf<PlatDriver>;

/// Borrowed read half of a [`UnixStream`].
pub type ReadHalf<'a> = hio_uds::ReadHalf<'a, PlatDriver>;

/// Borrowed write half of a [`UnixStream`].
pub type WriteHalf<'a> = hio_uds::WriteHalf<'a, PlatDriver>;

/// Error returning the two halves of different streams on a failed reunite.
pub type ReuniteError = hio_net::ReuniteError<OwnedReadHalf, OwnedWriteHalf>;
