//! Shared socket base bound to the active platform driver.

pub use hio_net::{
  AcceptBackoff, Acceptor, BorrowedHalf, DEFAULT_BACKLOG, DEFAULT_DRIVER_BUF_CAP,
  DEFAULT_DRIVER_BUF_LEN, GuardPair, LocalWakeSet, NetBufPoolCfg, NetCore as DriverNetCore,
  NetError, OwnedHalf, Result, ReuniteError, ReuniteResult, Reunited, SingleAddrIter,
  SockDropGuard, ToSockAddr, WakeSlot, retry_accept_with,
};
pub use hio_trait::{
  AsDriverSock, AsyncReadable, Domain, NetDriver, NetExtDriver, Shutdown, SockCfg, SockKeepAlive,
  SockType,
};

use crate::rt::PlatDriver;

/// Platform-specialized socket core owning the driver and the lazy buffer pools.
pub type NetCore = hio_net::NetCore<PlatDriver>;

/// Platform-specialized unbound linear socket.
pub type Unbound = hio_net::Unbound<PlatDriver>;

/// Platform-specialized registered socket handle.
pub type OwnedSock = hio_net::OwnedSock<PlatDriver>;

/// Platform-specialized buffer pool for socket payloads.
pub type NetBufPool = hio_net::NetBufPool<PlatDriver>;
